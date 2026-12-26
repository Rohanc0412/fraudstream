"""Train, evaluate and register a fraud model as one Prefect flow.

Runs after ingestion: validate, build_features, tune, train_final, evaluate, save_drift_reference,
choose_thresholds, register, gate_and_promote. It upholds two design rules: splits are by time, so
tuning and thresholds use val while the reported metrics and the gate use holdout; and thresholds
are tags of the model version. A new version becomes champion only if it passes the gate or is the
first one. With an event time as ``now``, the flow retrains on the latest labelled months instead of
the fixed splits; the retrain trigger starts it that way. A version that passes then becomes
challenger, for the rollout pipeline.

Usage: uv run python -m fraudstream.pipelines.training_pipeline [--input PATH] [--features-dir PATH]
[--profile NAME] [--trials N] [--offline]
"""

from collections.abc import Sequence
from contextlib import AbstractContextManager, nullcontext
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import numpy as np
import numpy.typing as npt
import pandas as pd
from mlflow import MlflowClient
from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from prefect.settings import (
    PREFECT_API_URL,
    PREFECT_SERVER_ALLOW_EPHEMERAL_MODE,
    PREFECT_SERVER_ANALYTICS_ENABLED,
    temporary_settings,
)

from fraudstream.clients.mlflow import create_selected_store_client
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as DEFAULT_INPUT_PATH
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import DEFAULT_PROFILE, RecentWindow, split_by_time, split_recent
from fraudstream.exceptions import DataValidationError
from fraudstream.features.batch_feature_builder import DEFAULT_OUTPUT_DIR, build_features
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.drift_detector import (
    DRIFT_REFERENCE_PATH,
    create_reference,
    load_drift_config,
    write_reference,
)
from fraudstream.registry.model_aliases import CHAMPION, ModelAliases
from fraudstream.registry.model_loader import (
    CAPTURE_RATE_TAG,
    DECLINE_THRESHOLD_TAG,
    REVIEW_THRESHOLD_TAG,
    load_alias,
    load_version,
    score,
)
from fraudstream.settings import Settings
from fraudstream.streaming.transaction_replayer import load_label_delay
from fraudstream.training.evaluation import SLICES_FILE_NAME, evaluate
from fraudstream.training.hyperparameter_tuning import (
    TuningConfig,
    TuningResult,
    load_tuning_config,
    tune,
)
from fraudstream.training.promotion_gate import gate, load_gate_config
from fraudstream.training.recent_training_data import collect_labelled_rows, load_recent_window
from fraudstream.training.thresholds import (
    Thresholds,
    capture_rate,
    choose_thresholds,
    false_decline_rate,
    load_threshold_config,
)
from fraudstream.training.train_baseline import (
    MODEL_NAME,
    create_training_parser,
    fit_model,
    load_model_config,
    select_store,
)

RUN_NAME = "training-pipeline"
# Logged instead of the name of a profile when the splits depend on the time of the trigger.
RECENT_SPLITS = "recent"


# NO_CACHE on every task: Prefect would otherwise hash whole tables, and the feature table has its
# own cache, keyed by the content of the input file.
@task(name="validate", cache_policy=NO_CACHE)
def validate_input(input_path: Path, profile: str) -> None:
    """Check the transactions and that the split profile fits them, before any slow step.

    Args:
        input_path: Parquet file from ingestion.
        profile: Name of a set of boundaries in config/split.yaml.

    Raises:
        ConfigurationError: If the profile is missing or invalid.
        DataValidationError: If the transactions break TxnSchema or leave a split empty.
    """
    split_by_time(validate(pd.read_parquet(input_path)), profile)


@task(name="build_features", cache_policy=NO_CACHE)
def build_feature_table(input_path: Path, features_dir: Path, profile: str) -> Path:
    """Build the feature table, or reuse the one of an earlier run with the same data.

    Args:
        input_path: Parquet file from ingestion.
        features_dir: Folder for feature tables.
        profile: Name of a set of boundaries in config/split.yaml.

    Returns:
        Path of the feature table.
    """
    return build_features(input_path, features_dir, profile)


@task(name="split_recent_rows", cache_policy=NO_CACHE)
def split_recent_rows(
    history: pd.DataFrame, now: datetime, window: RecentWindow
) -> dict[str, pd.DataFrame]:
    """Take the latest months whose labels are known, from the live stream where it has been.

    Args:
        history: Feature table of the ingested transactions.
        now: Event time of the retraining.
        window: How much data to use.

    Returns:
        The splits train, val and holdout.

    Raises:
        DataValidationError: If a split would be empty.
    """
    delay = load_label_delay()
    with create_postgres_connection(Settings()) as connection:
        rows = collect_labelled_rows(connection, history, now, delay)
    return split_recent(rows, now - delay, window)


@task(name="tune", cache_policy=NO_CACHE)
def tune_hyperparameters(
    train: pd.DataFrame, val: pd.DataFrame, config: TuningConfig, experiment_id: str
) -> TuningResult:
    """Search for the best parameters and log them to the active run.

    Args:
        train: Feature table rows of the train split.
        val: Feature table rows of the val split.
        config: Search settings.
        experiment_id: MLflow experiment of the active run.

    Returns:
        The best parameters and their score on val.
    """
    result = tune(train, val, config, experiment_id)
    mlflow.log_params({**result.params, "n_trials": config.n_trials})
    mlflow.log_metric("val_pr_auc", result.val_pr_auc)
    return result


@task(name="train_final", cache_policy=NO_CACHE)
def train_final(train: pd.DataFrame, params: dict[str, float]) -> lgb.Booster:
    """Fit the model to register, on train only.

    Args:
        train: Feature table rows of the train split. Adding val would leave no unseen rows for
            choosing the thresholds.
        params: Best parameters, including the number of trees.

    Returns:
        The fitted model.
    """
    return fit_model(select_model_inputs(train), train["is_fraud"], params)


@task(name="evaluate", cache_policy=NO_CACHE)
def evaluate_on_holdout(holdout: pd.DataFrame, scores: npt.NDArray[np.float64]) -> dict[str, float]:
    """Measure the model on unseen data and attach slices.json to the active run.

    Args:
        holdout: Feature table rows of the holdout split.
        scores: Fraud score of each row.

    Returns:
        PR-AUC and recall at 1% false positives over the whole split.

    Raises:
        DataValidationError: If holdout lacks fraud or legitimate transactions.
    """
    with TemporaryDirectory() as folder:
        overall = evaluate(holdout, scores, Path(folder))["overall"]
        mlflow.log_artifact(str(Path(folder) / SLICES_FILE_NAME))
    metrics = {
        name: value
        for name in ("pr_auc", "recall_at_1pct_fpr")
        if isinstance(value := overall[name], float)
    }
    if len(metrics) < 2:
        raise DataValidationError("evaluation needs fraud and legitimate transactions in holdout")
    return metrics


@task(name="save_drift_reference", cache_policy=NO_CACHE)
def save_drift_reference(
    train: pd.DataFrame, holdout_scores: npt.NDArray[np.float64], max_rows: int, seed: int
) -> None:
    """Attach what the drift pipeline compares new traffic with to the active run.

    Args:
        train: Feature table rows of the train split.
        holdout_scores: Fraud score of each row of the holdout split.
        max_rows: Most training rows to save.
        seed: Seed of the random sample of rows.
    """
    with TemporaryDirectory() as folder:
        write_reference(create_reference(train, holdout_scores, max_rows, seed), Path(folder))
        mlflow.log_artifacts(folder, DRIFT_REFERENCE_PATH)


@task(name="choose_thresholds", cache_policy=NO_CACHE)
def choose_thresholds_on_val(val: pd.DataFrame, scores: npt.NDArray[np.float64]) -> Thresholds:
    """Choose the decline and review thresholds.

    Args:
        val: Feature table rows of the val split. Choosing on holdout would make its metrics
            optimistic.
        scores: Fraud score of each row.

    Returns:
        The thresholds and their effect on val.
    """
    return choose_thresholds(val["is_fraud"], val["amt"], scores, load_threshold_config())


@task(name="register", cache_policy=NO_CACHE)
def register(model: lgb.Booster, model_name: str, tags: dict[str, str]) -> str:
    """Store the model in the active run and create a registry version from it.

    Args:
        model: Fitted model.
        model_name: Name of the model in the registry; created if missing.
        tags: Thresholds and metrics. They are set together with the version, so no version ever
            exists without its thresholds.

    Returns:
        Number of the new version.
    """
    model_uri = mlflow.lightgbm.log_model(model, name=MODEL_NAME).model_uri
    return str(mlflow.register_model(model_uri, model_name, tags=tags).version)


@task(name="gate_and_promote", cache_policy=NO_CACHE)
def gate_and_promote(
    client: MlflowClient,
    model_name: str,
    version: str,
    holdout: pd.DataFrame,
    should_roll_out: bool = False,
) -> None:
    """Move an alias to a new version if it beats the champion, and log why or why not.

    The run tag ``gate_result`` is ``passed``, ``rejected`` or ``bootstrap``, and ``gate_reasons``
    lists what spoke against the version. ``bootstrap`` means that it became the first champion, so
    there was nothing to compare it with.

    Args:
        client: Client for the selected store.
        model_name: Name of the model in the registry.
        version: Number of the new version.
        holdout: Feature table rows of the holdout split.
        should_roll_out: Make a version that passes the challenger, so that a rollout can promote
            it, instead of the champion at once.
    """
    aliases = ModelAliases(client, model_name)
    if aliases.bootstrap() == version:
        mlflow.set_tag("gate_result", "bootstrap")
        return
    champion = load_alias(client, model_name, CHAMPION)
    has_passed, reasons = gate(champion, load_version(client, model_name, version), holdout)
    mlflow.set_tags(
        {
            "gate_result": "passed" if has_passed else "rejected",
            "gate_reasons": ",".join(reasons),
            "gate_champion_version": champion.version,
        }
    )
    get_logger("training_pipeline").info(
        "gated model",
        extra={
            "model_version": version,
            "champion_version": champion.version,
            "has_passed": has_passed,
            "reasons": reasons,
        },
    )
    if has_passed and should_roll_out:
        aliases.set_challenger(version)
    elif has_passed:
        aliases.promote(version)


@flow(name="training-pipeline")
def training_pipeline(
    input_path: Path = DEFAULT_INPUT_PATH,
    features_dir: Path = DEFAULT_OUTPUT_DIR,
    profile: str = DEFAULT_PROFILE,
    n_trials: int | None = None,
    is_offline: bool = False,
    model_name: str | None = None,
    now: datetime | None = None,
) -> str:
    """Produce one registered model version, and give it an alias if it beats the champion.

    Args:
        input_path: Parquet file from ingestion.
        features_dir: Folder for feature tables.
        profile: Name of a set of boundaries in config/split.yaml.
        n_trials: Number of tuning trials; None uses config/model.yaml.
        is_offline: Log to a local MLflow store instead of the configured server.
        model_name: Registered model that gets the version; None uses the one in config/model.yaml.
        now: Event time of a retraining, which uses the latest labelled months until then
            and makes a version that passes the gate the challenger; None uses the splits of the
            profile and makes it the champion at once.

    Returns:
        Number of the new version.
    """
    model_config = load_model_config()
    model_name = model_name or model_config.registered_model_name
    recent_window = load_recent_window()
    tuning_config = load_tuning_config(n_trials)
    drift_config = load_drift_config()
    load_gate_config()  # Invalid limits must also fail before the training.
    # Connect first, so an unreachable server fails before the training, not after it.
    experiment_id = select_store(model_config.experiment_name, is_offline)

    validate_input(input_path, profile)
    table_path = build_feature_table(input_path, features_dir, profile)
    table = pd.read_parquet(table_path)
    if now is None:
        splits = split_by_time(table, profile)
        split_params = {"split_profile": profile}
    else:
        splits = split_recent_rows(table, now, recent_window)
        split_params = {"split_profile": RECENT_SPLITS, "retrained_at": now.isoformat()}
    train, val, holdout = splits["train"], splits["val"], splits["holdout"]

    with mlflow.start_run(experiment_id=experiment_id, run_name=RUN_NAME):
        mlflow.log_params({**split_params, "feature_table": table_path.stem})
        tuning = tune_hyperparameters(train, val, tuning_config, experiment_id)
        model = train_final(train, tuning.params)

        holdout_scores = score(model, holdout)
        metrics = evaluate_on_holdout(holdout, holdout_scores)
        save_drift_reference(
            train, holdout_scores, drift_config.reference_rows, int(model_config.params["seed"])
        )
        thresholds = choose_thresholds_on_val(val, score(model, val))
        metrics["false_decline_rate"] = false_decline_rate(
            holdout["is_fraud"], holdout_scores, thresholds.decline_threshold
        )
        metrics[CAPTURE_RATE_TAG] = capture_rate(
            holdout["is_fraud"], holdout_scores, thresholds.review_threshold
        )
        mlflow.log_metrics({f"holdout_{name}": value for name, value in metrics.items()})

        tags = {
            DECLINE_THRESHOLD_TAG: thresholds.decline_threshold,
            REVIEW_THRESHOLD_TAG: thresholds.review_threshold,
            **metrics,
        }
        version = register(model, model_name, {name: str(value) for name, value in tags.items()})
        get_logger("training_pipeline").info(
            "registered model", extra={"model_version": version, **split_params, **tags}
        )

        gate_and_promote(
            create_selected_store_client(),
            model_name,
            version,
            holdout,
            should_roll_out=now is not None,
        )
    return version


def use_temporary_prefect_server() -> AbstractContextManager[object]:
    """Let Prefect start its own server while a flow runs, instead of calling the one in .env.

    Returns:
        Context in which flows need no running service.
    """
    return temporary_settings(
        {
            PREFECT_API_URL: None,
            PREFECT_SERVER_ALLOW_EPHEMERAL_MODE: True,
            PREFECT_SERVER_ANALYTICS_ENABLED: False,
        }
    )


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line and run the flow.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = create_training_parser("Tune, train, evaluate, register and gate a fraud model.")
    parser.add_argument("--features-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--trials", type=int, help="tuning trials; default in config/model.yaml")
    options = parser.parse_args(arguments)

    with use_temporary_prefect_server() if options.offline else nullcontext():
        training_pipeline(
            options.input, options.features_dir, options.profile, options.trials, options.offline
        )


if __name__ == "__main__":
    main()
