"""Train, evaluate and register a fraud model as one Prefect flow.

Runs after ingestion: validate, build_features, tune, train_final, evaluate, choose_thresholds,
register. It upholds two design rules: splits are by time, so tuning and thresholds use val while
the reported metrics come from holdout; and thresholds are tags of the model version. The new
version gets no alias, because only the promotion gate decides what goes live.

Usage: uv run python -m fraudstream.pipelines.training_pipeline [--input PATH] [--features-dir PATH]
[--profile NAME] [--trials N] [--offline]
"""

from collections.abc import Sequence
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory

import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import numpy as np
import numpy.typing as npt
import pandas as pd
from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from prefect.settings import (
    PREFECT_API_URL,
    PREFECT_SERVER_ALLOW_EPHEMERAL_MODE,
    PREFECT_SERVER_ANALYTICS_ENABLED,
    temporary_settings,
)

from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as DEFAULT_INPUT_PATH
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import DEFAULT_PROFILE, split_by_time
from fraudstream.exceptions import DataValidationError
from fraudstream.features.batch_feature_builder import DEFAULT_OUTPUT_DIR, build_features
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.logging_config import get_logger
from fraudstream.training.evaluation import SLICES_FILE_NAME, evaluate
from fraudstream.training.hyperparameter_tuning import (
    TuningConfig,
    TuningResult,
    load_tuning_config,
    tune,
)
from fraudstream.training.thresholds import (
    Thresholds,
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


def score(model: lgb.Booster, rows: pd.DataFrame) -> npt.NDArray[np.float64]:
    """Compute fraud scores for rows of the feature table.

    Args:
        model: Fitted model.
        rows: Feature table rows.

    Returns:
        One probability per row.
    """
    return np.asarray(model.predict(select_model_inputs(rows)), dtype=np.float64)


@flow(name="training-pipeline")
def training_pipeline(
    input_path: Path = DEFAULT_INPUT_PATH,
    features_dir: Path = DEFAULT_OUTPUT_DIR,
    profile: str = DEFAULT_PROFILE,
    n_trials: int | None = None,
    is_offline: bool = False,
) -> str:
    """Produce one registered model version from a file of transactions.

    Args:
        input_path: Parquet file from ingestion.
        features_dir: Folder for feature tables.
        profile: Name of a set of boundaries in config/split.yaml.
        n_trials: Number of tuning trials; None uses config/model.yaml.
        is_offline: Log to a local MLflow store instead of the configured server.

    Returns:
        Number of the new version of the model named in config/model.yaml.
    """
    model_config = load_model_config()
    tuning_config = load_tuning_config(n_trials)
    # Connect first, so an unreachable server fails before the training, not after it.
    experiment_id = select_store(model_config.experiment_name, is_offline)

    validate_input(input_path, profile)
    table_path = build_feature_table(input_path, features_dir, profile)
    splits = split_by_time(pd.read_parquet(table_path), profile)
    train, val, holdout = splits["train"], splits["val"], splits["holdout"]

    with mlflow.start_run(experiment_id=experiment_id, run_name=RUN_NAME):
        mlflow.log_params({"split_profile": profile, "feature_table": table_path.stem})
        tuning = tune_hyperparameters(train, val, tuning_config, experiment_id)
        model = train_final(train, tuning.params)

        holdout_scores = score(model, holdout)
        metrics = evaluate_on_holdout(holdout, holdout_scores)
        thresholds = choose_thresholds_on_val(val, score(model, val))
        metrics["false_decline_rate"] = false_decline_rate(
            holdout["is_fraud"], holdout_scores, thresholds.decline_threshold
        )
        mlflow.log_metrics({f"holdout_{name}": value for name, value in metrics.items()})

        tags = {
            "decline_threshold": thresholds.decline_threshold,
            "review_threshold": thresholds.review_threshold,
            **metrics,
        }
        version = register(
            model,
            model_config.registered_model_name,
            {name: str(value) for name, value in tags.items()},
        )
    get_logger("training_pipeline").info(
        "registered model", extra={"model_version": version, "split_profile": profile, **tags}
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
    parser = create_training_parser("Tune, train, evaluate and register a fraud model.")
    parser.add_argument("--features-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--trials", type=int, help="tuning trials; default in config/model.yaml")
    options = parser.parse_args(arguments)

    with use_temporary_prefect_server() if options.offline else nullcontext():
        training_pipeline(
            options.input, options.features_dir, options.profile, options.trials, options.offline
        )


if __name__ == "__main__":
    main()
