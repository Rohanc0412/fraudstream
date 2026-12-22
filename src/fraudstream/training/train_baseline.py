"""Train the baseline model on raw transaction columns and log it to MLflow.

Runs after ingestion and gives later models a score to beat. It fits on the train split and scores
the val split, which upholds the rule that splits are by time; holdout stays untouched for the
final evaluation.

Usage: uv run python -m fraudstream.training.train_baseline [--input PATH] [--profile NAME]
[--offline]
"""

import argparse
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import pandas as pd
import yaml
from sklearn.metrics import average_precision_score  # type: ignore[import-untyped]

from fraudstream.clients.mlflow import select_experiment, select_offline_experiment
from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import split_by_time
from fraudstream.features.feature_engineering import compute_raw_features
from fraudstream.logging_config import get_logger
from fraudstream.settings import Settings

MODEL_CONFIG_PATH = Path("config/model.yaml")
OFFLINE_STORE_DIR = Path("mlruns")
DEFAULT_PROFILE = "sparkov"
RUN_NAME = "baseline"
MODEL_NAME = "model"
# Without these, the result can depend on the number of threads and on timing.
REPRODUCIBLE_PARAMS = {"deterministic": True, "force_row_wise": True}


class ModelConfig(NamedTuple):
    """Training settings from config/model.yaml.

    Attributes:
        experiment_name: MLflow experiment that groups the runs.
        params: LightGBM parameters, including the seed and num_boost_round.
    """

    experiment_name: str
    params: dict[str, float]


def load_model_config(path: Path = MODEL_CONFIG_PATH) -> ModelConfig:
    """Read the settings of the baseline.

    Args:
        path: YAML file with ``seed``, ``experiment_name`` and ``baseline``.

    Returns:
        The experiment name and the LightGBM parameters.
    """
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    return ModelConfig(config["experiment_name"], {"seed": config["seed"], **config["baseline"]})


def fit_baseline(train: pd.DataFrame, params: dict[str, float]) -> lgb.Booster:
    """Fit LightGBM on the raw features of labelled transactions.

    Args:
        train: Transactions of the train split.
        params: LightGBM parameters, including the seed and num_boost_round.

    Returns:
        The fitted model, which outputs fraud probabilities.
    """
    dataset = lgb.Dataset(compute_raw_features(train), label=train["is_fraud"])
    return lgb.train(
        {"objective": "binary", "verbosity": -1, **REPRODUCIBLE_PARAMS, **params}, dataset
    )


def compute_pr_auc(model: lgb.Booster, transactions: pd.DataFrame) -> float:
    """Score labelled transactions and compute the average precision.

    Args:
        model: Model from fit_baseline.
        transactions: Labelled transactions the model was not trained on.

    Returns:
        Average precision, a summary of the precision-recall curve. Random scores give about the
        fraud rate.
    """
    scores = model.predict(compute_raw_features(transactions))
    return float(average_precision_score(transactions["is_fraud"], scores))


def log_baseline_run(
    model: lgb.Booster, params: dict[str, object], val_pr_auc: float, experiment_id: str
) -> str:
    """Record a trained baseline as one MLflow run in the selected store.

    Args:
        model: Fitted model, stored in LightGBM's text format.
        params: Values to log as run parameters.
        val_pr_auc: Average precision on the val split.
        experiment_id: Experiment that receives the run.

    Returns:
        ID of the new run.
    """
    with mlflow.start_run(experiment_id=experiment_id, run_name=RUN_NAME) as run:
        mlflow.log_params(params)
        mlflow.log_metric("val_pr_auc", val_pr_auc)
        mlflow.lightgbm.log_model(model, name=MODEL_NAME)
    return str(run.info.run_id)


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line, train the baseline and log the run.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Train the baseline fraud model.")
    parser.add_argument("--input", type=Path, default=DEFAULT_OUTPUT_PATH)
    parser.add_argument(
        "--profile", default=DEFAULT_PROFILE, help="split boundaries in config/split.yaml"
    )
    parser.add_argument(
        "--offline", action="store_true", help=f"log to {OFFLINE_STORE_DIR}/, without a server"
    )
    options = parser.parse_args(arguments)

    config = load_model_config()
    # Connect first, so an unreachable server fails before the training, not after it.
    if options.offline:
        experiment_id = select_offline_experiment(config.experiment_name, OFFLINE_STORE_DIR)
    else:
        experiment_id = select_experiment(config.experiment_name, Settings().mlflow_tracking_uri)

    splits = split_by_time(validate(pd.read_parquet(options.input)), options.profile)
    model = fit_baseline(splits["train"], config.params)
    val_pr_auc = compute_pr_auc(model, splits["val"])
    run_id = log_baseline_run(
        model, {**config.params, "split_profile": options.profile}, val_pr_auc, experiment_id
    )
    get_logger("train_baseline").info(
        "trained baseline",
        extra={"run_id": run_id, "val_pr_auc": val_pr_auc, "split_profile": options.profile},
    )


if __name__ == "__main__":
    main()
