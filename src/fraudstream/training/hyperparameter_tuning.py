"""Search for the LightGBM parameters that rank fraud best on the val split.

Runs inside the training pipeline, after the feature table is split. Each trial fits on train and is
scored on val, which upholds the rule that splits are by time; holdout never influences the search.
Every trial is logged as a child run of the pipeline's MLflow run.
"""

from pathlib import Path
from typing import NamedTuple

import lightgbm as lgb
import mlflow
import optuna
import pandas as pd
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.logging_config import get_logger
from fraudstream.training.evaluation import pr_auc
from fraudstream.training.train_baseline import FIXED_PARAMS, MODEL_CONFIG_PATH

# LightGBM's own PR-AUC. It decides when to stop, because calling pr_auc after every tree is slow.
STOPPING_METRIC = "average_precision"


class SearchRange(NamedTuple):
    """Values to try for one LightGBM parameter.

    Attributes:
        start: Value of the first trial.
        low: Lowest value.
        high: Highest value.
        log: Whether to sample on a logarithmic scale.
    """

    start: float
    low: float
    high: float
    log: bool


class TuningConfig(NamedTuple):
    """Search settings from config/model.yaml.

    Attributes:
        seed: Seed of the search and of every model.
        n_trials: Number of parameter sets to try.
        max_boost_rounds: Upper limit of trees per trial.
        early_stopping_rounds: Trees without a better val score before a trial stops.
        search_space: Range of each tuned parameter.
    """

    seed: int
    n_trials: int
    max_boost_rounds: int
    early_stopping_rounds: int
    search_space: dict[str, SearchRange]


class TuningResult(NamedTuple):
    """Outcome of a search.

    Attributes:
        params: Best LightGBM parameters, including the seed and num_boost_round, as fit_model
            expects them.
        val_pr_auc: Average precision of the best trial on val.
    """

    params: dict[str, float]
    val_pr_auc: float


def load_tuning_config(n_trials: int | None = None, path: Path = MODEL_CONFIG_PATH) -> TuningConfig:
    """Read the search settings.

    Args:
        n_trials: Number of trials to use instead of the one in the file.
        path: YAML file with ``seed`` and a ``tuning`` mapping.

    Returns:
        The settings.

    Raises:
        ConfigurationError: If a count is below 1, or a range is not in the order low, start, high
            or has a logarithmic scale that starts at 0 or below.
    """
    content = yaml.safe_load(path.read_text(encoding="utf-8"))
    settings = content["tuning"]
    if n_trials is not None:
        settings["n_trials"] = n_trials
    ranges = {name: SearchRange(**values) for name, values in settings.pop("search_space").items()}
    config = TuningConfig(seed=content["seed"], search_space=ranges, **settings)

    if min(config.n_trials, config.max_boost_rounds, config.early_stopping_rounds) < 1:
        raise ConfigurationError("tuning needs at least one trial, boost round and stopping round")
    for name, values in ranges.items():
        if not values.low <= values.start <= values.high or (values.log and values.low <= 0):
            raise ConfigurationError(f"{path} has an invalid search range for {name}")
    return config


def suggest_params(trial: optuna.Trial, search_space: dict[str, SearchRange]) -> dict[str, float]:
    """Let Optuna pick a value for every tuned parameter.

    Args:
        trial: Current trial.
        search_space: Range of each parameter.

    Returns:
        One value per parameter; whole numbers if the range is given in whole numbers.
    """
    params: dict[str, float] = {}
    for name, (_, low, high, log) in search_space.items():
        if isinstance(low, int) and isinstance(high, int):
            params[name] = trial.suggest_int(name, low, high, log=log)
        else:
            params[name] = trial.suggest_float(name, low, high, log=log)
    return params


def fit_with_early_stopping(
    train: pd.DataFrame, val: pd.DataFrame, params: dict[str, float], config: TuningConfig
) -> lgb.Booster:
    """Fit LightGBM until more trees no longer improve the ranking of val.

    Args:
        train: Feature table rows to fit on.
        val: Feature table rows that decide when to stop.
        params: LightGBM parameters, including the seed.
        config: Limits on the number of trees.

    Returns:
        The model; its best_iteration is the number of trees to use.
    """
    train_set = lgb.Dataset(select_model_inputs(train), label=train["is_fraud"])
    val_set = train_set.create_valid(select_model_inputs(val), label=val["is_fraud"])
    return lgb.train(
        {**FIXED_PARAMS, **params, "metric": STOPPING_METRIC},
        train_set,
        num_boost_round=config.max_boost_rounds,
        valid_sets=[val_set],
        callbacks=[lgb.early_stopping(config.early_stopping_rounds, verbose=False)],
    )


def tune(
    train: pd.DataFrame, val: pd.DataFrame, config: TuningConfig, experiment_id: str
) -> TuningResult:
    """Find the parameters with the highest PR-AUC on val.

    Args:
        train: Feature table rows of the train split.
        val: Feature table rows of the val split.
        config: Settings from load_tuning_config.
        experiment_id: MLflow experiment of the active run, which becomes the parent of one run
            per trial.

    Returns:
        The best parameters and their score. The first trial uses the start values, so the result
        is never worse on val than those.
    """
    logger = get_logger("hyperparameter_tuning")
    val_inputs = select_model_inputs(val)

    def run_trial(trial: optuna.Trial) -> float:
        params = {"seed": config.seed, **suggest_params(trial, config.search_space)}
        with mlflow.start_run(
            experiment_id=experiment_id, run_name=f"trial-{trial.number}", nested=True
        ):
            model = fit_with_early_stopping(train, val, params, config)
            score = pr_auc(val["is_fraud"], model.predict(val_inputs))
            mlflow.log_params({**params, "num_boost_round": model.best_iteration})
            mlflow.log_metric("val_pr_auc", score)
        trial.set_user_attr("num_boost_round", model.best_iteration)
        logger.info("finished trial", extra={"trial": trial.number, "val_pr_auc": score})
        return score

    # The logger above already reports every trial, in the project's format.
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = optuna.create_study(
        direction="maximize", sampler=optuna.samplers.TPESampler(seed=config.seed)
    )
    study.enqueue_trial({name: values.start for name, values in config.search_space.items()})
    study.optimize(run_trial, n_trials=config.n_trials)

    best = study.best_trial
    params = {"seed": config.seed, **best.params, **best.user_attrs}
    return TuningResult(params, study.best_value)
