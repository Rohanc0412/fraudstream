"""Register a bad model version and roll it out, to show an automatic rollback.

A demo next to the running scorer and replay (`make force-bad-challenger`). The version is a copy of
the champion whose scores are too high, as after training with class weights, with a threshold for
normal scores. It gets the alias challenger without the promotion gate. Only config/demo.yaml may
allow that, and the version is tagged, so that no other rollout can start with it or promote it.

Usage: uv run python -m fraudstream.simulation.bad_challenger --config config/demo.yaml
[--model-name NAME]
"""

import argparse
import math
import time
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

import lightgbm as lgb
import mlflow
import yaml
from mlflow import MlflowClient

from fraudstream.clients.mlflow import create_selected_store_client, select_experiment
from fraudstream.clients.redis import create_redis_client
from fraudstream.exceptions import ConfigurationError
from fraudstream.logging_config import get_logger
from fraudstream.pipelines.rollout_events import CHAMPION_ONLY
from fraudstream.pipelines.rollout_pipeline import roll_out_by_hand
from fraudstream.pipelines.training_pipeline import register
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import (
    DECLINE_THRESHOLD_TAG,
    GATE_BYPASSED_TAG,
    REVIEW_THRESHOLD_TAG,
    load_alias,
)
from fraudstream.serving.model_router import read_rollout_controls
from fraudstream.settings import Settings
from fraudstream.training.thresholds import load_threshold_config
from fraudstream.training.train_baseline import load_model_config

RUN_NAME = "forced-bad-challenger"


class ForcedChallengerConfig(NamedTuple):
    """The bad version from config/demo.yaml.

    Attributes:
        bypass_gate: Whether a version may be rolled out without the promotion gate.
        decline_threshold: Its threshold.
        odds_factor: Factor on the champion's odds of fraud.
    """

    bypass_gate: bool
    decline_threshold: float
    odds_factor: float


def load_demo_config(path: Path) -> ForcedChallengerConfig:
    """Read what the bad version looks like.

    Args:
        path: YAML file with a ``forced_challenger`` mapping.

    Returns:
        The settings.

    Raises:
        ConfigurationError: If the file does not allow a bypass of the gate, the threshold is not
            between 0 and 1, or the factor is not positive.
    """
    values = yaml.safe_load(path.read_text(encoding="utf-8")).get("forced_challenger")
    if values is None or values.get("bypass_gate") is not True:
        raise ConfigurationError(f"{path} does not allow a bypass of the promotion gate")
    config = ForcedChallengerConfig(**values)
    if not 0 < config.decline_threshold < 1 or config.odds_factor <= 0:
        raise ConfigurationError(
            f"{path} needs a decline_threshold between 0 and 1 and an odds_factor above 0"
        )
    return config


def inflate_scores(booster: lgb.Booster, odds_factor: float) -> None:
    """Multiply the odds of every score, in place.

    Args:
        booster: Binary classifier. A score is the sigmoid of the sum of one leaf per tree, so a
            constant added to the leaves of one tree multiplies the odds.
        odds_factor: Factor on the odds.
    """
    shift = math.log(odds_factor)
    leaf_count = booster.dump_model()["tree_info"][0]["num_leaves"]
    for leaf in range(leaf_count):
        booster.set_leaf_output(0, leaf, booster.get_leaf_output(0, leaf) + shift)


def register_bad_challenger(
    client: MlflowClient, model_name: str, experiment_id: str, config: ForcedChallengerConfig
) -> str:
    """Register the bad copy of the champion and give it the alias challenger.

    Args:
        client: Client for the selected store.
        model_name: Name of the model in the registry.
        experiment_id: MLflow experiment for the run that holds the copy.
        config: How bad it is.

    Returns:
        Number of the new version.

    Raises:
        ModelRegistryError: If there is no champion.
    """
    champion = load_alias(client, model_name, CHAMPION)
    aliases = ModelAliases(client, model_name)
    replaced_version = aliases.get(CHALLENGER)
    inflate_scores(champion.booster, config.odds_factor)
    review_threshold = config.decline_threshold * load_threshold_config().review_fraction
    tags = {
        DECLINE_THRESHOLD_TAG: str(config.decline_threshold),
        REVIEW_THRESHOLD_TAG: str(review_threshold),
        GATE_BYPASSED_TAG: "true",
    }
    with mlflow.start_run(experiment_id=experiment_id, run_name=RUN_NAME):
        version = register.fn(champion.booster, model_name, tags)
    aliases.set_challenger(version)
    get_logger("bad_challenger").warning(
        "forced challenger without the promotion gate",
        extra={
            "model_version": version,
            "champion_version": champion.version,
            "replaced_version": replaced_version,
        },
    )
    return version


def main(arguments: Sequence[str] | None = None) -> None:
    """Register the bad version and roll it out until the rollback.

    Args:
        arguments: Command-line arguments; None reads them from the process.

    Raises:
        ConfigurationError: If a rollout is running, whose challenger this would replace.
    """
    model_config = load_model_config()
    parser = argparse.ArgumentParser(description="Roll out a bad challenger to show a rollback.")
    parser.add_argument("--config", type=Path, required=True, help="the demo config")
    parser.add_argument(
        "--model-name",
        default=model_config.registered_model_name,
        help="registered model that gets the version; default in config/model.yaml",
    )
    options = parser.parse_args(arguments)
    config, settings = load_demo_config(options.config), Settings()
    with create_redis_client(settings) as redis_client:
        if read_rollout_controls(redis_client) != CHAMPION_ONLY:
            raise ConfigurationError("a canary or shadow mode is on; end that rollout first")

    experiment_id = select_experiment(model_config.experiment_name, settings.mlflow_tracking_uri)
    client = create_selected_store_client()
    register_bad_challenger(client, options.model_name, experiment_id, config)
    # Without a shadow step, the canary would start before every scorer has loaded the challenger.
    time.sleep(2 * model_config.alias_poll_seconds)
    roll_out_by_hand(options.model_name, is_demo=True)


if __name__ == "__main__":
    main()
