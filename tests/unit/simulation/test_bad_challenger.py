"""Tests for the forced bad challenger, with an offline MLflow store."""

from pathlib import Path
from unittest.mock import Mock

import mlflow
import numpy as np
import pandas as pd
import pytest
from fakeredis import FakeRedis
from mlflow import MlflowClient

from fraudstream.exceptions import ConfigurationError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.pipelines.training_pipeline import register
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import GATE_BYPASSED_TAG, load_version, score
from fraudstream.serving.model_router import CANARY_PCT_KEY
from fraudstream.settings import Settings
from fraudstream.simulation import bad_challenger
from fraudstream.simulation.bad_challenger import load_demo_config, register_bad_challenger
from fraudstream.training.promotion_gate import load_gate_config
from fraudstream.training.train_baseline import MODEL_CONFIG_PATH, fit_model

pytestmark = pytest.mark.unit

DEMO_CONFIG_PATH = Path("config/demo.yaml")


@pytest.fixture(scope="module")
def table(clean: pd.DataFrame) -> pd.DataFrame:
    """Feature table of the first rows of the fixture."""
    return compute_feature_table(clean.head(2_000))


@pytest.fixture(scope="module")
def champion_version(offline_client: MlflowClient, table: pd.DataFrame) -> str:
    """A small champion of the model ``forced``."""
    booster = fit_model(select_model_inputs(table), table["is_fraud"], {"num_boost_round": 5})
    tags = {"decline_threshold": "0.5", "review_threshold": "0.25"}
    with mlflow.start_run():
        version = register.fn(booster, "forced", tags)
    ModelAliases(offline_client, "forced").promote(version)
    return version


def test_register_bad_challenger_inflates_odds_and_leaves_champion(
    offline_client: MlflowClient, champion_version: str, table: pd.DataFrame
) -> None:
    config = load_demo_config(DEMO_CONFIG_PATH)
    experiment = offline_client.get_experiment_by_name("tests")
    assert experiment is not None

    version = register_bad_challenger(offline_client, "forced", experiment.experiment_id, config)

    aliases = ModelAliases(offline_client, "forced")
    assert (aliases.get(CHAMPION), aliases.get(CHALLENGER)) == (champion_version, version)
    assert offline_client.get_model_version("forced", version).tags == {
        "decline_threshold": "0.05",
        "review_threshold": "0.025",
        GATE_BYPASSED_TAG: "true",
    }
    good, bad = (
        score(load_version(offline_client, "forced", number).booster, table)
        for number in (champion_version, version)
    )
    np.testing.assert_allclose(bad / (1 - bad), config.odds_factor * good / (1 - good))


def test_only_the_demo_config_can_bypass_the_gate(tmp_path: Path) -> None:
    for path in Path("config").glob("*.yaml"):
        if path != DEMO_CONFIG_PATH:
            with pytest.raises(ConfigurationError, match="does not allow a bypass"):
                load_demo_config(path)
    gate_config = tmp_path / "model.yaml"
    gate_config.write_text(
        MODEL_CONFIG_PATH.read_text(encoding="utf-8") + "  bypass_gate: true\n", encoding="utf-8"
    )
    with pytest.raises(TypeError, match="bypass_gate"):
        load_gate_config(gate_config)


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ("bypass_gate: false, decline_threshold: 0.05, odds_factor: 100", "does not allow"),
        ("decline_threshold: 0.05, odds_factor: 100", "does not allow"),
        ("bypass_gate: true, decline_threshold: 0, odds_factor: 100", "between 0 and 1"),
        ("bypass_gate: true, decline_threshold: 0.05, odds_factor: 0", "above 0"),
    ],
)
def test_load_demo_config_invalid_values_raise(tmp_path: Path, values: str, message: str) -> None:
    path = tmp_path / "demo.yaml"
    path.write_text(f"forced_challenger: {{ {values} }}", encoding="utf-8")

    with pytest.raises(ConfigurationError, match=message):
        load_demo_config(path)


@pytest.fixture
def steps(monkeypatch: pytest.MonkeyPatch, settings: Settings) -> Mock:
    """Records what main does, in order; Redis is empty."""
    steps = Mock()
    monkeypatch.setattr(bad_challenger, "Settings", lambda: settings)
    monkeypatch.setattr(bad_challenger, "select_experiment", Mock())
    monkeypatch.setattr(bad_challenger, "create_selected_store_client", Mock())
    monkeypatch.setattr(bad_challenger, "register_bad_challenger", steps.register)
    monkeypatch.setattr(bad_challenger.time, "sleep", steps.sleep)
    monkeypatch.setattr(bad_challenger, "roll_out_by_hand", steps.roll_out)
    steps.redis = FakeRedis(decode_responses=True)
    monkeypatch.setattr(bad_challenger, "create_redis_client", lambda _: steps.redis)
    return steps


def test_main_rolls_out_once_every_scorer_has_the_challenger(steps: Mock) -> None:
    bad_challenger.main(["--config", str(DEMO_CONFIG_PATH), "--model-name", "other"])

    assert [name for name, _, _ in steps.mock_calls] == ["register", "sleep", "roll_out"]
    steps.sleep.assert_called_once_with(60)
    steps.roll_out.assert_called_once_with("other", is_demo=True)


def test_main_during_another_rollout_raises_and_registers_nothing(steps: Mock) -> None:
    steps.redis.set(CANARY_PCT_KEY, 10)

    with pytest.raises(ConfigurationError, match="end that rollout first"):
        bad_challenger.main(["--config", str(DEMO_CONFIG_PATH)])

    steps.register.assert_not_called()
