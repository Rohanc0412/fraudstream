"""Tests for canary routing and decisions."""

import hashlib
import random
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from fakeredis import FakeRedis

from fraudstream.data.event_models import TransactionEvent
from fraudstream.exceptions import ConfigurationError, ModelRegistryError
from fraudstream.features.feature_engineering import CardState
from fraudstream.registry.model_loader import LiveModels, LoadedModel
from fraudstream.serving.model_router import (
    RolloutControls,
    RolloutControlsCache,
    decide,
    load_refresh_events,
    pick_model,
    read_rollout_controls,
    route,
    score_transaction,
    write_rollout_controls,
)
from fraudstream.streaming.transaction_replayer import build_events
from tests.fixtures.fake_explainer import FirstFeaturesExplainer

pytestmark = pytest.mark.unit

OLD = LoadedModel("1", None, decline_threshold=0.5, review_threshold=0.25)
NEW = LoadedModel("2", None, decline_threshold=0.5, review_threshold=0.25)
TRANS_NUMS = [f"txn-{number}" for number in range(1_000)]


@pytest.fixture
def event(clean: pd.DataFrame) -> TransactionEvent:
    """One transaction."""
    return next(iter(build_events(clean.head(1))))


@pytest.fixture(scope="module")
def random_ids() -> list[str]:
    """100,000 random IDs in the form of trans_num, the same in every run."""
    generator = random.Random(42)  # noqa: S311 - test data, not a secret
    return [f"{generator.getrandbits(128):032x}" for _ in range(100_000)]


def test_route_same_trans_num_always_gives_same_role() -> None:
    first = [route(trans_num, 50) for trans_num in TRANS_NUMS]

    assert [route(trans_num, 50) for trans_num in TRANS_NUMS] == first
    assert set(first) == {"champion", "challenger"}


def test_route_at_10_pct_sends_a_tenth_to_challenger(random_ids: list[str]) -> None:
    routed = [route(trans_num, 10) for trans_num in random_ids]

    assert 0.095 <= routed.count("challenger") / len(routed) <= 0.105


@pytest.mark.parametrize(("canary_pct", "role"), [(0, "champion"), (100, "challenger")])
def test_route_at_limits_uses_one_role(random_ids: list[str], canary_pct: int, role: str) -> None:
    assert {route(trans_num, canary_pct) for trans_num in random_ids} == {role}


@pytest.mark.parametrize("canary_pct", [0, 5, 50, 100])
def test_pick_model_uses_challenger_below_canary_pct(canary_pct: int) -> None:
    for trans_num in TRANS_NUMS:
        role, model = pick_model(trans_num, LiveModels(OLD, NEW), canary_pct)

        # Design rule 4, written out.
        is_canary = int(hashlib.sha256(trans_num.encode()).hexdigest(), 16) % 100 < canary_pct
        assert (role, model) == (("challenger", NEW) if is_canary else ("champion", OLD))


def test_pick_model_without_challenger_uses_champion() -> None:
    picked = {pick_model(trans_num, LiveModels(OLD, None), 100) for trans_num in TRANS_NUMS}

    assert picked == {("champion", OLD)}


@pytest.mark.parametrize(
    ("score", "decision"),
    [(0.0, "approve"), (0.249, "approve"), (0.25, "review"), (0.499, "review"), (0.5, "decline")],
)
def test_decide_uses_thresholds_of_model(score: float, decision: str) -> None:
    assert decide(score, OLD) == decision


class FixedModel:
    """Booster that gives every row the same score."""

    def __init__(self, fraud_score: float) -> None:
        """Choose the score."""
        self._fraud_score = fraud_score

    def predict(self, rows: pd.DataFrame) -> np.ndarray:
        """Score rows of model inputs."""
        return np.full(len(rows), self._fraud_score)


@pytest.mark.parametrize(
    ("fraud_score", "reason_count"),
    [(0.1, 0), (0.3, 3), (0.9, 3)],
    ids=["approve", "review", "decline"],
)
def test_score_transaction_explains_all_but_approvals(
    event: TransactionEvent, fraud_score: float, reason_count: int
) -> None:
    model = OLD._replace(booster=FixedModel(fraud_score), explainer=FirstFeaturesExplainer())

    decision = score_transaction(event, CardState(), LiveModels(model, None), 0)

    assert len(decision.reasons) == reason_count


def test_score_transaction_decline_without_explainer_raises(event: TransactionEvent) -> None:
    model = OLD._replace(booster=FixedModel(0.9))

    with pytest.raises(ModelRegistryError, match="version 1 was loaded without an explainer"):
        score_transaction(event, CardState(), LiveModels(model, None), 0)


def make_client(**stored: str) -> FakeRedis:
    """A Redis with some of the rollout keys."""
    client = FakeRedis(decode_responses=True)
    for name, value in stored.items():
        client.set(f"rollout:{name}", value)
    return client


def test_read_rollout_controls_without_keys_is_zero_and_off() -> None:
    assert read_rollout_controls(make_client()) == (0, False)


@pytest.mark.parametrize(("stored", "canary_pct"), [("0", 0), ("25", 25), ("100", 100)])
def test_read_rollout_controls_returns_stored_canary_pct(stored: str, canary_pct: int) -> None:
    assert read_rollout_controls(make_client(canary_pct=stored)).canary_pct == canary_pct


@pytest.mark.parametrize(("stored", "is_shadow_on"), [("on", True), ("off", False)])
def test_read_rollout_controls_returns_stored_shadow(stored: str, is_shadow_on: bool) -> None:
    assert read_rollout_controls(make_client(shadow=stored)).is_shadow_on is is_shadow_on


@pytest.mark.parametrize("controls", [RolloutControls(10, True), RolloutControls(0, False)])
def test_write_rollout_controls_is_read_back(controls: RolloutControls) -> None:
    client = make_client(canary_pct="50", shadow="on")

    write_rollout_controls(client, controls)

    assert read_rollout_controls(client) == controls


@pytest.mark.parametrize("stored", ["-1", "101", "2.5", "all", ""])
def test_read_rollout_controls_invalid_canary_pct_raises(stored: str) -> None:
    with pytest.raises(ConfigurationError, match="rollout:canary_pct"):
        read_rollout_controls(make_client(canary_pct=stored))


@pytest.mark.parametrize("stored", ["1", "ON", "true", ""])
def test_read_rollout_controls_invalid_shadow_raises(stored: str) -> None:
    with pytest.raises(ConfigurationError, match="rollout:shadow"):
        read_rollout_controls(make_client(shadow=stored))


def test_rollout_controls_cache_reads_redis_every_n_events() -> None:
    client = make_client(canary_pct="10")
    cache = RolloutControlsCache(client, refresh_events=3)

    seen = [cache.get_for_next_event().canary_pct]
    client.set("rollout:canary_pct", 20)
    seen += [cache.get_for_next_event().canary_pct for _ in range(5)]

    assert seen == [10, 10, 10, 20, 20, 20]


def test_load_refresh_events_reads_project_config() -> None:
    assert load_refresh_events() >= 1


@pytest.mark.parametrize("value", ["0", "-5", "2.5", "often"])
def test_load_refresh_events_invalid_value_raises(tmp_path: Path, value: str) -> None:
    path = tmp_path / "rollout.yaml"
    path.write_text(f"controls_refresh_events: {value}", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="controls_refresh_events"):
        load_refresh_events(path)
