"""Tests for canary routing and decisions."""

import hashlib

import pytest
from fakeredis import FakeRedis

from fraudstream.exceptions import ConfigurationError
from fraudstream.registry.model_loader import LiveModels, LoadedModel
from fraudstream.serving.model_router import decide, pick_model, read_canary_pct

pytestmark = pytest.mark.unit

OLD = LoadedModel("1", None, decline_threshold=0.5, review_threshold=0.25)
NEW = LoadedModel("2", None, decline_threshold=0.5, review_threshold=0.25)
TRANS_NUMS = [f"txn-{number}" for number in range(1_000)]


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


@pytest.mark.parametrize(("stored", "canary_pct"), [(None, 0), ("0", 0), ("25", 25), ("100", 100)])
def test_read_canary_pct_returns_stored_value_or_zero(stored: str | None, canary_pct: int) -> None:
    client = FakeRedis(decode_responses=True)
    if stored is not None:
        client.set("canary_pct", stored)

    assert read_canary_pct(client) == canary_pct


@pytest.mark.parametrize("stored", ["-1", "101", "2.5", "all", ""])
def test_read_canary_pct_invalid_value_raises(stored: str) -> None:
    client = FakeRedis(decode_responses=True)
    client.set("canary_pct", stored)

    with pytest.raises(ConfigurationError, match="canary_pct"):
        read_canary_pct(client)
