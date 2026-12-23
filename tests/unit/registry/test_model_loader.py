"""Tests for loading registered models, in an offline MLflow store."""

from itertools import chain, repeat
from threading import Event, Thread
from typing import NamedTuple
from unittest.mock import Mock

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow import MlflowClient
from prometheus_client import REGISTRY

from fraudstream.exceptions import ModelRegistryError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.pipelines import training_pipeline as pipeline
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import (
    LiveModelWatcher,
    load_alias,
    load_version,
    score,
)
from fraudstream.training.train_baseline import fit_model

MODEL_NAME = "loader-test"


def count_errors(kind: str) -> float:
    """Read how many errors of a kind this process has counted."""
    value = REGISTRY.get_sample_value("scoring_errors_total", {"kind": kind})
    assert value is not None
    return value


class Registered(NamedTuple):
    """A model stored as version 1 with both thresholds and as version 2 without any."""

    client: MlflowClient
    booster: lgb.Booster
    rows: pd.DataFrame


@pytest.fixture(scope="module")
def registered(clean: pd.DataFrame, offline_client: MlflowClient) -> Registered:
    """The two versions; the first is champion."""
    rows = compute_feature_table(clean.head(2000))
    booster = fit_model(select_model_inputs(rows), rows["is_fraud"], {"num_boost_round": 5})
    with mlflow.start_run():
        pipeline.register.fn(
            booster, MODEL_NAME, {"decline_threshold": "0.25", "review_threshold": "0.1"}
        )
        pipeline.register.fn(booster, MODEL_NAME, {})
    ModelAliases(offline_client, MODEL_NAME).promote("1")
    return Registered(offline_client, booster, rows)


@pytest.mark.unit
def test_load_alias_returns_model_with_its_thresholds(registered: Registered) -> None:
    loaded = load_alias(registered.client, MODEL_NAME, CHAMPION)

    assert loaded.version == "1"
    assert loaded.decline_threshold == 0.25
    assert loaded.review_threshold == 0.1
    np.testing.assert_array_equal(
        score(loaded.booster, registered.rows), score(registered.booster, registered.rows)
    )


@pytest.mark.unit
def test_load_alias_unset_raises(registered: Registered) -> None:
    with pytest.raises(ModelRegistryError, match="has no challenger"):
        load_alias(registered.client, MODEL_NAME, CHALLENGER)


@pytest.mark.unit
def test_load_version_without_threshold_raises(registered: Registered) -> None:
    with pytest.raises(ModelRegistryError, match="version 2 has no decline_threshold"):
        load_version(registered.client, MODEL_NAME, "2")


@pytest.fixture
def aliases(registered: Registered, request: pytest.FixtureRequest) -> ModelAliases:
    """Aliases of a new model with versions 1 to 3; 1 is champion and 3 has no thresholds."""
    thresholds = {"decline_threshold": "0.25", "review_threshold": "0.1"}
    with mlflow.start_run():
        for tags in (thresholds, thresholds, {}):
            pipeline.register.fn(registered.booster, request.node.name, tags)
    aliases = ModelAliases(registered.client, request.node.name)
    aliases.promote("1")
    return aliases


@pytest.fixture
def watcher(
    registered: Registered,
    aliases: ModelAliases,  # noqa: ARG001 - the watcher needs the champion
    request: pytest.FixtureRequest,
) -> LiveModelWatcher:
    """A watcher that has loaded version 1 as the only live model."""
    return LiveModelWatcher(registered.client, request.node.name)


@pytest.mark.unit
def test_live_model_watcher_without_champion_raises(
    registered: Registered, request: pytest.FixtureRequest
) -> None:
    registered.client.create_registered_model(request.node.name)

    with pytest.raises(ModelRegistryError, match="has no champion"):
        LiveModelWatcher(registered.client, request.node.name)


@pytest.mark.unit
def test_refresh_moved_aliases_swaps_both_models(
    watcher: LiveModelWatcher, aliases: ModelAliases
) -> None:
    before = watcher.models
    aliases.promote("2")
    aliases.set_challenger("1")

    watcher.refresh()

    assert (before.champion.version, before.challenger) == ("1", None)
    assert watcher.models.champion.version == "2"
    # The same object: a version in memory is not downloaded again.
    assert watcher.models.challenger is before.champion


@pytest.mark.unit
def test_refresh_broken_challenger_still_swaps_champion(
    watcher: LiveModelWatcher, aliases: ModelAliases
) -> None:
    aliases.promote("2")
    aliases.set_challenger("3")
    errors_before = count_errors("challenger_load")

    watcher.refresh()

    assert watcher.models.champion.version == "2"
    assert watcher.models.challenger is None
    assert count_errors("challenger_load") == errors_before + 1


@pytest.mark.unit
def test_refresh_broken_champion_raises_and_keeps_models(
    watcher: LiveModelWatcher, aliases: ModelAliases
) -> None:
    before = watcher.models
    aliases.promote("3")

    with pytest.raises(ModelRegistryError, match="version 3 has no decline_threshold"):
        watcher.refresh()

    assert watcher.models == before


@pytest.mark.unit
def test_run_failing_refresh_tries_again(
    watcher: LiveModelWatcher, monkeypatch: pytest.MonkeyPatch
) -> None:
    stop = Event()
    errors_before = count_errors("model_refresh")
    refresh = Mock(side_effect=chain([OSError("no MLflow")], repeat(None)))
    monkeypatch.setattr(watcher, "refresh", refresh)
    thread = Thread(target=watcher.run, args=(0.001, stop), daemon=True)

    thread.start()
    while refresh.call_count < 2:
        thread.join(0.001)
        assert thread.is_alive()
    stop.set()
    thread.join(5)

    assert not thread.is_alive()
    assert count_errors("model_refresh") == errors_before + 1
