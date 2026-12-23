"""Tests for loading registered models, in an offline MLflow store."""

from typing import NamedTuple

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow import MlflowClient

from fraudstream.exceptions import ModelRegistryError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.pipelines import training_pipeline as pipeline
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import load_alias, load_version, score
from fraudstream.training.train_baseline import fit_model

MODEL_NAME = "loader-test"


class Registered(NamedTuple):
    """A model stored as version 1 with a threshold and as version 2 without one."""

    client: MlflowClient
    booster: lgb.Booster
    rows: pd.DataFrame


@pytest.fixture(scope="module")
def registered(clean: pd.DataFrame, offline_client: MlflowClient) -> Registered:
    """The two versions; the first is champion."""
    rows = compute_feature_table(clean.head(2000))
    booster = fit_model(select_model_inputs(rows), rows["is_fraud"], {"num_boost_round": 5})
    with mlflow.start_run():
        pipeline.register.fn(booster, MODEL_NAME, {"decline_threshold": "0.25"})
        pipeline.register.fn(booster, MODEL_NAME, {})
    ModelAliases(offline_client, MODEL_NAME).promote("1")
    return Registered(offline_client, booster, rows)


@pytest.mark.unit
def test_load_alias_returns_model_with_its_threshold(registered: Registered) -> None:
    loaded = load_alias(registered.client, MODEL_NAME, CHAMPION)

    assert loaded.version == "1"
    assert loaded.decline_threshold == 0.25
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
