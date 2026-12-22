"""Tests for the baseline training command, on the fixture with an offline MLflow store."""

import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow.entities import Run

from fraudstream.data.time_split import split_by_time
from fraudstream.features.feature_engineering import compute_raw_features
from fraudstream.training import train_baseline


@pytest.fixture(scope="module")
def runs(
    clean: pd.DataFrame,
    tmp_path_factory: pytest.TempPathFactory,
    restored_mlflow_store: None,  # noqa: ARG001 - requested for its cleanup
) -> list[Run]:
    """Two runs of the same offline command, newest first."""
    folder = tmp_path_factory.mktemp("baseline")
    transactions_path = folder / "transactions.parquet"
    clean.to_parquet(transactions_path, index=False)
    with pytest.MonkeyPatch.context() as patcher:
        patcher.setattr(train_baseline, "OFFLINE_STORE_DIR", folder / "store")
        for _ in range(2):
            train_baseline.main(
                ["--input", str(transactions_path), "--profile", "fixture", "--offline"]
            )
    experiment_name = train_baseline.load_model_config().experiment_name
    return mlflow.search_runs(experiment_names=[experiment_name], output_format="list")


@pytest.fixture(scope="module")
def val(clean: pd.DataFrame) -> pd.DataFrame:
    """The val split of the fixture."""
    return split_by_time(clean, "fixture")["val"]


@pytest.mark.unit
def test_main_offline_logs_finished_run_with_params_and_metric(runs: list[Run]) -> None:
    config = train_baseline.load_model_config()

    assert len(runs) == 2
    for run in runs:
        assert run.info.status == "FINISHED"
        assert "val_pr_auc" in run.data.metrics
        expected_params = {**config.params, "split_profile": "fixture"}
        assert run.data.params == {name: str(value) for name, value in expected_params.items()}


@pytest.mark.unit
def test_main_offline_logged_model_reproduces_metric(runs: list[Run], val: pd.DataFrame) -> None:
    model = mlflow.lightgbm.load_model(f"runs:/{runs[0].info.run_id}/{train_baseline.MODEL_NAME}")

    assert train_baseline.compute_pr_auc(model, val) == pytest.approx(
        runs[0].data.metrics["val_pr_auc"], abs=1e-9
    )


@pytest.mark.unit
def test_main_offline_logged_model_uses_category_as_categorical(
    runs: list[Run], val: pd.DataFrame
) -> None:
    model = mlflow.lightgbm.load_model(f"runs:/{runs[0].info.run_id}/{train_baseline.MODEL_NAME}")
    features = compute_raw_features(val)

    # LightGBM splits categorical features by set membership, written "==".
    splits = model.trees_to_dataframe().dropna(subset=["split_feature"])
    decision_types = splits.groupby("split_feature")["decision_type"].unique()
    assert list(decision_types["category"]) == ["=="]
    assert model.feature_name() == list(features.columns)
    assert np.all((model.predict(features) >= 0) & (model.predict(features) <= 1))


@pytest.mark.unit
def test_main_offline_val_pr_auc_beats_three_times_fraud_rate(
    runs: list[Run], clean: pd.DataFrame
) -> None:
    assert runs[0].data.metrics["val_pr_auc"] > 3 * clean["is_fraud"].mean()


@pytest.mark.unit
def test_main_offline_same_seed_repeats_val_pr_auc(runs: list[Run]) -> None:
    newest, oldest = (run.data.metrics["val_pr_auc"] for run in runs)

    assert newest == pytest.approx(oldest, abs=1e-6)
