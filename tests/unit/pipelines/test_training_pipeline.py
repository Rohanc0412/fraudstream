"""Tests for the training pipeline, on the fixture with offline MLflow and Prefect stores."""

import json
from pathlib import Path
from typing import NamedTuple
from unittest.mock import Mock

import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow import MlflowClient
from mlflow.entities import Run
from mlflow.entities.model_registry import ModelVersion

from fraudstream.data.time_split import split_by_time
from fraudstream.exceptions import DataValidationError
from fraudstream.features import batch_feature_builder
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.monitoring.drift_detector import read_reference
from fraudstream.pipelines import training_pipeline as pipeline
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import score
from fraudstream.training import train_baseline
from fraudstream.training.evaluation import pr_auc
from fraudstream.training.thresholds import choose_thresholds, load_threshold_config

TRIALS = 3


class PipelineRuns(NamedTuple):
    """What two runs of the same command left behind.

    Attributes:
        versions: Registered versions, oldest first.
        parents: Pipeline run of each version.
        table_builds: How often the feature table was computed.
        splits: Splits of the feature table.
    """

    versions: list[ModelVersion]
    parents: list[Run]
    table_builds: int
    splits: dict[str, pd.DataFrame]


@pytest.fixture(scope="module")
def runs(
    clean: pd.DataFrame,
    tmp_path_factory: pytest.TempPathFactory,
    prefect_server: None,  # noqa: ARG001 - requested for its server
    restored_mlflow_store: None,  # noqa: ARG001 - requested for its cleanup
) -> PipelineRuns:
    """Two runs of the offline command with unchanged data."""
    folder = tmp_path_factory.mktemp("pipeline")
    transactions_path, features_dir = folder / "transactions.parquet", folder / "features"
    clean.to_parquet(transactions_path, index=False)
    compute = Mock(wraps=batch_feature_builder.compute_feature_table)
    with pytest.MonkeyPatch.context() as patcher:
        patcher.setattr(train_baseline, "OFFLINE_STORE_DIR", folder / "store")
        patcher.setattr(batch_feature_builder, "compute_feature_table", compute)
        for _ in range(2):
            pipeline.main(
                [
                    *("--input", str(transactions_path), "--features-dir", str(features_dir)),
                    *("--profile", "fixture", "--trials", str(TRIALS), "--offline"),
                ]
            )

    client = MlflowClient()
    model_name = train_baseline.load_model_config().registered_model_name
    versions = sorted(
        client.search_model_versions(f"name='{model_name}'"), key=lambda found: int(found.version)
    )
    (table_path,) = features_dir.iterdir()
    return PipelineRuns(
        versions=versions,
        parents=[client.get_run(version.run_id) for version in versions],
        table_builds=compute.call_count,
        splits=split_by_time(pd.read_parquet(table_path), "fixture"),
    )


def score_with_registered_model(version: ModelVersion, rows: pd.DataFrame) -> np.ndarray:
    """Score rows with the model as the registry returns it."""
    model = mlflow.lightgbm.load_model(f"models:/{version.name}/{version.version}")
    return score(model, rows)


@pytest.mark.unit
def test_main_offline_registers_one_finished_version_per_run(runs: PipelineRuns) -> None:
    assert [int(version.version) for version in runs.versions] == [1, 2]
    assert [parent.info.status for parent in runs.parents] == ["FINISHED", "FINISHED"]


@pytest.mark.unit
def test_main_offline_first_version_becomes_champion(runs: PipelineRuns) -> None:
    assert runs.parents[0].data.tags["gate_result"] == "bootstrap"


@pytest.mark.unit
def test_main_offline_equal_second_version_is_rejected(runs: PipelineRuns) -> None:
    tags = runs.parents[1].data.tags

    assert tags["gate_result"] == "rejected"
    assert tags["gate_reasons"] == "pr_auc,cost"
    assert tags["gate_champion_version"] == "1"
    aliases = ModelAliases(MlflowClient(), runs.versions[0].name)
    assert aliases.get(CHAMPION) == "1"
    assert aliases.get(CHALLENGER) is None


@pytest.mark.unit
def test_main_offline_unchanged_data_builds_features_once(runs: PipelineRuns) -> None:
    assert runs.table_builds == 1


@pytest.mark.unit
def test_main_offline_threshold_tags_come_from_val(runs: PipelineRuns) -> None:
    version, val = runs.versions[0], runs.splits["val"]
    scores = score_with_registered_model(version, val)

    expected = choose_thresholds(val["is_fraud"], val["amt"], scores, load_threshold_config())

    assert float(version.tags["decline_threshold"]) == expected.decline_threshold
    assert float(version.tags["review_threshold"]) == expected.review_threshold


@pytest.mark.unit
def test_main_offline_metric_tags_come_from_holdout(runs: PipelineRuns) -> None:
    version, holdout = runs.versions[0], runs.splits["holdout"]
    scores = score_with_registered_model(version, holdout)
    is_legitimate = holdout["is_fraud"].to_numpy() == 0
    declined = scores[is_legitimate] >= float(version.tags["decline_threshold"])

    assert float(version.tags["pr_auc"]) == pytest.approx(pr_auc(holdout["is_fraud"], scores))
    assert float(version.tags["false_decline_rate"]) == pytest.approx(declined.mean())
    stopped = scores[~is_legitimate] >= float(version.tags["review_threshold"])
    assert float(version.tags["capture_rate"]) == pytest.approx(stopped.mean())


@pytest.mark.unit
def test_main_offline_version_has_slices_artifact(runs: PipelineRuns, tmp_path: Path) -> None:
    version = runs.versions[0]

    path = MlflowClient().download_artifacts(version.run_id, "slices.json", str(tmp_path))

    report = json.loads(Path(path).read_text(encoding="utf-8"))
    assert report["overall"]["rows"] == len(runs.splits["holdout"])
    assert str(report["overall"]["pr_auc"]) == version.tags["pr_auc"]
    assert report["by_category"]
    assert report["by_hour_bucket"]


@pytest.mark.unit
def test_main_offline_version_has_drift_reference(runs: PipelineRuns, tmp_path: Path) -> None:
    version, splits = runs.versions[0], runs.splits

    path = MlflowClient().download_artifacts(version.run_id, "drift_reference", str(tmp_path))

    reference = read_reference(Path(path))
    names = list(FEATURE_NAMES)
    # The fixture's train split is small enough to be kept whole, in another order.
    pd.testing.assert_frame_equal(
        reference.features.sort_values(names, ignore_index=True),
        splits["train"][names].sort_values(names, ignore_index=True),
    )
    expected_scores = score_with_registered_model(version, splits["holdout"])
    np.testing.assert_allclose(reference.holdout_scores, expected_scores)


@pytest.mark.unit
def test_main_offline_logs_each_trial_as_child_run(runs: PipelineRuns) -> None:
    parent = runs.parents[0]

    children = mlflow.search_runs(
        experiment_ids=[parent.info.experiment_id],
        filter_string=f"tags.`mlflow.parentRunId` = '{parent.info.run_id}'",
        output_format="list",
    )

    assert {child.info.run_name for child in children} == {"trial-0", "trial-1", "trial-2"}
    scores = [child.data.metrics["val_pr_auc"] for child in children]
    assert parent.data.metrics["val_pr_auc"] == max(scores)


@pytest.mark.unit
def test_main_offline_final_model_repeats_best_trial(runs: PipelineRuns) -> None:
    val = runs.splits["val"]

    scores = score_with_registered_model(runs.versions[0], val)

    assert pr_auc(val["is_fraud"], scores) == pytest.approx(
        runs.parents[0].data.metrics["val_pr_auc"], abs=1e-9
    )


@pytest.mark.unit
def test_main_offline_same_seed_repeats_tags(runs: PipelineRuns) -> None:
    first, second = (
        {name: float(value) for name, value in version.tags.items()} for version in runs.versions
    )

    assert first == pytest.approx(second, abs=1e-6)


@pytest.mark.unit
def test_main_offline_holdout_pr_auc_is_at_least_baseline(
    runs: PipelineRuns, clean: pd.DataFrame
) -> None:
    splits = split_by_time(clean, "fixture")
    baseline = train_baseline.fit_baseline(
        splits["train"], train_baseline.load_model_config().params
    )

    baseline_pr_auc = train_baseline.compute_pr_auc(baseline, splits["holdout"])

    assert float(runs.versions[0].tags["pr_auc"]) >= baseline_pr_auc


@pytest.mark.unit
def test_evaluate_on_holdout_one_class_raises(
    clean: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mlflow, "log_artifact", Mock())
    legitimate = clean[clean["is_fraud"] == 0].head(10)

    with pytest.raises(DataValidationError, match="in holdout"):
        # fn is the plain function, without Prefect.
        pipeline.evaluate_on_holdout.fn(legitimate, np.zeros(len(legitimate)))
