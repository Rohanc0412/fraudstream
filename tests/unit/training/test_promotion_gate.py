"""Tests for the promotion gate, with models trained on the fixture."""

from pathlib import Path
from unittest.mock import Mock

import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow import MlflowClient

from fraudstream.data.time_split import split_by_time
from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.pipelines import training_pipeline as pipeline
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import LoadedModel, score
from fraudstream.training import promotion_gate
from fraudstream.training.promotion_gate import gate, load_gate_config
from fraudstream.training.thresholds import choose_thresholds, load_threshold_config
from fraudstream.training.train_baseline import fit_model, load_model_config

WEAK_CATEGORY = "gas_transport"


@pytest.fixture(scope="module")
def splits(clean: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Splits of the feature table."""
    return split_by_time(compute_feature_table(clean), "fixture")


def train_model(train: pd.DataFrame, val: pd.DataFrame) -> LoadedModel:
    """Fit a model on train and choose its threshold on val, as the pipeline does."""
    booster = fit_model(select_model_inputs(train), train["is_fraud"], load_model_config().params)
    thresholds = choose_thresholds(
        val["is_fraud"], val["amt"], score(booster, val), load_threshold_config()
    )
    return LoadedModel("0", booster, thresholds.decline_threshold, thresholds.review_threshold)


@pytest.fixture(scope="module")
def models(splits: dict[str, pd.DataFrame]) -> dict[str, LoadedModel]:
    """A good model and two that were trained on damaged data."""
    train, val = splits["train"], splits["val"]
    is_removed = (train["category"] == WEAK_CATEGORY) & (train["is_fraud"] == 1)
    seed = int(load_model_config().params["seed"])
    return {
        "good": train_model(train, val),
        "small_sample": train_model(train.sample(frac=0.05, random_state=seed), val),
        "blind_to_category": train_model(train[~is_removed], val),
    }


@pytest.mark.unit
@pytest.mark.parametrize(
    ("challenger", "reason"),
    [
        ("small_sample", "pr_auc"),
        ("blind_to_category", f"slice:{WEAK_CATEGORY}"),
        ("good", "pr_auc"),
    ],
)
def test_gate_challenger_not_better_than_champion_is_rejected(
    models: dict[str, LoadedModel],
    splits: dict[str, pd.DataFrame],
    challenger: str,
    reason: str,
) -> None:
    has_passed, reasons = gate(models["good"], models[challenger], splits["holdout"])

    assert not has_passed
    assert reason in reasons


@pytest.mark.unit
def test_gate_better_challenger_passes_without_reasons(
    models: dict[str, LoadedModel], splits: dict[str, pd.DataFrame]
) -> None:
    assert gate(models["small_sample"], models["good"], splits["holdout"]) == (True, [])


@pytest.mark.unit
@pytest.mark.parametrize(
    ("champion", "challenger", "expected_champion", "expected_result"),
    [
        ("good", "small_sample", "1", "rejected"),
        ("good", "blind_to_category", "1", "rejected"),
        ("good", "good", "1", "rejected"),
        ("small_sample", "good", "2", "passed"),
    ],
)
def test_gate_and_promote_moves_champion_only_after_pass(
    models: dict[str, LoadedModel],
    splits: dict[str, pd.DataFrame],
    offline_client: MlflowClient,
    champion: str,
    challenger: str,
    expected_champion: str,
    expected_result: str,
) -> None:
    name = f"{champion}-{challenger}"
    with mlflow.start_run() as run:
        for key in (champion, challenger):
            model = models[key]
            tags = {
                "decline_threshold": str(model.decline_threshold),
                "review_threshold": str(model.review_threshold),
            }
            version = pipeline.register.fn(model.booster, name, tags)
            pipeline.gate_and_promote.fn(offline_client, name, version, splits["holdout"])

    _, reasons = gate(models[champion], models[challenger], splits["holdout"])
    run_tags = offline_client.get_run(run.info.run_id).data.tags
    assert ModelAliases(offline_client, name).get(CHAMPION) == expected_champion
    assert run_tags["gate_result"] == expected_result
    assert run_tags["gate_reasons"] == ",".join(reasons)


@pytest.mark.unit
@pytest.mark.parametrize(("challenger", "expected"), [("good", "2"), ("small_sample", None)])
def test_gate_and_promote_before_rollout_sets_only_challenger(
    models: dict[str, LoadedModel],
    splits: dict[str, pd.DataFrame],
    offline_client: MlflowClient,
    challenger: str,
    expected: str | None,
) -> None:
    name = f"rollout-{challenger}"
    with mlflow.start_run():
        for key in ("small_sample", challenger):
            tags = {
                "decline_threshold": str(models[key].decline_threshold),
                "review_threshold": str(models[key].review_threshold),
            }
            version = pipeline.register.fn(models[key].booster, name, tags)
            pipeline.gate_and_promote.fn(
                offline_client, name, version, splits["holdout"], should_roll_out=True
            )

    aliases = ModelAliases(offline_client, name)
    assert (aliases.get(CHAMPION), aliases.get(CHALLENGER)) == ("1", expected)


@pytest.fixture
def rows() -> pd.DataFrame:
    """Ten frauds and ten legitimate transactions per category; ``travel`` has no fraud.

    Every amount is 100 dollars, and a false decline costs 15.
    """
    categories = ["home", "misc_net", "travel"]
    labels = ([1] * 10 + [0] * 10) * 2 + [0] * 20
    return pd.DataFrame(
        {
            "category": np.repeat(categories, 20),
            "is_fraud": labels,
            "amt": 100.0,
            "ts": pd.Timestamp("2019-02-10", tz="UTC"),
        }
    )


def gate_scores(
    monkeypatch: pytest.MonkeyPatch,
    rows: pd.DataFrame,
    champion: np.ndarray,
    challenger: np.ndarray,
    thresholds: tuple[float, float] = (0.5, 0.5),
) -> list[str]:
    """Run the gate on given scores, because exact metrics are hard to get from real models."""
    monkeypatch.setattr(promotion_gate, "score", lambda scores, _: scores)
    old, new = (
        LoadedModel("0", scores, threshold, threshold)
        for scores, threshold in zip((champion, challenger), thresholds, strict=True)
    )
    return gate(old, new, rows)[1]


@pytest.fixture
def many_rows(rows: pd.DataFrame) -> pd.DataFrame:
    """The rows 20 times: 400 frauds and 800 legitimate transactions, so rates below 1% exist."""
    return pd.concat([rows] * 20, ignore_index=True)


def make_champion_and_challenger(
    rows: pd.DataFrame, missed_frauds: int, false_declines: int, champion_false_declines: int = 0
) -> tuple[pd.Series, pd.Series]:
    """Scores of a champion that misses some fraud and of a challenger that misses none.

    At a threshold of 0.5, each declines the given number of legitimate transactions.
    """
    is_fraud = rows["is_fraud"] == 1
    challenger = is_fraud * 0.8 + 0.1
    champion = challenger.copy()
    champion[rows.index[is_fraud][:missed_frauds]] = 0.0
    champion[rows.index[~is_fraud][:champion_false_declines]] = 0.6
    challenger[rows.index[~is_fraud][:false_declines]] = 0.6
    return champion, challenger


@pytest.mark.unit
def test_gate_higher_recall_with_small_rise_of_false_declines_passes(
    monkeypatch: pytest.MonkeyPatch, many_rows: pd.DataFrame
) -> None:
    # 200 missed frauds cost 20,000 dollars; 4 false declines, a rate of 0.5%, cost 60.
    champion, challenger = make_champion_and_challenger(many_rows, 200, false_declines=4)

    assert gate_scores(monkeypatch, many_rows, champion, challenger) == []


@pytest.mark.unit
@pytest.mark.parametrize(("false_declines", "expected"), [(8, []), (9, ["fdr_increase"])])
def test_gate_cheaper_challenger_is_rejected_only_above_increase_limit(
    monkeypatch: pytest.MonkeyPatch,
    many_rows: pd.DataFrame,
    false_declines: int,
    expected: list[str],
) -> None:
    # The champion declines none of 800; 8 more are exactly the 1 percentage point allowed.
    champion, challenger = make_champion_and_challenger(many_rows, 200, false_declines)

    assert gate_scores(monkeypatch, many_rows, champion, challenger) == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    ("champion_declines", "false_declines", "expected"),
    [
        (4, 18, []),  # +0.35 points, as a model retrained after tactic_shift.
        (4, 135, ["fdr_increase"]),  # +3.27 points, as make force-bad-challenger.
        (120, 134, []),  # The same +0.35 points from 3%: only the increase counts.
    ],
)
def test_gate_false_decline_limit_is_relative_to_champion(
    monkeypatch: pytest.MonkeyPatch,
    many_rows: pd.DataFrame,
    champion_declines: int,
    false_declines: int,
    expected: list[str],
) -> None:
    # 4,000 legitimate transactions, so that 1 of them is 0.025 points.
    rows = pd.concat([many_rows] * 5, ignore_index=True)
    champion, challenger = make_champion_and_challenger(
        rows, 200, false_declines, champion_declines
    )

    assert gate_scores(monkeypatch, rows, champion, challenger) == expected


@pytest.mark.unit
@pytest.mark.parametrize(("false_declines", "expected"), [(6, []), (7, ["cost"])])
def test_gate_challenger_that_costs_more_is_rejected_below_increase_limit(
    monkeypatch: pytest.MonkeyPatch,
    many_rows: pd.DataFrame,
    false_declines: int,
    expected: list[str],
) -> None:
    # The champion ranks 1 fraud last and misses it: 100 dollars, against 90 or 105.
    champion, challenger = make_champion_and_challenger(many_rows, 1, false_declines)
    monkeypatch.setattr(
        promotion_gate, "load_gate_config", lambda: load_gate_config()._replace(min_pr_auc_gain=0)
    )

    assert gate_scores(monkeypatch, many_rows, champion, challenger) == expected


@pytest.mark.unit
def test_gate_more_false_declines_at_own_threshold_gives_cost_and_increase(
    monkeypatch: pytest.MonkeyPatch, rows: pd.DataFrame
) -> None:
    perfect = rows["is_fraud"] * 0.8 + 0.1
    worse = perfect.where(rows.index != 0, 0.0)

    reasons = gate_scores(monkeypatch, rows, worse, perfect, thresholds=(0.5, 0.05))

    assert reasons == ["cost", "fdr_increase"]


@pytest.mark.unit
def test_gate_slice_drop_is_reported_although_overall_improves(
    monkeypatch: pytest.MonkeyPatch, rows: pd.DataFrame
) -> None:
    is_home, is_fraud = rows["category"] == "home", rows["is_fraud"] == 1
    perfect = is_fraud * 0.8 + 0.1
    champion = perfect.where(is_home | ~is_fraud, 0.0)
    challenger = perfect.where(rows.index != 0, 0.0)

    reasons = gate_scores(monkeypatch, rows, champion, challenger)

    assert reasons == ["slice:home"]


@pytest.mark.unit
def test_gate_holdout_without_fraud_raises(
    monkeypatch: pytest.MonkeyPatch, rows: pd.DataFrame
) -> None:
    legitimate = rows[rows["is_fraud"] == 0]
    scores = np.zeros(len(legitimate))

    with pytest.raises(DataValidationError, match="gate needs fraud"):
        gate_scores(monkeypatch, legitimate, scores, scores)


@pytest.mark.unit
def test_gate_scores_both_models_on_same_rows(
    monkeypatch: pytest.MonkeyPatch, rows: pd.DataFrame
) -> None:
    fake_score = Mock(return_value=rows["is_fraud"].to_numpy(dtype=float))
    monkeypatch.setattr(promotion_gate, "score", fake_score)

    gate(LoadedModel("1", "old", 0.5, 0.5), LoadedModel("2", "new", 0.5, 0.5), rows)

    assert [call.args[0] for call in fake_score.call_args_list] == ["old", "new"]
    assert all(call.args[1] is rows for call in fake_score.call_args_list)


@pytest.mark.unit
@pytest.mark.parametrize(("min_gain", "max_increase"), [(-0.1, 0.01), (0.005, 1.0)])
def test_load_gate_config_limit_outside_range_raises(
    tmp_path: Path, min_gain: float, max_increase: float
) -> None:
    path = tmp_path / "model.yaml"
    path.write_text(
        f"promotion_gate: {{min_pr_auc_gain: {min_gain}, max_slice_drop: 0.03,"
        f" max_false_decline_increase: {max_increase}}}",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError, match="promotion_gate"):
        load_gate_config(path)
