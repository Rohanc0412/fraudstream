"""Tests for the reasons behind a score, with small real models."""

from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pandas as pd
import pytest
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.features.feature_engineering import FEATURE_NAMES, select_model_inputs
from fraudstream.serving.reason_codes import (
    REASON_TEXT_PATH,
    ReasonExplainer,
    describe_feature,
    load_reason_texts,
)

pytestmark = pytest.mark.unit

TEXTS = load_reason_texts()
# A card with earlier transactions of 50 dollars on average, 210 of them dollars in the last 7 days.
FEATURES: dict[str, float | str] = {
    **{"cnt_1h": 0, "sum_amt_1h": 0.0, "max_amt_1h": 0.0},
    **{"cnt_24h": 2, "sum_amt_24h": 100.0, "max_amt_24h": 60.0},
    **{"cnt_7d": 4, "sum_amt_7d": 210.0, "max_amt_7d": 90.0},
    **{"secs_since_last": 9000.0, "amt_to_card_avg": 25.0, "dist_km": 76.4},
    **{"hour": 3, "category": "misc_net", "amt": 1250.0},
}
NEW_CARD = FEATURES | {
    **{f"{name}_{window}": 0 for name in ("cnt", "sum_amt", "max_amt") for window in ("24h", "7d")},
    **{"secs_since_last": -1.0, "amt_to_card_avg": 1.0},
}


@pytest.fixture(scope="module")
def amount_model() -> lgb.Booster:
    """A model of random rows whose label depends almost only on the amount."""
    generator = np.random.default_rng(42)
    rows = pd.DataFrame(
        {name: generator.uniform(0, 100, 2_000) for name in FEATURE_NAMES if name != "category"}
    ).assign(category=generator.choice(["home", "travel", "misc_net"], 2_000))
    score = rows["amt"] + 0.1 * rows["dist_km"] + 0.05 * rows["cnt_1h"]
    inputs = select_model_inputs(rows)
    params = {"objective": "binary", "verbose": -1, "seed": 42, "num_threads": 1}
    return lgb.train(params, lgb.Dataset(inputs, score > score.median()), num_boost_round=20)


@pytest.mark.parametrize(("amount", "is_raising"), [(99.0, True), (1.0, False)])
def test_explain_dominant_feature_is_first_with_its_sign(
    amount_model: lgb.Booster, amount: float, is_raising: bool
) -> None:
    features = FEATURES | {"amt": amount}

    reasons = ReasonExplainer(amount_model, TEXTS).explain(features)

    assert len(reasons) == 3
    assert (reasons[0].feature, reasons[0].value) == ("amt", amount)
    assert (reasons[0].shap > 0) is is_raising
    assert reasons[0].text.startswith(f"Amount ${amount:.2f}")
    assert reasons[0].text.endswith("(lowers the risk)") is not is_raising


def test_explain_gives_largest_shap_values_of_the_model_in_order(amount_model: lgb.Booster) -> None:
    reasons = ReasonExplainer(amount_model, TEXTS).explain(FEATURES)

    inputs = select_model_inputs(pd.DataFrame([FEATURES]))
    # The last column is the average score of the model, not a feature.
    values = amount_model.predict(inputs, pred_contrib=True)[0, :-1]
    expected = sorted(np.abs(values), reverse=True)[:3]
    np.testing.assert_allclose([abs(reason.shap) for reason in reasons], expected)
    for reason in reasons:
        assert reason.shap == pytest.approx(values[FEATURE_NAMES.index(reason.feature)])


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("sum_amt_7d", "7-day spend 4.2x card average"),
        ("cnt_24h", "Transactions in the last 24 hours: 2"),
        ("max_amt_7d", "Largest amount in the last 7 days $90.00"),
        ("cnt_1h", "No other transaction in the last hour"),
        ("secs_since_last", "2.5 hours since the last transaction"),
        ("amt_to_card_avg", "Amount 25.0x card average"),
        ("dist_km", "Merchant 76 km from home"),
        ("hour", "Time of day 03:00 to 03:59 UTC"),
        ("category", "Merchant category misc_net"),
        ("amt", "Amount $1,250.00"),
    ],
)
def test_describe_feature_words_the_value(name: str, text: str) -> None:
    assert describe_feature(name, FEATURES, 0.5, TEXTS) == text


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("sum_amt_7d", "No other spend in the last 7 days"),
        ("secs_since_last", "First transaction of the card"),
        ("amt_to_card_avg", "No earlier amount to compare with"),
        ("amt", "Amount $1,250.00"),
    ],
)
def test_describe_feature_new_card_does_not_compare_with_history(name: str, text: str) -> None:
    assert describe_feature(name, NEW_CARD, 0.5, TEXTS) == text


def test_describe_feature_negative_contribution_says_so() -> None:
    assert describe_feature("amt", FEATURES, -0.5, TEXTS) == "Amount $1,250.00 (lowers the risk)"


def test_every_feature_from_history_has_a_text_for_a_new_card() -> None:
    without = {name for name, entry in TEXTS.features.items() if entry.if_none is None}

    assert without == {"dist_km", "hour", "category", "amt"}


@pytest.mark.parametrize(
    ("name", "entry"),
    [
        pytest.param("amt", None, id="missing feature"),
        pytest.param("age", {"text": "Age"}, id="unknown feature"),
        pytest.param("amt", {"text": "Amount {dollars}"}, id="unknown placeholder"),
        pytest.param("amt", {"text": "Amount {value:q}"}, id="invalid format"),
        pytest.param("amt", {"txt": "Amount"}, id="unknown key"),
    ],
)
def test_load_reason_texts_invalid_file_raises(tmp_path: Path, name: str, entry: Any) -> None:
    values = yaml.safe_load(REASON_TEXT_PATH.read_text(encoding="utf-8"))
    values["features"][name] = entry
    if entry is None:
        del values["features"][name]
    path = tmp_path / "reason_text.yaml"
    path.write_text(yaml.safe_dump(values), encoding="utf-8")

    with pytest.raises(ConfigurationError, match=name):
        load_reason_texts(path)
