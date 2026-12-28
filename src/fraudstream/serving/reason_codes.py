"""Explain a score with the three features that moved it most.

Runs in the scorer and in the API after a transaction was sent to review or declined. Each live
model has an explainer of its own, which the model watcher builds in its thread when it loads the
model, so no transaction waits for it. It upholds the rule that feature logic has one home: this
module only words values that feature_engineering.py has computed.

LightGBM computes the SHAP values itself. A manipulated model file could abuse that
(CVE-2026-92786), so explainers are only built for models from our own registry (ADR-0054).
"""

from collections.abc import Mapping
from pathlib import Path
from typing import NamedTuple

import lightgbm as lgb
import numpy as np
import pandas as pd
import shap  # type: ignore[import-untyped]
import yaml

from fraudstream.data.event_models import Reason
from fraudstream.exceptions import ConfigurationError
from fraudstream.features.feature_engineering import (
    FEATURE_NAMES,
    SECONDS_PER_HOUR,
    compute_card_average,
    has_prior_events,
    select_model_inputs,
)

REASON_TEXT_PATH = Path("config/reason_text.yaml")
REASON_COUNT = 3


class FeatureText(NamedTuple):
    """How to word one feature.

    Attributes:
        text: Format string for its value.
        if_none: Text if no earlier transaction is behind the value; None if it needs none.
    """

    text: str
    if_none: str | None = None


class ReasonTexts(NamedTuple):
    """The content of config/reason_text.yaml.

    Attributes:
        lowers_risk: Added to the text of a feature that made the score lower.
        features: One entry for each of FEATURE_NAMES.
    """

    lowers_risk: str
    features: dict[str, FeatureText]


def load_reason_texts(path: Path = REASON_TEXT_PATH) -> ReasonTexts:
    """Read the texts, and try each one, so that a mistake shows at the start of the process.

    Args:
        path: YAML file with ``lowers_risk`` and ``features``.

    Returns:
        The texts.

    Raises:
        ConfigurationError: If a feature has no text, an unknown one has, or a text is invalid.
    """
    values = yaml.safe_load(path.read_text(encoding="utf-8"))
    entries = values["features"]
    if set(entries) != set(FEATURE_NAMES):
        different = sorted(set(entries) ^ set(FEATURE_NAMES))
        raise ConfigurationError(f"{path} must have one text per feature; check {different}")
    sample: dict[str, float | str] = dict.fromkeys(FEATURE_NAMES, 1.0) | {"category": "home"}
    texts = {}
    for name, entry in entries.items():
        try:
            texts[name] = FeatureText(**entry)
            fill_text(texts[name].text, name, sample)
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as error:
            raise ConfigurationError(f"{path} has an invalid text for {name}: {error}") from error
    return ReasonTexts(values["lowers_risk"], texts)


def fill_text(text: str, name: str, features: Mapping[str, float | str]) -> str:
    """Put the value of a feature into its text.

    Args:
        text: Format string from the config.
        name: One of FEATURE_NAMES.
        features: Output of compute_features.

    Returns:
        The readable text.
    """
    value = features[name]
    if isinstance(value, str):
        return text.format(value=value)
    return text.format(
        value=value,
        averages=value / compute_card_average(features),
        hours=value / SECONDS_PER_HOUR,
    )


def describe_feature(
    name: str, features: Mapping[str, float | str], contribution: float, texts: ReasonTexts
) -> str:
    """Word what a feature says about a transaction.

    Args:
        name: One of FEATURE_NAMES.
        features: Output of compute_features.
        contribution: SHAP value of the feature.
        texts: Output of load_reason_texts.

    Returns:
        For example ``7-day spend 4.2x card average``.
    """
    entry = texts.features[name]
    if entry.if_none is not None and not has_prior_events(name, features):
        text = entry.if_none
    else:
        text = fill_text(entry.text, name, features)
    return text + texts.lowers_risk if contribution < 0 else text


class ReasonExplainer:
    """Finds the reasons behind the scores of one model."""

    def __init__(self, booster: lgb.Booster, texts: ReasonTexts) -> None:
        """Prepare the model. This takes a moment, so do it once per loaded model.

        Args:
            booster: Fitted model from our own registry.
            texts: Output of load_reason_texts.
        """
        self._explainer = shap.TreeExplainer(booster)
        self._texts = texts

    def explain(self, features: dict[str, float | str]) -> tuple[Reason, ...]:
        """Find the features that moved the score of a transaction most.

        Args:
            features: Output of compute_features for it.

        Returns:
            REASON_COUNT reasons, the largest absolute SHAP value first.
        """
        # Called, because the method shap_values warns about a change of its result each time.
        contributions = self._explainer(select_model_inputs(pd.DataFrame([features]))).values[0]
        largest = np.argsort(-np.abs(contributions), kind="stable")[:REASON_COUNT]
        return tuple(
            Reason(
                feature=FEATURE_NAMES[position],
                value=features[FEATURE_NAMES[position]],
                shap=float(contributions[position]),
                text=describe_feature(
                    FEATURE_NAMES[position], features, contributions[position], self._texts
                ),
            )
            for position in largest
        )
