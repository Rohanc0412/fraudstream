"""Choose the model for a transaction and turn its score into a decision.

Runs in the scorer between the card state and the decision row, and in the API for POST /score, so
both give the same answer for the same card state. The canary share and the shadow switch
come from Redis, so a rollout changes without a restart. It upholds two design rules: canary routing
depends only on the hash of trans_num, so a retry takes the same path; and the thresholds come from
the tags of the model version that gave the score.
"""

import hashlib
from pathlib import Path
from typing import NamedTuple

import pandas as pd
import yaml
from redis import Redis

from fraudstream.data.event_models import Decision, DecisionEvent, ModelRole, TransactionEvent
from fraudstream.exceptions import ConfigurationError, ModelRegistryError
from fraudstream.features.feature_engineering import CardState, compute_features
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION
from fraudstream.registry.model_loader import LiveModels, LoadedModel, score

ROLLOUT_CONFIG_PATH = Path("config/rollout.yaml")
CANARY_PCT_KEY = "rollout:canary_pct"
SHADOW_KEY = "rollout:shadow"
SHADOW_STATES = {"on": True, "off": False}
BUCKET_COUNT = 100


class RolloutControls(NamedTuple):
    """How much the challenger takes part in scoring.

    Attributes:
        canary_pct: Share of transactions that the challenger decides, 0 to 100.
        is_shadow_on: Whether the challenger also scores every transaction without deciding it.
    """

    canary_pct: int
    is_shadow_on: bool


def load_refresh_events(path: Path = ROLLOUT_CONFIG_PATH) -> int:
    """Read how many transactions may use the same rollout controls.

    Args:
        path: YAML file with ``controls_refresh_events``.

    Returns:
        Number of transactions between two reads of Redis.

    Raises:
        ConfigurationError: If the number is not a whole number of at least 1.
    """
    refresh_events = yaml.safe_load(path.read_text(encoding="utf-8"))["controls_refresh_events"]
    if not isinstance(refresh_events, int) or refresh_events < 1:
        raise ConfigurationError(f"{path} needs a whole controls_refresh_events of at least 1")
    return refresh_events


def read_rollout_controls(client: "Redis[str]") -> RolloutControls:
    """Read the rollout controls from Redis.

    Args:
        client: Client from clients.redis.create_redis_client.

    Returns:
        The stored controls; a missing key means 0 or off.

    Raises:
        ConfigurationError: If a stored value is invalid.
    """
    stored_pct, stored_shadow = client.mget(CANARY_PCT_KEY, SHADOW_KEY)
    try:
        canary_pct = 0 if stored_pct is None else int(stored_pct)
    except ValueError:
        canary_pct = -1
    if not 0 <= canary_pct <= BUCKET_COUNT:
        raise ConfigurationError(f"Redis key {CANARY_PCT_KEY} must be a whole number from 0 to 100")
    is_shadow_on = False if stored_shadow is None else SHADOW_STATES.get(stored_shadow)
    if is_shadow_on is None:
        raise ConfigurationError(f"Redis key {SHADOW_KEY} must be on or off")
    return RolloutControls(canary_pct, is_shadow_on)


def write_rollout_controls(client: "Redis[str]", controls: RolloutControls) -> None:
    """Store the rollout controls in Redis, both at once.

    Args:
        client: Client from clients.redis.create_redis_client.
        controls: Controls that the scorer reads within ``controls_refresh_events`` transactions.
    """
    shadow = next(text for text, is_on in SHADOW_STATES.items() if is_on is controls.is_shadow_on)
    client.mset({CANARY_PCT_KEY: controls.canary_pct, SHADOW_KEY: shadow})


class RolloutControlsCache:
    """Rollout controls that are read from Redis only once per batch of transactions."""

    def __init__(self, client: "Redis[str]", refresh_events: int) -> None:
        """Create a cache that reads Redis at its first use.

        Args:
            client: Client from clients.redis.create_redis_client.
            refresh_events: Number of transactions that use one read.
        """
        self._client = client
        self._refresh_events = refresh_events
        self._remaining_events = 0
        self._controls = RolloutControls(canary_pct=0, is_shadow_on=False)

    def get_for_next_event(self) -> RolloutControls:
        """Give the controls for one transaction. Call it once per transaction.

        Returns:
            Controls that are at most refresh_events transactions old.

        Raises:
            ConfigurationError: If a stored value is invalid.
        """
        if self._remaining_events == 0:
            self._controls = read_rollout_controls(self._client)
            self._remaining_events = self._refresh_events
        self._remaining_events -= 1
        return self._controls


def route(trans_num: str, canary_pct: int) -> ModelRole:
    """Choose the role that decides a transaction.

    Args:
        trans_num: ID of the transaction.
        canary_pct: Share of transactions for the challenger, 0 to 100.

    Returns:
        CHALLENGER or CHAMPION; always the same for the same arguments.
    """
    bucket = int(hashlib.sha256(trans_num.encode()).hexdigest(), 16) % BUCKET_COUNT
    return CHALLENGER if bucket < canary_pct else CHAMPION


def pick_model(
    trans_num: str, models: LiveModels, canary_pct: int
) -> tuple[ModelRole, LoadedModel]:
    """Find the model that decides a transaction.

    Args:
        trans_num: ID of the transaction.
        models: Models that are live now.
        canary_pct: Share of transactions for the challenger, 0 to 100.

    Returns:
        CHAMPION or CHALLENGER, and that model. Always the champion if there is no challenger.
    """
    if models.challenger is not None and route(trans_num, canary_pct) == CHALLENGER:
        return CHALLENGER, models.challenger
    return CHAMPION, models.champion


def decide(fraud_score: float, model: LoadedModel) -> Decision:
    """Turn a score into a decision.

    Args:
        fraud_score: Fraud score from the model.
        model: Model that gave the score; its thresholds apply.

    Returns:
        ``decline`` or ``review`` from the threshold of that name upwards, otherwise ``approve``.
    """
    if fraud_score >= model.decline_threshold:
        return "decline"
    if fraud_score >= model.review_threshold:
        return "review"
    return "approve"


def make_decision(
    event: TransactionEvent,
    features: dict[str, float | str],
    role: ModelRole,
    model: LoadedModel,
) -> DecisionEvent:
    """Score a transaction with one model and apply the thresholds of that model.

    Args:
        event: Transaction to score.
        features: Output of compute_features for it.
        role: Alias through which the model is live.
        model: Model to score with.

    Returns:
        The decision without reasons, not stored yet.
    """
    fraud_score = float(score(model.booster, pd.DataFrame([features]))[0])
    return DecisionEvent(
        trans_num=event.trans_num,
        ts=event.ts,
        features=features,
        score=fraud_score,
        decision=decide(fraud_score, model),
        model_version=model.version,
        model_role=role,
    )


def score_transaction(
    event: TransactionEvent, state: CardState, models: LiveModels, canary_pct: int
) -> DecisionEvent:
    """Compute the features of a transaction and let the right model decide it. Stores nothing.

    Args:
        event: Transaction to score.
        state: State of its card before this transaction; not modified.
        models: Models that are live now.
        canary_pct: Share of transactions for the challenger, 0 to 100.

    Returns:
        The decision, with the features behind it and, unless it is an approval, the reasons.

    Raises:
        ModelRegistryError: If the model has no explainer, so it was not loaded to be live.
    """
    features = compute_features(event.model_dump(), state)
    role, model = pick_model(event.trans_num, models, canary_pct)
    decision = make_decision(event, features, role, model)
    if decision.decision == "approve":
        return decision
    if model.explainer is None:
        raise ModelRegistryError(f"model version {model.version} was loaded without an explainer")
    return decision.model_copy(update={"reasons": model.explainer.explain(features)})
