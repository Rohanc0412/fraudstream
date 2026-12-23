"""Choose the model for a transaction and turn its score into a decision.

Runs in the scorer between the features and the decision row. It upholds two design rules: canary
routing depends only on the hash of trans_num, so a retry takes the same path; and the thresholds
come from the tags of the model version that gave the score.
"""

import hashlib

from redis import Redis

from fraudstream.data.event_models import Decision
from fraudstream.exceptions import ConfigurationError
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION
from fraudstream.registry.model_loader import LiveModels, LoadedModel

CANARY_PCT_KEY = "canary_pct"
BUCKET_COUNT = 100


def read_canary_pct(client: "Redis[str]") -> int:
    """Read the share of transactions that the challenger scores.

    Args:
        client: Client from clients.redis.create_redis_client.

    Returns:
        Whole number from 0 to 100; 0 if none is stored.

    Raises:
        ConfigurationError: If the stored value is anything else.
    """
    stored = client.get(CANARY_PCT_KEY)
    if stored is None:
        return 0
    try:
        canary_pct = int(stored)
    except ValueError:
        canary_pct = -1
    if not 0 <= canary_pct <= BUCKET_COUNT:
        raise ConfigurationError(f"Redis key {CANARY_PCT_KEY} must be a whole number from 0 to 100")
    return canary_pct


def pick_model(trans_num: str, models: LiveModels, canary_pct: int) -> tuple[str, LoadedModel]:
    """Route a transaction to the champion or the challenger.

    Args:
        trans_num: ID of the transaction.
        models: Models that are live now.
        canary_pct: Share of transactions for the challenger, 0 to 100.

    Returns:
        CHAMPION or CHALLENGER, and that model. Always the champion if there is no challenger.
    """
    bucket = int(hashlib.sha256(trans_num.encode()).hexdigest(), 16) % BUCKET_COUNT
    if models.challenger is not None and bucket < canary_pct:
        return CHALLENGER, models.challenger
    return CHAMPION, models.champion


def decide(score: float, model: LoadedModel) -> Decision:
    """Turn a score into a decision.

    Args:
        score: Fraud score from the model.
        model: Model that gave the score; its thresholds apply.

    Returns:
        ``decline`` or ``review`` from the threshold of that name upwards, otherwise ``approve``.
    """
    if score >= model.decline_threshold:
        return "decline"
    if score >= model.review_threshold:
        return "review"
    return "approve"
