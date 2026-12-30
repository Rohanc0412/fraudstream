"""Score one transaction over HTTP, without storing anything.

It calls the same function as the scoring consumer, with the card state that the consumer keeps in
Redis. It only reads: the consumer stays the one writer of decisions and card states (design rule
1), so a request changes no later score. It uses no Kafka.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from threading import Event
from typing import Annotated

from fastapi import APIRouter, Body, Depends, FastAPI, Request, status
from redis import Redis

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.redis import create_redis_client
from fraudstream.data.event_models import DecisionEvent, TransactionEvent
from fraudstream.features.state_store import RedisStore
from fraudstream.registry.model_loader import LiveModelWatcher
from fraudstream.serving.model_router import read_rollout_controls, score_transaction
from fraudstream.settings import Settings
from fraudstream.training.train_baseline import load_model_config

router = APIRouter()
EXAMPLE_TRANSACTION = {
    "trans_num": "example-1",
    "card_id": "0123456789abcdef" * 4,
    "ts": "2020-07-01T12:00:00Z",
    "amt": 57.96,
    "category": "misc_pos",
    "merchant": "Example",
    "merch_lat": 40.1,
    "merch_long": -74.2,
    "lat": 40.0,
    "long": -74.0,
    "city": "Example",
    "state": "NJ",
    "zip": 8701,
    "city_pop": 1000,
    "gender": "F",
    "dob": "1980-01-01",
    "job": "Engineer",
    "unix_time": 1593604800,
}


class TransactionScorer:
    """Scores transactions for requests that run at the same time."""

    def __init__(self, redis_client: "Redis[str]", watcher: LiveModelWatcher) -> None:
        """Connect the scorer to its inputs.

        Args:
            redis_client: Client for card states and rollout controls.
            watcher: Source of the live models.
        """
        self._redis_client = redis_client
        self._store = RedisStore(redis_client)
        self._watcher = watcher

    def score(self, event: TransactionEvent) -> DecisionEvent:
        """Decide a transaction as the scoring consumer would at this moment.

        Args:
            event: Transaction to score.

        Returns:
            The decision, which is not stored.
        """
        # Read for each request, because the consumer's cache is not made for several threads.
        controls = read_rollout_controls(self._redis_client)
        state = self._store.get(event.card_id)
        return score_transaction(event, state, self._watcher.models, controls.canary_pct)


@asynccontextmanager
async def open_scorer(app: FastAPI) -> AsyncIterator[None]:
    """Load the live models before the first request, and follow their aliases until shutdown.

    Args:
        app: Application whose state gets the scorer.

    Yields:
        Nothing; the application serves requests meanwhile.

    Raises:
        ModelRegistryError: If there is no champion. The process then ends, like the consumer.
    """
    settings, model_config = Settings(), load_model_config()
    watcher = LiveModelWatcher(select_server(settings), model_config.registered_model_name)
    stop = Event()
    watcher.start(model_config.alias_poll_seconds, stop)
    try:
        with create_redis_client(settings) as redis_client:
            app.state.scorer = TransactionScorer(redis_client, watcher)
            yield
    finally:
        stop.set()


def get_scorer(request: Request) -> TransactionScorer:
    """Find the scorer that open_scorer has made.

    Args:
        request: Current request.

    Returns:
        The scorer of the application.
    """
    scorer: TransactionScorer = request.app.state.scorer
    return scorer


# Not async: scoring blocks, so FastAPI runs it in a thread and goes on accepting requests.
@router.post(
    "/score",
    response_description="The decision",
    responses={
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Redis does not answer, or a rollout key in it is invalid"
        }
    },
)
def answer_score(
    event: Annotated[TransactionEvent, Body(examples=[EXAMPLE_TRANSACTION])],
    scorer: Annotated[TransactionScorer, Depends(get_scorer)],
) -> DecisionEvent:
    """Decide one transaction as the scoring consumer would now, without storing anything.

    It runs the same code with the card state in Redis, the live models and the canary share. No
    decision, card state or shadow score is stored and nothing goes to Kafka, so a request can be
    repeated. A card that Redis does not know is scored as one without earlier transactions.

    Args:
        event: Transaction in the form of a message on the ``transactions`` topic.
        scorer: Scorer of the application.

    Returns:
        The decision, in the form of a message on the ``decisions`` topic.
    """
    return scorer.score(event)
