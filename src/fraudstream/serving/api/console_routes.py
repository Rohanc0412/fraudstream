"""Serve the analyst console: live decisions, the review queue, verdicts and the model status.

It reads what the scorer and the rollout have written, and writes only labels with the source
``analyst``. A transaction can also have a chargeback label, which this module never touches; the
live metrics and the training data use only that one. Every route needs the session cookie from
auth.py.
"""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Annotated, Literal, NamedTuple
from uuid import uuid4

import psycopg
from confluent_kafka import KafkaException
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.sse import EventSourceResponse, ServerSentEvent
from psycopg.rows import dict_row
from redis import Redis

from fraudstream.clients.kafka import create_kafka_consumer
from fraudstream.clients.mlflow import create_mlflow_client
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.data.event_models import TRANS_NUM_PATTERN, DecisionEvent
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import fetch_firing_alerts
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.serving.api.auth import read_epoch_seconds, require_analyst, session_cookie
from fraudstream.serving.api.schemas import AnalystLabel, ModelStatus, OpenAlert, QueuePage
from fraudstream.serving.model_router import read_rollout_controls
from fraudstream.settings import ConsoleSettings, Settings
from fraudstream.streaming.topics import DECISIONS
from fraudstream.training.train_baseline import load_model_config

STREAM_GROUP_PREFIX = "fraudstream-console-"
STREAM_BATCH = 100
# Pause of a stream that has no new message.
STREAM_IDLE_SECONDS = 0.2
DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 200

SELECT_OPEN = """
    SELECT trans_num, ts, features, score, decision, model_version, model_role, reasons
    FROM decisions
    WHERE decision IN ('review', 'decline')
        AND NOT EXISTS (
            SELECT FROM labels
            WHERE labels.trans_num = decisions.trans_num AND labels.source = 'analyst'
        )
        AND (
            %(before)s::text IS NULL
            OR (ts, trans_num) < (SELECT ts, trans_num FROM decisions WHERE trans_num = %(before)s)
        )
    ORDER BY ts DESC, trans_num DESC
    LIMIT %(limit)s
"""
SELECT_HAS_DECISION = "SELECT 1 FROM decisions WHERE trans_num = %s"
# A verdict is known at once, so it is available from the latest event time that the scorer reached.
UPSERT_ANALYST_LABEL = """
    INSERT INTO labels (trans_num, is_fraud, ts, available_at, source)
    SELECT trans_num, %(is_fraud)s, ts, (SELECT max(ts) FROM decisions), 'analyst'
    FROM decisions
    WHERE trans_num = %(trans_num)s
    ON CONFLICT (trans_num, source) DO UPDATE
    SET is_fraud = EXCLUDED.is_fraud, available_at = EXCLUDED.available_at
    WHERE labels.is_fraud IS DISTINCT FROM EXCLUDED.is_fraud
"""

router = APIRouter(
    dependencies=[Depends(session_cookie), Depends(require_analyst)],
    responses={
        status.HTTP_401_UNAUTHORIZED: {"description": "No valid session"},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "A service does not answer"},
    },
)


class ConsoleBackend(NamedTuple):
    """What the console reads from.

    Attributes:
        settings: Connections of the clients that each request opens for itself.
        redis_client: Client for the rollout controls.
        aliases: Aliases of the live model.
        decisions_topic: Name of the topic to stream.
    """

    settings: Settings
    redis_client: "Redis[str]"
    aliases: ModelAliases
    decisions_topic: str = DECISIONS.name


@asynccontextmanager
async def open_console(app: FastAPI) -> AsyncIterator[None]:
    """Read the login settings and prepare the clients until shutdown.

    Args:
        app: Application whose state gets both.

    Yields:
        Nothing; the application serves requests meanwhile.

    Raises:
        pydantic.ValidationError: If a login setting is missing or invalid. The process then ends,
            so the console never runs without a login.
    """
    app.state.console_settings = ConsoleSettings()
    settings = Settings()
    aliases = ModelAliases(
        create_mlflow_client(settings), load_model_config().registered_model_name
    )
    with create_redis_client(settings) as redis_client:
        app.state.console = ConsoleBackend(settings, redis_client, aliases)
        yield


def get_backend(request: Request) -> ConsoleBackend:
    """Find the clients that open_console has made.

    Args:
        request: Current request.

    Returns:
        The backend of the application.
    """
    backend: ConsoleBackend = request.app.state.console
    return backend


Backend = Annotated[ConsoleBackend, Depends(get_backend)]


def get_connection(backend: Backend) -> Iterator[psycopg.Connection]:
    """Open a Postgres connection for one request.

    Args:
        backend: Backend of the application.

    Yields:
        The connection, closed after the response.
    """
    with create_postgres_connection(backend.settings) as connection:
        yield connection


Connection = Annotated[psycopg.Connection, Depends(get_connection)]


@router.get(
    "/stream/decisions",
    response_class=EventSourceResponse,
    response_description="Events with a DecisionEvent as JSON in `data`",
)
async def stream_decisions(
    backend: Backend, session_ends_at: Annotated[int, Depends(require_analyst)]
) -> AsyncIterator[ServerSentEvent]:
    """Send every new decision as a server-sent event until the client leaves.

    The stream starts with the first decision after the connection. A comment is sent every 15
    seconds without a decision. The stream ends with the session; a browser then connects again and
    gets a 401. Each connection has a consumer group of its own, so every client gets all decisions.
    The group commits nothing, so nothing of it stays in Kafka.

    Args:
        backend: Backend of the application.
        session_ends_at: The stream ends then; a browser reconnects and is told to log in.

    Yields:
        The messages of the topic as they are, each a DecisionEvent in JSON.

    Raises:
        KafkaException: If Kafka reports an error. The connection then ends.
    """
    consumer = create_kafka_consumer(
        backend.settings, f"{STREAM_GROUP_PREFIX}{uuid4().hex}", start_at="latest"
    )
    try:
        consumer.subscribe([backend.decisions_topic])
        while read_epoch_seconds() < session_ends_at:
            # Takes only what has arrived already, so other requests are not held up.
            messages = consumer.consume(STREAM_BATCH, timeout=0)
            for message in messages:
                error = message.error()
                if error is not None:
                    raise KafkaException(error)
                yield ServerSentEvent(raw_data=(message.value() or b"").decode())
            if not messages:
                await asyncio.sleep(STREAM_IDLE_SECONDS)
    finally:
        # Leaving the group can take seconds. It is not awaited, because this task may be cancelled.
        asyncio.get_running_loop().run_in_executor(None, consumer.close)


@router.get("/queue", response_description="One page of the queue")
def read_queue(
    connection: Connection,
    status: Literal["open"] = "open",  # noqa: ARG001 - only open decisions are listed so far
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    before: Annotated[str | None, Query(pattern=TRANS_NUM_PATTERN)] = None,
) -> QueuePage:
    """List the reviews and declines that no analyst has judged yet, newest first.

    Args:
        connection: Connection to the database with the decisions and labels tables.
        status: Which decisions to list; only ``open`` exists.
        limit: Largest number of decisions on the page.
        before: ``next_before`` of the previous page. Unlike a page number, it neither repeats nor
            skips a decision when new ones arrive or some are judged meanwhile. An unknown value
            gives an empty page.

    Returns:
        The page.
    """
    with connection.cursor(row_factory=dict_row) as cursor:
        # One more than asked for tells whether there is a next page.
        rows = cursor.execute(SELECT_OPEN, {"before": before, "limit": limit + 1}).fetchall()
    items = [DecisionEvent.model_validate(row) for row in rows[:limit]]
    return QueuePage(items=items, next_before=items[-1].trans_num if len(rows) > limit else None)


@router.post(
    "/labels",
    response_description="The verdict that is now stored",
    responses={status.HTTP_404_NOT_FOUND: {"description": "The transaction has no decision"}},
)
def store_label(verdict: AnalystLabel, connection: Connection) -> AnalystLabel:
    """Store an analyst's verdict. Sending it again changes nothing; another verdict replaces it.

    Any transaction with a decision can be judged, also an approved one. The chargeback label of the
    transaction stays as it is.

    Args:
        verdict: Transaction and label.
        connection: Connection to the database with the decisions and labels tables.

    Returns:
        The stored verdict.

    Raises:
        HTTPException: With status 404 if the transaction has no decision.
    """
    with connection.transaction():
        if connection.execute(SELECT_HAS_DECISION, (verdict.trans_num,)).fetchone() is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "no decision for this transaction")
        connection.execute(
            UPSERT_ANALYST_LABEL,
            {"trans_num": verdict.trans_num, "is_fraud": verdict.label == "fraud"},
        )
    get_logger("console_api").info(
        "stored analyst label", extra={"trans_num": verdict.trans_num, "label": verdict.label}
    )
    return verdict


@router.get("/model/status", response_description="The status")
def read_model_status(backend: Backend) -> ModelStatus:
    """Tell which models are live, how the traffic is divided and what is wrong.

    Args:
        backend: Backend of the application.

    Returns:
        The status.
    """
    controls = read_rollout_controls(backend.redis_client)
    return ModelStatus(
        champion_version=backend.aliases.get(CHAMPION),
        challenger_version=backend.aliases.get(CHALLENGER),
        canary_pct=controls.canary_pct,
        shadow=controls.is_shadow_on,
        open_alerts=read_open_alerts(backend.settings.prometheus_url),
    )


def read_open_alerts(prometheus_url: str) -> list[OpenAlert] | None:
    """List the alerts that fire now. The rest of the status is useful without them.

    Args:
        prometheus_url: Base URL of Prometheus.

    Returns:
        The alerts; None if Prometheus does not answer.
    """
    try:
        alerts = fetch_firing_alerts(prometheus_url)
    except OSError as error:
        get_logger("console_api").warning("cannot read alerts", extra={"reason": str(error)})
        return None
    return [
        OpenAlert(
            name=alert["labels"]["alertname"],
            severity=alert["labels"].get("severity"),
            summary=alert["annotations"].get("summary"),
            active_since=alert["activeAt"],
        )
        for alert in alerts
    ]
