"""Score every transaction on the stream: the only consumer that computes features online.

It reads ``transactions``, writes each decision to Postgres and to ``decisions``, and keeps the
state of each card in Redis. It upholds design rule 1. The steps of one event always run in the same
order: validate, skip if processed, read state, compute features, pick model, score, write decision,
write shadow score if shadow mode is on, update state, advance the clock, commit the offset. Every
step before the commit can be repeated without harm, so any error may stop the process: after a
restart, it reads the same event again.

Usage: uv run python -m fraudstream.streaming.scoring_consumer [--topic-prefix TEXT]
[--model-name NAME]
"""

import argparse
import signal
from collections.abc import Sequence
from threading import Event, Thread

import pandas as pd
import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import ValidationError
from redis import Redis

from fraudstream.clients.kafka import create_kafka_consumer, create_kafka_producer
from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.data.event_models import DecisionEvent, ModelRole, TransactionEvent
from fraudstream.exceptions import EventDeliveryError, MessageTooLargeError
from fraudstream.features.feature_engineering import compute_features, update_state
from fraudstream.features.state_store import RedisStore
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import (
    DEAD_LETTERS,
    DECISIONS_MADE,
    DUPLICATES_SKIPPED,
    FRAUD_SCORE,
    SCORING_ERRORS,
    SHADOW_SCORING,
    observe_decision_latency,
    serve_scorer_metrics,
)
from fraudstream.registry.model_aliases import CHALLENGER
from fraudstream.registry.model_loader import LiveModelWatcher, LoadedModel, score
from fraudstream.serving.model_router import (
    RolloutControlsCache,
    decide,
    load_refresh_events,
    pick_model,
)
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock, sim_clock
from fraudstream.streaming.topics import (
    DECISIONS,
    ERROR_HEADER,
    SENT_AT_HEADER,
    TOPICS,
    TRANSACTIONS,
    TRANSACTIONS_DLQ,
    check_topic,
)
from fraudstream.training.train_baseline import load_model_config

GROUP_ID = "fraudstream-scorer"
# Longest wait for a message, so that a stop request is noticed soon.
POLL_SECONDS = 1.0
# A message can have thousands of invalid fields, but Kafka limits the size of its headers.
MAX_REASON_LENGTH = 500
# How much of a message is kept if it does not fit into the DLQ.
SHORTENED_BYTES = 10_000

INSERT_DECISION = """
    INSERT INTO decisions (trans_num, ts, features, score, decision, model_version, model_role)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (trans_num) DO NOTHING
"""
SELECT_DECISION = """
    SELECT trans_num, ts, features, score, decision, model_version, model_role
    FROM decisions
    WHERE trans_num = %s
"""
INSERT_SHADOW_SCORE = """
    INSERT INTO shadow_scores (trans_num, ts, score, decision, model_version)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (trans_num) DO NOTHING
"""


def write_decision(connection: psycopg.Connection, decision: DecisionEvent) -> DecisionEvent:
    """Store a decision durably, unless the transaction already has one.

    Args:
        connection: Open connection to the database with the decisions table.
        decision: Decision to store.

    Returns:
        The decision that is in the table. After a crash it can be an earlier one, made by a model
        that has since been replaced.
    """
    values = (
        decision.trans_num,
        decision.ts,
        Jsonb(decision.features),
        decision.score,
        decision.decision,
        decision.model_version,
        decision.model_role,
    )
    with connection.transaction(), connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(INSERT_DECISION, values)
        if cursor.rowcount == 1:
            return decision
        row = cursor.execute(SELECT_DECISION, (decision.trans_num,)).fetchone()
    return DecisionEvent.model_validate(row)


def write_shadow_score(connection: psycopg.Connection, shadow: DecisionEvent) -> None:
    """Store what the challenger would have decided, unless the transaction already has a row.

    Args:
        connection: Open connection to the database with the shadow_scores table.
        shadow: Decision of the challenger. Its features are left out, as the decisions table has
            the same ones.
    """
    values = (
        shadow.trans_num,
        shadow.ts,
        shadow.score,
        shadow.decision,
        shadow.model_version,
    )
    with connection.transaction():
        connection.execute(INSERT_SHADOW_SCORE, values)


def publish(
    producer: Producer,
    topic: str,
    key: str | bytes | None,
    value: str | bytes | None,
    headers: list[tuple[str, str | bytes | None]] | None = None,
) -> None:
    """Send one message and wait until the broker has it.

    Args:
        producer: Producer without other messages in its buffer.
        topic: Topic to send to.
        key: Key that decides the partition.
        value: Body of the message.
        headers: Headers of the message.

    Raises:
        MessageTooLargeError: If the message is larger than the client or the broker allows.
        EventDeliveryError: If the broker did not accept the message for another reason.
    """
    errors: list[KafkaError] = []

    def collect_error(error: KafkaError | None, _message: Message) -> None:
        if error is not None:
            errors.append(error)

    try:
        producer.produce(
            topic, key=key, value=value, headers=headers or [], on_delivery=collect_error
        )
    except KafkaException as error:
        # The client checks its own size limit at once; the broker reports its limit on delivery.
        errors.append(error.args[0])
    producer.flush()
    if errors:
        is_too_large = errors[0].code() == KafkaError.MSG_SIZE_TOO_LARGE
        error_class = MessageTooLargeError if is_too_large else EventDeliveryError
        raise error_class(f"{topic} did not accept a message: {errors[0].str()}")


def describe_problems(error: ValidationError) -> str:
    """Summarize why an event is invalid, without the values it holds.

    Args:
        error: Error from TransactionEvent.

    Returns:
        Each invalid field with its problem, cut off at MAX_REASON_LENGTH characters.
    """
    problems = (
        ": ".join([*map(str, problem["loc"]), problem["msg"]])
        for problem in error.errors(include_url=False, include_context=False, include_input=False)
    )
    return "; ".join(problems)[:MAX_REASON_LENGTH]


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
        The decision, not stored yet.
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


class ScoringConsumer:
    """Processes the messages of one Kafka consumer, one at a time."""

    def __init__(
        self,
        consumer: Consumer,
        producer: Producer,
        connection: psycopg.Connection,
        redis_client: "Redis[str]",
        watcher: LiveModelWatcher,
        controls: RolloutControlsCache,
        clock: SimClock = sim_clock,
        topic_prefix: str = "",
    ) -> None:
        """Connect the consumer to its inputs and outputs.

        Args:
            consumer: Kafka consumer without auto-commit, subscribed by the caller.
            producer: Idempotent producer that nothing else uses.
            connection: Connection to the database with the decisions and shadow_scores tables.
            redis_client: Client for card states and processed transactions.
            watcher: Source of the live models.
            controls: Source of canary_pct and the shadow switch.
            clock: Event-time clock to advance.
            topic_prefix: Text before the name of every topic written to.
        """
        self._consumer = consumer
        self._producer = producer
        self._connection = connection
        self._store = RedisStore(redis_client)
        self._watcher = watcher
        self._controls = controls
        self._clock = clock
        self._topic_prefix = topic_prefix
        self._logger = get_logger("scoring_consumer")

    def run(self, stop: Event) -> None:
        """Process messages until told to stop.

        Args:
            stop: Set it to end the loop after the current message.

        Raises:
            KafkaException: If Kafka reports an error instead of a message.
        """
        while not stop.is_set():
            message = self._consumer.poll(POLL_SECONDS)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                raise KafkaException(error)
            self.process_message(message)

    def process_message(self, message: Message) -> None:
        """Score one message, skip it if it was processed before, or put it into the DLQ.

        The offset is committed last. If anything raises, it is not committed, and the message must
        be processed again before any later one of its partition.

        Args:
            message: Message from the transactions topic.
        """
        try:
            event = TransactionEvent.model_validate_json(message.value() or b"")
        except ValidationError as error:
            self._send_to_dlq(message, error)
        else:
            if self._store.is_processed(event.trans_num):
                DUPLICATES_SKIPPED.inc()
            else:
                self._score_event(event, dict(message.headers() or []).get(SENT_AT_HEADER))
        self._consumer.commit(message=message, asynchronous=False)

    def _score_event(self, event: TransactionEvent, sent_at: str | bytes | None) -> None:
        txn = event.model_dump()
        state = self._store.get(event.card_id)
        features = compute_features(txn, state)
        # Each read once, because both can change while the event is processed.
        models, controls = self._watcher.models, self._controls.get_for_next_event()
        role, model = pick_model(event.trans_num, models, controls.canary_pct)
        made = make_decision(event, features, role, model)
        decision = write_decision(self._connection, made)
        publish(
            self._producer,
            self._topic_prefix + DECISIONS.name,
            key=event.card_id,
            value=decision.model_dump_json(),
        )
        DECISIONS_MADE.labels(decision.decision, decision.model_role, decision.model_version).inc()
        FRAUD_SCORE.labels(decision.model_role).observe(decision.score)
        observe_decision_latency(sent_at)
        if controls.is_shadow_on and models.challenger is not None:
            self._score_in_shadow(event, features, models.challenger, made)
        # After the decision: a crash before this line leaves the state as it was for the retry.
        self._store.put_processed(event.card_id, update_state(txn, state), event.trans_num)
        self._clock.advance(event.ts)

    def _score_in_shadow(
        self,
        event: TransactionEvent,
        features: dict[str, float | str],
        challenger: LoadedModel,
        made: DecisionEvent,
    ) -> None:
        if made.model_role == CHALLENGER:
            shadow = made
        else:
            try:
                shadow = make_decision(event, features, CHALLENGER, challenger)
            except Exception:  # A broken challenger must not stop the champion from scoring.
                SCORING_ERRORS.labels(SHADOW_SCORING).inc()
                self._logger.exception(
                    "cannot score in shadow",
                    extra={"trans_num": event.trans_num, "model_version": challenger.version},
                )
                return
        write_shadow_score(self._connection, shadow)

    def _send_to_dlq(self, message: Message, error: ValidationError) -> None:
        topic = self._topic_prefix + TRANSACTIONS_DLQ.name
        reason = (ERROR_HEADER, describe_problems(error))
        value = message.value() or b""
        try:
            publish(
                self._producer,
                topic,
                key=message.key(),
                value=message.value(),
                headers=[*(message.headers() or []), reason],
            )
        except MessageTooLargeError:
            # The key and headers can be the large part, so they are left out. The source headers
            # say where the whole message is.
            source = {
                "source_topic": message.topic(),
                "source_partition": message.partition(),
                "source_offset": message.offset(),
                "source_bytes": len(value),
            }
            publish(
                self._producer,
                topic,
                key=None,
                value=value[:SHORTENED_BYTES],
                headers=[reason, *((name, str(content)) for name, content in source.items())],
            )
        DEAD_LETTERS.inc()
        # The reason can name fields made up by the sender, so only the kinds of problem are logged.
        self._logger.warning(
            "rejected message",
            extra={
                "partition": message.partition(),
                "offset": message.offset(),
                "problems": sorted({problem["type"] for problem in error.errors()}),
            },
        )


def main(arguments: Sequence[str] | None = None) -> None:
    """Connect to every service and score until the process is told to stop.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    model_config = load_model_config()
    refresh_events = load_refresh_events()
    parser = argparse.ArgumentParser(description="Score the transactions on the Kafka stream.")
    parser.add_argument(
        "--topic-prefix",
        default="",
        help="text before the topic names and the consumer group, to keep a test apart",
    )
    parser.add_argument(
        "--model-name",
        default=model_config.registered_model_name,
        help="registered model to score with; default in config/model.yaml",
    )
    options = parser.parse_args(arguments)
    prefix = options.topic_prefix

    stop = Event()
    # Docker stops a container with SIGTERM, which Python would otherwise ignore as process 1.
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, lambda *_: stop.set())

    settings = Settings()
    producer = create_kafka_producer(settings)
    for topic in TOPICS:
        check_topic(producer, topic._replace(name=prefix + topic.name))
    watcher = LiveModelWatcher(select_server(settings), options.model_name)
    # A daemon, so that a slow call to MLflow does not delay the exit.
    Thread(target=watcher.run, args=(model_config.alias_poll_seconds, stop), daemon=True).start()

    consumer = create_kafka_consumer(settings, prefix + GROUP_ID)
    try:
        with (
            create_postgres_connection(settings) as connection,
            create_redis_client(settings) as redis_client,
        ):
            consumer.subscribe([prefix + TRANSACTIONS.name])
            serve_scorer_metrics()
            get_logger("scoring_consumer").info(
                "started", extra={"model_version": watcher.models.champion.version}
            )
            controls = RolloutControlsCache(redis_client, refresh_events)
            ScoringConsumer(
                consumer, producer, connection, redis_client, watcher, controls, topic_prefix=prefix
            ).run(stop)
    finally:
        # Leaves the group at once, so a restart need not wait until the session times out.
        consumer.close()


if __name__ == "__main__":
    main()
