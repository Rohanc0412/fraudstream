"""Tests for the scoring consumer, with Kafka and Postgres in memory and a fake Redis."""

import json
from collections import Counter
from collections.abc import Callable
from threading import Event
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import pytest
from confluent_kafka import KafkaError, KafkaException
from fakeredis import FakeRedis
from prometheus_client import REGISTRY

from fraudstream.data.event_models import DecisionEvent
from fraudstream.exceptions import EventDeliveryError
from fraudstream.features.state_store import InMemoryStore, RedisStore, process
from fraudstream.monitoring.metrics import SHADOW_SCORING
from fraudstream.registry.model_loader import LiveModels, LoadedModel
from fraudstream.serving.model_router import RolloutControlsCache
from fraudstream.sim_clock import SimClock
from fraudstream.streaming import scoring_consumer
from fraudstream.streaming.scoring_consumer import (
    INSERT_DECISION,
    ScoringConsumer,
    make_decision_row,
)
from fraudstream.streaming.transaction_replayer import build_events
from tests.fixtures.fake_explainer import FirstFeaturesExplainer

pytestmark = pytest.mark.unit

EVENT_COUNT = 60


def read_metric(name: str, **labels: str) -> float:
    """Read a metric of this process; one without a value yet counts as 0."""
    return REGISTRY.get_sample_value(name, labels) or 0.0


def test_make_decision_row_has_one_value_per_column_of_insert() -> None:
    fields = {"score": 0.5, "decision": "approve", "model_version": "1", "model_role": "champion"}
    decision = DecisionEvent(trans_num="t1", ts="2019-01-01T00:00:00Z", features={}, **fields)

    row = make_decision_row(decision)

    assert len(row) == INSERT_DECISION.count("%s") == len(DecisionEvent.model_fields)


class CrashError(Exception):
    """Stands for the death of the process."""


class FakeMessage:
    """A Kafka message with the methods that the consumer uses."""

    def __init__(self, value: bytes | None, key: bytes | None = b"card", offset: int = 0) -> None:
        """Create a message with the header of the replayer."""
        self._value, self._key, self._offset = value, key, offset

    def error(self) -> None:
        """No error."""

    def value(self) -> bytes | None:
        """Body."""
        return self._value

    def key(self) -> bytes | None:
        """Key."""
        return self._key

    def headers(self) -> list[tuple[str, bytes]]:
        """Headers."""
        return [("sent_at", b"1")]

    def topic(self) -> str:
        """Topic."""
        return "input"

    def partition(self) -> int:
        """Partition."""
        return 0

    def offset(self) -> int:
        """Offset."""
        return self._offset


class AmountModel:
    """Booster whose score is the amount divided by 1,000."""

    def predict(self, rows: pd.DataFrame) -> np.ndarray:
        """Score rows of model inputs."""
        return np.minimum(rows["amt"].to_numpy() / 1_000, 1.0)


class BrokenModel:
    """Booster that cannot score."""

    def predict(self, _rows: pd.DataFrame) -> np.ndarray:
        """Fail like a model that was trained on other features."""
        raise ValueError("wrong number of features")


CHALLENGER = LoadedModel("2", AmountModel(), 0.1, 0.01, FirstFeaturesExplainer())


class World:
    """Everything that outlives the process: topics, committed offset, table and Redis."""

    def __init__(self, messages: list[FakeMessage]) -> None:
        """Start with a full input topic and nothing processed."""
        self.messages = messages
        self.committed = 0
        self.table: dict[str, DecisionEvent] = {}
        self.shadow_table: dict[str, DecisionEvent] = {}
        self.sent: list[dict[str, Any]] = []
        self.redis = FakeRedis(decode_responses=True)
        self.models = LiveModels(
            LoadedModel("1", AmountModel(), 0.5, 0.05, FirstFeaturesExplainer()), None
        )
        self.steps: list[str] = []
        self.crash_at: tuple[str, str, int] | None = None
        self.delivery_error: KafkaError | None = None
        self.clock = SimClock()
        self.stop = Event()

    def step(self, name: str, effect: Callable[[], None]) -> None:
        """Do a step, or crash right before or after it at the chosen occurrence."""
        self.steps.append(name)
        occurrence = self.steps.count(name)
        if self.crash_at == ("before", name, occurrence):
            raise CrashError
        effect()
        if self.crash_at == ("after", name, occurrence):
            raise CrashError

    def write_decision(self, _connection: object, decision: DecisionEvent) -> DecisionEvent:
        """Insert unless present, like the SQL."""
        self.step("insert", lambda: self.table.setdefault(decision.trans_num, decision) and None)
        return self.table[decision.trans_num]

    def write_shadow_score(self, _connection: object, shadow: DecisionEvent) -> None:
        """Insert unless present, like the SQL."""
        self.step("shadow", lambda: self.shadow_table.setdefault(shadow.trans_num, shadow) and None)

    def start_shadow(self, challenger: LoadedModel = CHALLENGER) -> None:
        """Add a challenger and turn shadow mode on."""
        self.models = self.models._replace(challenger=challenger)
        self.redis.set("rollout:shadow", "on")

    def start(self) -> ScoringConsumer:
        """Start a process that reads from the committed offset."""
        self.clock = SimClock()
        self.stop = Event()
        position = self.committed
        reports: list[Callable[..., None]] = []

        def poll(_timeout: float) -> FakeMessage | None:
            nonlocal position
            if position == len(self.messages):
                self.stop.set()
                return None
            position += 1
            return self.messages[position - 1]

        def commit(message: FakeMessage, asynchronous: bool) -> None:
            assert not asynchronous
            self.step("commit", lambda: setattr(self, "committed", message.offset() + 1))

        def produce(topic: str, on_delivery: Callable[..., None], **message: Any) -> None:
            def send() -> None:
                self.sent.append(message | {"topic": topic})

            self.step("publish", send)
            reports.append(on_delivery)

        def flush() -> None:
            while reports:
                reports.pop()(self.delivery_error, None)

        return ScoringConsumer(
            SimpleNamespace(poll=poll, commit=commit),
            SimpleNamespace(produce=produce, flush=flush),
            None,
            self.redis,
            SimpleNamespace(models=self.models),
            RolloutControlsCache(self.redis, refresh_events=1),
            self.clock,
        )

    def sent_to(self, topic: str) -> list[dict[str, Any]]:
        """Messages on an output topic."""
        return [message for message in self.sent if message["topic"] == topic]


@pytest.fixture
def day(clean: pd.DataFrame) -> pd.DataFrame:
    """Transactions of a few cards, so that every card has a history."""
    cards = clean["card_id"].unique()[:3]
    return clean[clean["card_id"].isin(cards)].head(EVENT_COUNT)


@pytest.fixture
def world(day: pd.DataFrame, monkeypatch: pytest.MonkeyPatch) -> World:
    """An input topic with the transactions."""
    bodies = [event.model_dump_json().encode() for event in build_events(day)]
    world = World([FakeMessage(body, offset=offset) for offset, body in enumerate(bodies)])
    monkeypatch.setattr(scoring_consumer, "write_decision", world.write_decision)
    monkeypatch.setattr(scoring_consumer, "write_shadow_score", world.write_shadow_score)
    put_processed = RedisStore.put_processed
    monkeypatch.setattr(
        RedisStore,
        "put_processed",
        lambda *arguments: world.step("state", lambda: put_processed(*arguments)),
    )
    return world


def assert_everything_processed_once(world: World, day: pd.DataFrame) -> None:
    """Check decisions, features and card states against a run without any failure."""
    memory_store = InMemoryStore()
    expected = {
        event["trans_num"]: process(event, memory_store) for event in day.to_dict("records")
    }
    assert {key: decision.features for key, decision in world.table.items()} == expected
    published = {json.loads(message["value"])["trans_num"] for message in world.sent}
    assert published == set(expected)
    store = RedisStore(world.redis)
    for card_id, count in Counter(day["card_id"]).items():
        assert store.get(card_id) == memory_store.get(card_id)
        assert store.get(card_id).n_total == count
    assert world.committed == len(world.messages)


def test_run_processes_every_event_once(world: World, day: pd.DataFrame) -> None:
    world.start().run(world.stop)

    assert_everything_processed_once(world, day)
    assert world.clock.now() == day["ts"].max()


def test_run_follows_the_order_of_design_rule_1(world: World) -> None:
    world.messages = world.messages[:1]
    world.start_shadow()

    world.start().run(world.stop)

    assert world.steps == ["insert", "publish", "shadow", "state", "commit"]


def test_run_decision_message_equals_row_and_is_keyed_by_card(
    world: World, day: pd.DataFrame
) -> None:
    world.start().run(world.stop)

    sent = world.sent_to("decisions")
    rows = [DecisionEvent.model_validate_json(message["value"]) for message in sent]
    assert rows == list(world.table.values())
    assert [message["key"] for message in sent] == day["card_id"].tolist()
    assert {row.decision for row in rows} <= {"approve", "review", "decline"}
    for row, amount in zip(rows, day["amt"], strict=True):
        assert row.score == min(amount / 1_000, 1.0)


@pytest.mark.parametrize("moment", ["before", "after"])
@pytest.mark.parametrize("step", ["insert", "publish", "shadow", "state", "commit"])
def test_run_crash_at_any_step_then_restart_processes_every_event_once(
    world: World, day: pd.DataFrame, moment: str, step: str
) -> None:
    world.start_shadow()
    world.crash_at = (moment, step, EVENT_COUNT // 2)
    with pytest.raises(CrashError):
        world.start().run(world.stop)

    world.start().run(world.stop)

    assert_everything_processed_once(world, day)
    assert world.shadow_table.keys() == world.table.keys()


def test_run_stores_reasons_for_reviews_and_declines_only(world: World) -> None:
    world.start().run(world.stop)

    reason_counts = {
        (decision.decision == "approve", len(decision.reasons)) for decision in world.table.values()
    }
    assert reason_counts == {(True, 0), (False, 3)}


def test_run_retry_with_new_model_publishes_the_stored_decision(world: World) -> None:
    world.messages = world.messages[:1]
    world.crash_at = ("after", "insert", 1)
    with pytest.raises(CrashError):
        world.start().run(world.stop)
    world.models = LiveModels(
        LoadedModel("2", AmountModel(), 0.0, 0.0, FirstFeaturesExplainer()), None
    )

    world.start().run(world.stop)

    (message,) = world.sent_to("decisions")
    assert json.loads(message["value"])["model_version"] == "1"


def test_run_repeated_events_change_nothing(world: World, day: pd.DataFrame) -> None:
    repeats = [
        FakeMessage(message.value(), offset=offset)
        for offset, message in enumerate(world.messages, start=len(world.messages))
    ]
    world.messages = world.messages + repeats

    world.start().run(world.stop)

    assert_everything_processed_once(world, day)
    assert len(world.sent) == len(day)


def test_run_canary_pct_100_uses_challenger(world: World) -> None:
    world.models = world.models._replace(challenger=CHALLENGER)
    world.redis.set("rollout:canary_pct", 100)

    world.start().run(world.stop)

    used = {(decision.model_role, decision.model_version) for decision in world.table.values()}
    assert used == {("challenger", "2")}
    assert read_metric("canary_pct") == 100
    assert world.shadow_table == {}


def test_run_shadow_scores_every_event_without_deciding(world: World) -> None:
    world.start().run(world.stop)
    champion_table, champion_sent = dict(world.table), list(world.sent)
    world.committed = 0
    world.table.clear()
    world.sent.clear()
    world.redis.flushall()
    world.start_shadow()

    world.start().run(world.stop)

    assert (world.table, world.sent) == (champion_table, champion_sent)
    assert world.shadow_table.keys() == world.table.keys()
    assert {shadow.model_version for shadow in world.shadow_table.values()} == {"2"}
    # The thresholds are the challenger's own: 100 dollars is a decline for it only.
    for shadow in world.shadow_table.values():
        assert (shadow.decision == "decline") == (shadow.score >= 0.1)


def test_run_shadow_with_canary_also_covers_events_of_challenger(world: World) -> None:
    world.start_shadow()
    world.redis.set("rollout:canary_pct", 50)

    world.start().run(world.stop)

    assert {decision.model_role for decision in world.table.values()} == {"champion", "challenger"}
    assert world.shadow_table.keys() == world.table.keys()
    for trans_num, decision in world.table.items():
        if decision.model_role == "challenger":
            assert world.shadow_table[trans_num] == decision


def test_run_shadow_without_challenger_only_decides(world: World) -> None:
    world.redis.set("rollout:shadow", "on")

    world.start().run(world.stop)

    assert len(world.table) == EVENT_COUNT
    assert world.shadow_table == {}


def test_run_shadow_with_broken_challenger_keeps_deciding(world: World, day: pd.DataFrame) -> None:
    world.start_shadow(CHALLENGER._replace(booster=BrokenModel()))
    failures_before = read_metric("scoring_errors_total", kind=SHADOW_SCORING)

    world.start().run(world.stop)

    assert_everything_processed_once(world, day)
    assert world.shadow_table == {}
    failures = read_metric("scoring_errors_total", kind=SHADOW_SCORING) - failures_before
    assert failures == EVENT_COUNT


def test_run_counts_decisions_by_type_role_and_version(world: World) -> None:
    champion = world.models.champion._replace(version="counted")
    world.models = LiveModels(champion, None)
    scores_before = read_metric("fraud_score_count", model_role="champion")

    world.start().run(world.stop)

    expected = Counter(decision.decision for decision in world.table.values())
    counted = {
        name: read_metric(
            "decisions_total", decision=name, model_role="champion", model_version="counted"
        )
        for name in expected
    }
    assert counted == expected
    scores = read_metric("fraud_score_count", model_role="champion") - scores_before
    assert scores == EVENT_COUNT


def test_run_shadow_scores_stay_out_of_the_score_metric(world: World) -> None:
    world.start_shadow()
    scores_before = read_metric("fraud_score_count", model_role="challenger")

    world.start().run(world.stop)

    assert read_metric("fraud_score_count", model_role="challenger") == scores_before


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        pytest.param(b"not json", "Invalid JSON", id="not json"),
        pytest.param(None, "Invalid JSON", id="no body"),
        pytest.param(b"\xff\x00", "Invalid JSON", id="not text"),
        pytest.param(b"{}", "trans_num: Field required", id="missing fields"),
        pytest.param(
            json.dumps(dict.fromkeys(map(str, range(9_999)))).encode(), "Field", id="long reason"
        ),
    ],
)
def test_run_malformed_event_goes_to_dlq_unchanged_and_scoring_goes_on(
    world: World, body: bytes | None, reason: str
) -> None:
    world.messages.insert(0, FakeMessage(body, key=b"key"))
    for offset, message in enumerate(world.messages):
        message._offset = offset

    letters_before = read_metric("dlq_total")

    world.start().run(world.stop)

    assert read_metric("dlq_total") == letters_before + 1
    (letter,) = world.sent_to("transactions.dlq")
    headers = dict(letter["headers"])
    assert (letter["key"], letter["value"]) == (b"key", body)
    assert headers["sent_at"] == b"1"
    assert reason in headers["error"]
    assert len(headers["error"]) <= 500
    assert len(world.table) == EVENT_COUNT
    assert world.committed == EVENT_COUNT + 1


@pytest.mark.parametrize("is_found_by_client", [True, False])
def test_run_malformed_event_too_large_for_dlq_is_shortened_and_names_its_source(
    world: World, monkeypatch: pytest.MonkeyPatch, is_found_by_client: bool
) -> None:
    world.messages = [FakeMessage(b"x" * 1_000_000, key=b"key")]
    consumer = world.start()
    producer = consumer._producer
    produce = producer.produce
    too_large = KafkaError(KafkaError.MSG_SIZE_TOO_LARGE)

    def limited_produce(topic: str, on_delivery: Callable[..., None], **message: Any) -> None:
        if len(message["value"]) < 1_000_000:
            produce(topic, on_delivery=on_delivery, **message)
        elif is_found_by_client:
            raise KafkaException(too_large)
        else:
            on_delivery(too_large, None)

    monkeypatch.setattr(producer, "produce", limited_produce)

    consumer.run(world.stop)

    (letter,) = world.sent_to("transactions.dlq")
    headers = dict(letter["headers"])
    assert (letter["key"], letter["value"]) == (None, b"x" * 10_000)
    assert "Invalid JSON" in headers.pop("error")
    assert headers == {
        "source_topic": "input",
        "source_partition": "0",
        "source_offset": "0",
        "source_bytes": "1000000",
    }
    assert world.committed == 1


def test_run_undelivered_decision_raises_without_commit(world: World) -> None:
    world.delivery_error = KafkaError(KafkaError._MSG_TIMED_OUT)

    with pytest.raises(EventDeliveryError, match="decisions"):
        world.start().run(world.stop)

    assert world.committed == 0
    assert world.redis.keys() == []


def test_run_kafka_error_raises() -> None:
    message = SimpleNamespace(error=lambda: KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
    consumer = ScoringConsumer(
        SimpleNamespace(poll=lambda _: message), None, None, FakeRedis(), None, None, SimClock()
    )

    with pytest.raises(KafkaException):
        consumer.run(Event())
