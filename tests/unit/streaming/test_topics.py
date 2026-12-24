"""Tests for the topic definitions and their creation."""

import re
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import NewTopic

import fraudstream
from fraudstream.exceptions import ConfigurationError
from fraudstream.streaming.topics import TOPICS, TRANSACTIONS, check_topic, create_topics

pytestmark = pytest.mark.unit

PACKAGE_ROOT = Path(fraudstream.__file__).parent
QUOTED_TOPIC_NAME = re.compile(
    rf"""(["'])({"|".join(re.escape(topic.name) for topic in TOPICS)})\1"""
)


class FakeAdmin:
    """Broker that keeps only the partition count of each topic."""

    def __init__(self, partitions: dict[str, int], error_code: int | None = None) -> None:
        """Start with some topics; error_code makes every creation fail."""
        self.partitions = partitions
        self._error_code = error_code

    def create_topics(
        self,
        new_topics: list[NewTopic],
        request_timeout: float,  # noqa: ARG002 - part of the real signature
    ) -> dict[str, "Future[None]"]:
        """Create topics as AdminClient does, with one future for each."""
        return {topic.topic: self._create(topic) for topic in new_topics}

    def list_topics(self, timeout: float) -> SimpleNamespace:  # noqa: ARG002
        """Describe the topics as AdminClient does."""
        return SimpleNamespace(
            topics={
                name: SimpleNamespace(partitions=dict.fromkeys(range(count)))
                for name, count in self.partitions.items()
            }
        )

    def _create(self, topic: NewTopic) -> "Future[None]":
        future: Future[None] = Future()
        code = self._error_code
        if code is None and topic.topic in self.partitions:
            code = KafkaError.TOPIC_ALREADY_EXISTS
        if code is None:
            self.partitions[topic.topic] = topic.num_partitions
            future.set_result(None)
        else:
            future.set_exception(KafkaException(KafkaError(code)))
        return future


def test_topics_have_the_agreed_partitions() -> None:
    assert dict(TOPICS) == {"transactions": 6, "decisions": 6, "transactions.dlq": 1}


def test_topic_names_outside_topics_module_are_absent() -> None:
    offenders = [
        path.relative_to(PACKAGE_ROOT).as_posix()
        for path in PACKAGE_ROOT.rglob("*.py")
        if path != PACKAGE_ROOT / "streaming" / "topics.py"
        and QUOTED_TOPIC_NAME.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == []


def test_create_topics_missing_topics_are_created_with_their_partitions() -> None:
    admin = FakeAdmin({})

    create_topics(admin)

    assert admin.partitions == dict(TOPICS)


def test_create_topics_existing_topics_are_accepted() -> None:
    admin = FakeAdmin(dict(TOPICS))

    create_topics(admin)

    assert admin.partitions == dict(TOPICS)


def test_create_topics_existing_topic_with_other_partitions_raises() -> None:
    admin = FakeAdmin({"transactions": 1})

    with pytest.raises(ConfigurationError, match="transactions has 1 partitions instead of 6"):
        create_topics(admin, [TRANSACTIONS])


def test_create_topics_rejected_topic_raises() -> None:
    admin = FakeAdmin({}, error_code=KafkaError.TOPIC_AUTHORIZATION_FAILED)

    with pytest.raises(KafkaException):
        create_topics(admin, [TRANSACTIONS])


@pytest.mark.parametrize("partition_count", [None, 1])
def test_check_topic_missing_or_wrong_topic_raises(partition_count: int | None) -> None:
    found = (
        {}
        if partition_count is None
        else {TRANSACTIONS.name: SimpleNamespace(partitions=dict.fromkeys(range(partition_count)))}
    )
    producer = SimpleNamespace(list_topics=lambda timeout: SimpleNamespace(topics=found))  # noqa: ARG005

    with pytest.raises(ConfigurationError, match="make topics"):
        check_topic(producer, TRANSACTIONS)
