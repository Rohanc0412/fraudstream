"""Tests for the topic definitions and their creation."""

import json
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import fraudstream
from fraudstream.exceptions import ConfigurationError
from fraudstream.streaming.topics import TOPICS, TRANSACTIONS, Topic, check_topic, create_topics

pytestmark = pytest.mark.unit

PACKAGE_ROOT = Path(fraudstream.__file__).parent
QUOTED_TOPIC_NAME = re.compile(
    rf"""(["'])({"|".join(re.escape(topic.name) for topic in TOPICS)})\1"""
)


def list_as_rpk(topics: list[Topic]) -> str:
    """Imitate the output of rpk topic list."""
    return json.dumps(
        [{"name": name, "partitions": partitions, "replicas": 1} for name, partitions in topics]
    )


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


def test_create_topics_creates_each_topic_only_if_missing() -> None:
    with patch(
        "fraudstream.streaming.topics.run_rpk", return_value=list_as_rpk(list(TOPICS))
    ) as run_rpk:
        create_topics()

    created = [call.args for call in run_rpk.call_args_list if call.args[1] == "create"]
    assert created == [
        ("topic", "create", topic.name, "--partitions", str(topic.partitions), "--if-not-exists")
        for topic in TOPICS
    ]


def test_create_topics_existing_topic_with_other_partitions_raises() -> None:
    listing = list_as_rpk([Topic("transactions", 1)])

    with (
        patch("fraudstream.streaming.topics.run_rpk", return_value=listing),
        pytest.raises(ConfigurationError, match="transactions has 1 partitions instead of 6"),
    ):
        create_topics([Topic("transactions", 6)])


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
