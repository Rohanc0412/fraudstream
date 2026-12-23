"""Name the Kafka topics and create them: the only home of topic names and settings.

The replayer, the scoring consumer and the console API import the topics from here. Creation runs
rpk inside the Redpanda container, so the host does not need it installed.

Usage: uv run python -m fraudstream.streaming.topics
"""

import json
import subprocess
from collections.abc import Sequence
from typing import NamedTuple

from confluent_kafka import Producer

from fraudstream.exceptions import ConfigurationError
from fraudstream.logging_config import get_logger

RPK_COMMAND = ("docker", "compose", "exec", "-T", "redpanda", "rpk")
RPK_TIMEOUT_SECONDS = 30
METADATA_TIMEOUT_SECONDS = 10


class Topic(NamedTuple):
    """Name and settings of a Kafka topic.

    Attributes:
        name: Topic name.
        partitions: Number of partitions. It decides which partition a card belongs to, so changing
            it on a topic in use would break the order of a card's events.
    """

    name: str
    partitions: int


TRANSACTIONS = Topic("transactions", partitions=6)
DECISIONS = Topic("decisions", partitions=6)
# Messages that fail validation. They are rare, and their order across cards does not matter.
TRANSACTIONS_DLQ = Topic("transactions.dlq", partitions=1)
# Header of a transaction: wall-clock time of sending in nanoseconds, for latency only.
SENT_AT_HEADER = "sent_at"
# Header of a dead letter: why the message was rejected.
ERROR_HEADER = "error"
TOPICS = (TRANSACTIONS, DECISIONS, TRANSACTIONS_DLQ)


def run_rpk(*arguments: str) -> str:
    """Run rpk in the Redpanda container.

    Args:
        *arguments: Arguments of rpk.

    Returns:
        What rpk writes to standard output. Its errors go to the terminal.

    Raises:
        subprocess.SubprocessError: If the command fails or takes too long.
    """
    return subprocess.run(  # noqa: S603 - arguments come from this repository
        [*RPK_COMMAND, *arguments],
        stdout=subprocess.PIPE,
        check=True,
        encoding="utf-8",
        timeout=RPK_TIMEOUT_SECONDS,
    ).stdout


def create_topics(topics: Sequence[Topic] = TOPICS) -> None:
    """Create the topics that do not exist yet; existing ones keep their messages.

    Args:
        topics: Topics to create.

    Raises:
        ConfigurationError: If an existing topic has another number of partitions.
        subprocess.SubprocessError: If rpk fails.
    """
    for topic in topics:
        partitions = str(topic.partitions)
        run_rpk("topic", "create", topic.name, "--partitions", partitions, "--if-not-exists")

    listing = json.loads(run_rpk("topic", "list", "--format", "json"))
    actual = {entry["name"]: entry["partitions"] for entry in listing}
    for topic in topics:
        check_partition_count(topic, actual.get(topic.name, 0))


def check_partition_count(topic: Topic, actual: int) -> None:
    """Compare a topic on the broker with its definition.

    Args:
        topic: The definition.
        actual: Number of partitions on the broker; 0 if the topic does not exist.

    Raises:
        ConfigurationError: If the numbers differ.
    """
    if actual != topic.partitions:
        raise ConfigurationError(
            f"topic {topic.name} has {actual} partitions instead of {topic.partitions}; "
            "if it has 0, run make topics, otherwise delete it first"
        )


def check_topic(producer: Producer, topic: Topic) -> None:
    """Stop before a topic is used if it is not set up.

    Without this check, the broker would create a missing topic itself, with a single partition.

    Args:
        producer: Client for the broker.
        topic: Topic to look up.

    Raises:
        ConfigurationError: If the topic is missing or has another number of partitions.
        confluent_kafka.KafkaException: If the broker cannot be reached.
    """
    # Lists every topic, because asking for a missing one by name would create it.
    found = producer.list_topics(timeout=METADATA_TIMEOUT_SECONDS).topics.get(topic.name)
    check_partition_count(topic, 0 if found is None else len(found.partitions))


def main() -> None:
    """Create every topic of the project."""
    create_topics()
    get_logger("topics").info("topics are ready", extra={"topics": [t.name for t in TOPICS]})


if __name__ == "__main__":
    main()
