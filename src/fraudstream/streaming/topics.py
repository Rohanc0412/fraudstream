"""Name the Kafka topics and create them: the only home of topic names and settings.

The replayer, the scoring consumer and the console API import the topics from here. Creation uses
the Kafka API, so it works in the same way on the host and in a Kubernetes Job.

Usage: uv run python -m fraudstream.streaming.topics
"""

from collections.abc import Sequence
from typing import NamedTuple

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from fraudstream.clients.kafka import create_kafka_admin_client
from fraudstream.exceptions import ConfigurationError
from fraudstream.logging_config import get_logger
from fraudstream.settings import Settings

TIMEOUT_SECONDS = 10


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


def create_topics(admin: AdminClient, topics: Sequence[Topic] = TOPICS) -> None:
    """Create the topics that do not exist yet; existing ones keep their messages.

    Args:
        admin: Client for the broker.
        topics: Topics to create.

    Raises:
        ConfigurationError: If an existing topic has another number of partitions.
        confluent_kafka.KafkaException: If the broker cannot be reached or rejects a topic.
    """
    # Without a replication factor, the broker uses its own default.
    new_topics = [NewTopic(topic.name, num_partitions=topic.partitions) for topic in topics]
    for created in admin.create_topics(new_topics, request_timeout=TIMEOUT_SECONDS).values():
        try:
            created.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    for topic in topics:
        check_topic(admin, topic)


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


def check_topic(client: Producer | AdminClient, topic: Topic) -> None:
    """Stop before a topic is used if it is not set up.

    Without this check, the broker would create a missing topic itself, with a single partition.

    Args:
        client: Any client for the broker.
        topic: Topic to look up.

    Raises:
        ConfigurationError: If the topic is missing or has another number of partitions.
        confluent_kafka.KafkaException: If the broker cannot be reached.
    """
    # Lists every topic, because asking for a missing one by name would create it.
    found = client.list_topics(timeout=TIMEOUT_SECONDS).topics.get(topic.name)
    check_partition_count(topic, 0 if found is None else len(found.partitions))


def main() -> None:
    """Create every topic of the project."""
    create_topics(create_kafka_admin_client(Settings()))
    get_logger("topics").info("topics are ready", extra={"topics": [t.name for t in TOPICS]})


if __name__ == "__main__":
    main()
