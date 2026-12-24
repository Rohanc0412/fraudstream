"""Look at the scorer's consumer group, and change how many scorer containers share its partitions.

The load test (scripts/run_load_test.py) uses it to follow the queue and to compare one scorer with
several. All containers join the same group, so Kafka gives each a share of the partitions.
"""

import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from confluent_kafka import Consumer, ConsumerGroupState, TopicPartition
from confluent_kafka.admin import AdminClient

from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import TRANSACTIONS

REPO_ROOT = Path(__file__).resolve().parents[1]
TIMEOUT_SECONDS = 30
# Every new container loads its models before it is healthy.
SCALE_SECONDS = 180
# Variable of docker-compose.yml. Empty lets Docker choose a free port for each container.
HOST_PORT_VARIABLE = "SCORER_HOST_PORT"


class GroupProgress:
    """Reads how far the scorer's consumer group is, straight from the broker.

    Prometheus has the same numbers, but up to 15 s late.
    """

    def __init__(self, consumer: Consumer) -> None:
        """Watch the transactions topic.

        Args:
            consumer: Consumer with the scorer's group ID that never subscribes, so that it takes no
                partition away from the scorer.
        """
        self._consumer = consumer
        self._partitions = [
            TopicPartition(TRANSACTIONS.name, number) for number in range(TRANSACTIONS.partitions)
        ]

    def read_committed(self) -> int:
        """Add up the committed offsets of all partitions.

        Returns:
            A number that grows by one per processed message.
        """
        committed = self._consumer.committed(self._partitions, timeout=TIMEOUT_SECONDS)
        # Negative before the first commit; the scorer then starts at the oldest message.
        return sum(
            entry.offset if entry.offset >= 0 else self._read_limits(entry)[0]
            for entry in committed
        )

    def read_end(self) -> int:
        """Add up the end offsets of all partitions.

        Returns:
            What read_committed gives once every message is processed.
        """
        return sum(self._read_limits(partition)[1] for partition in self._partitions)

    def read_lag(self) -> int:
        """Count the messages that wait to be processed.

        Returns:
            The consumer lag, over all partitions.
        """
        # The committed offsets first: the other order could give a negative lag.
        committed = self.read_committed()
        return self.read_end() - committed

    def _read_limits(self, partition: TopicPartition) -> tuple[int, int]:
        limits: tuple[int, int] = self._consumer.get_watermark_offsets(
            partition, timeout=TIMEOUT_SECONDS
        )
        return limits


def count_working_scorers(admin: AdminClient) -> int:
    """Count the scorers that take part in the work.

    Args:
        admin: Client for the broker.

    Returns:
        Members of the group with at least one partition; 0 while the group shares them out anew.
    """
    group = admin.describe_consumer_groups([GROUP_ID], request_timeout=TIMEOUT_SECONDS)[
        GROUP_ID
    ].result()
    if group.state != ConsumerGroupState.STABLE:
        return 0
    return sum(bool(member.assignment.topic_partitions) for member in group.members)


def set_scorer_count(count: int) -> None:
    """Start or remove scorer containers and wait until all are healthy.

    Args:
        count: Number of containers. Only a single one has the fixed port on the host, because
            several cannot share it.

    Raises:
        subprocess.CalledProcessError: If a container does not become healthy.
    """
    environment = dict(os.environ)
    if count > 1:
        environment[HOST_PORT_VARIABLE] = ""
    subprocess.run(  # noqa: S603 - the only variable part is a number
        ["docker", "compose", "up", "-d", "--wait", "--scale", f"scorer={count}", "scorer"],  # noqa: S607
        cwd=REPO_ROOT,
        env=environment,
        check=True,
        timeout=SCALE_SECONDS,
    )


@contextmanager
def scaled_scorers(count: int) -> Iterator[None]:
    """Run several scorers until the block ends, then a single one again, also after an error.

    Args:
        count: Number of containers during the block.

    Yields:
        Nothing.
    """
    try:
        set_scorer_count(count)
        yield
    finally:
        set_scorer_count(1)
