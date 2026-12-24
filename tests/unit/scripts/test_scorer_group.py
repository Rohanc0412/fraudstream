"""Tests for the scorer's consumer group and its containers. Neither Kafka nor Docker is used."""

from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any

import pytest
from confluent_kafka import ConsumerGroupState

from fraudstream.streaming.scoring_consumer import GROUP_ID
from scripts import scorer_group
from scripts.scorer_group import (
    HOST_PORT_VARIABLE,
    GroupProgress,
    count_working_scorers,
    scaled_scorers,
)

pytestmark = pytest.mark.unit


def test_group_progress_partition_without_commit_counts_from_its_start() -> None:
    limits = {0: (5, 25)}
    consumer = SimpleNamespace(
        committed=lambda partitions, timeout: [  # noqa: ARG005 - names of the real client
            SimpleNamespace(partition=p.partition, offset=-1001 if p.partition == 0 else 7)
            for p in partitions
        ],
        get_watermark_offsets=lambda entry, timeout: limits.get(  # noqa: ARG005
            entry.partition, (0, 10)
        ),
    )

    progress = GroupProgress(consumer)

    # 20 of partition 0, and 3 of each of the other five.
    assert (progress.read_committed(), progress.read_lag()) == (5 + 5 * 7, 20 + 5 * 3)


def describe_group(state: ConsumerGroupState, *partition_counts: int) -> Any:
    """An admin client that knows one group, with this many partitions per member."""
    members = [
        SimpleNamespace(assignment=SimpleNamespace(topic_partitions=[None] * count))
        for count in partition_counts
    ]
    future = SimpleNamespace(result=lambda: SimpleNamespace(state=state, members=members))
    return SimpleNamespace(
        describe_consumer_groups=lambda _ids, request_timeout: {GROUP_ID: future}  # noqa: ARG005
    )


@pytest.mark.parametrize(
    ("state", "partition_counts", "expected"),
    [
        (ConsumerGroupState.STABLE, (2, 2, 2), 3),
        (ConsumerGroupState.STABLE, (6, 0), 1),
        (ConsumerGroupState.PREPARING_REBALANCING, (6, 0, 0), 0),
        (ConsumerGroupState.EMPTY, (), 0),
    ],
)
def test_count_working_scorers_counts_members_with_partitions(
    state: ConsumerGroupState, partition_counts: Sequence[int], expected: int
) -> None:
    assert count_working_scorers(describe_group(state, *partition_counts)) == expected


def test_scaled_scorers_after_error_leaves_one_with_the_fixed_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HOST_PORT_VARIABLE, raising=False)
    calls: list[tuple[str, str | None]] = []

    def run(command: list[str], env: dict[str, str], **_options: Any) -> None:
        calls.append((command[command.index("--scale") + 1], env.get(HOST_PORT_VARIABLE)))

    monkeypatch.setattr(scorer_group.subprocess, "run", run)

    with pytest.raises(RuntimeError), scaled_scorers(3):
        raise RuntimeError

    assert calls == [("scorer=3", ""), ("scorer=1", None)]
