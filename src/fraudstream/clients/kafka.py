"""Kafka producer, consumer and admin client factories.

Upholds design rule 1: the consumer never auto-commits, so an offset is committed only after the
decision for that event has been written.
"""

from typing import Literal

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from fraudstream.settings import Settings


def create_kafka_producer(settings: Settings) -> Producer:
    """Create an idempotent producer.

    Args:
        settings: Connection settings.

    Returns:
        A producer that does not duplicate or reorder messages when it retries.
    """
    return Producer(
        {"bootstrap.servers": settings.kafka_bootstrap_servers, "enable.idempotence": True}
    )


def create_kafka_admin_client(settings: Settings) -> AdminClient:
    """Create a client that manages topics.

    Args:
        settings: Connection settings.

    Returns:
        A client that connects on its first request.
    """
    return AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})


def create_kafka_consumer(
    settings: Settings, group_id: str, start_at: Literal["earliest", "latest"] = "earliest"
) -> Consumer:
    """Create a consumer with manual offset commits.

    Args:
        settings: Connection settings.
        group_id: Consumer group that owns the offsets.
        start_at: Where a new group starts: with the oldest message, or only with new ones.

    Returns:
        An unsubscribed consumer.
    """
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": start_at,
        }
    )
