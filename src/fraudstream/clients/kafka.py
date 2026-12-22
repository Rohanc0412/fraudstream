"""Kafka producer and consumer factories.

Upholds design rule 1: the consumer never auto-commits, so an offset is committed only after the
decision for that event has been written.
"""

from confluent_kafka import Consumer, Producer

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


def create_kafka_consumer(settings: Settings, group_id: str) -> Consumer:
    """Create a consumer with manual offset commits.

    Args:
        settings: Connection settings.
        group_id: Consumer group that owns the offsets.

    Returns:
        An unsubscribed consumer that starts at the earliest offset for a new group.
    """
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
