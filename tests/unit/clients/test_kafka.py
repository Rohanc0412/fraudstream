"""Tests for the Kafka factories."""

from unittest.mock import patch

import pytest

from fraudstream.clients.kafka import (
    create_kafka_admin_client,
    create_kafka_consumer,
    create_kafka_producer,
)
from fraudstream.settings import Settings


@pytest.mark.unit
def test_create_kafka_producer_enables_idempotence(settings: Settings) -> None:
    with patch("fraudstream.clients.kafka.Producer") as producer_class:
        create_kafka_producer(settings)

    config = producer_class.call_args.args[0]
    assert config == {"bootstrap.servers": "localhost:9092", "enable.idempotence": True}


@pytest.mark.unit
def test_create_kafka_admin_client_uses_configured_brokers(settings: Settings) -> None:
    with patch("fraudstream.clients.kafka.AdminClient") as admin_class:
        create_kafka_admin_client(settings)

    assert admin_class.call_args.args[0] == {"bootstrap.servers": "localhost:9092"}


@pytest.mark.unit
def test_create_kafka_consumer_disables_auto_commit(settings: Settings) -> None:
    with patch("fraudstream.clients.kafka.Consumer") as consumer_class:
        create_kafka_consumer(settings, group_id="scorer")

    config = consumer_class.call_args.args[0]
    assert config["group.id"] == "scorer"
    assert config["enable.auto.commit"] is False
    assert config["auto.offset.reset"] == "earliest"


@pytest.mark.unit
def test_create_kafka_consumer_start_at_latest_skips_old_messages(settings: Settings) -> None:
    with patch("fraudstream.clients.kafka.Consumer") as consumer_class:
        create_kafka_consumer(settings, group_id="console", start_at="latest")

    assert consumer_class.call_args.args[0]["auto.offset.reset"] == "latest"
