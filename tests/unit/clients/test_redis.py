"""Tests for the Redis factory."""

import pytest

from fraudstream.clients.redis import create_redis_client
from fraudstream.settings import Settings


@pytest.mark.unit
def test_create_redis_client_uses_url_and_decodes_text(settings: Settings) -> None:
    connection = create_redis_client(settings).connection_pool.connection_kwargs

    assert (connection["host"], connection["db"]) == ("localhost", 3)
    assert connection["decode_responses"] is True
