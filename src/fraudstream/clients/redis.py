"""Redis client factory, used for online card state and the canary percentage."""

from redis import Redis

from fraudstream.settings import Settings


def create_redis_client(settings: Settings) -> "Redis[str]":
    """Create a Redis client that returns text instead of bytes.

    Args:
        settings: Connection settings.

    Returns:
        A client that connects on its first command.
    """
    return Redis.from_url(settings.redis_url.get_secret_value(), decode_responses=True)
