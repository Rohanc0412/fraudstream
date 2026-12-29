"""Run the console API in this process on real services, isolated like the scorer it reads from.

The login, the decisions topic, the model and the Redis database belong to the caller. The API
container of `make api` could not be used for this: it has the login of .env and the real topic.
"""

import threading
from collections.abc import Iterator
from contextlib import contextmanager

import uvicorn
from fastapi import FastAPI

from fraudstream.clients.mlflow import create_mlflow_client
from fraudstream.clients.redis import create_redis_client
from fraudstream.registry.model_aliases import ModelAliases
from fraudstream.serving.api.app import create_app
from fraudstream.serving.api.console_routes import ConsoleBackend
from fraudstream.settings import ConsoleSettings, Settings
from tests.fixtures.isolated_scorer import REDIS_TEST_DATABASE, wait_until


def make_app(
    settings: Settings, model_name: str, decisions_topic: str, login: ConsoleSettings
) -> FastAPI:
    """The application with the real services, but with a login, topic and model of the test."""
    app = create_app()
    app.state.console_settings = login
    redis_client = create_redis_client(settings)
    redis_client.select(REDIS_TEST_DATABASE)
    aliases = ModelAliases(create_mlflow_client(settings), model_name)
    app.state.console = ConsoleBackend(settings, redis_client, aliases, decisions_topic)
    return app


@contextmanager
def serve(app: FastAPI, port: int = 0) -> Iterator[str]:
    """Run the application on a port, by default a free one, until the block ends.

    TestClient cannot read a stream that never ends.
    """
    config = uvicorn.Config(
        app, host="127.0.0.1", port=port, lifespan="off", timeout_graceful_shutdown=3
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run)
    thread.start()

    def is_started() -> bool:
        assert thread.is_alive(), f"the API cannot use port {port}"
        return server.started

    try:
        wait_until(is_started, "started server")
        yield f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
    finally:
        server.should_exit = True
        thread.join()
