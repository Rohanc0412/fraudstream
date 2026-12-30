"""Create the FastAPI application that the api container runs.

It answers health checks, scores single transactions at /score and serves the analyst console below
/api. Only the console has a login. /score has none, so its port must stay on 127.0.0.1, and a proxy
in front of the console may forward only /api.

Usage: uvicorn --factory fraudstream.serving.api.app:create_app
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from fraudstream.serving.api import console_routes, scoring_routes
from fraudstream.serving.api.auth import login_router

HEALTH_PATH = "/healthz"
CONSOLE_PREFIX = "/api"
# Shown on the page docs/api.md, which scripts/generate_api_docs.py writes from the schema.
DESCRIPTION = """Scores single transactions and serves the analyst console.

The endpoints below `/api` need a login. `POST /score` and `GET /healthz` have none. `make api`
therefore publishes port 8002 on 127.0.0.1 only. The console container forwards only `/api`, and in
Kubernetes the Ingress leads only to that container, so nothing outside the cluster can use
`/score`.
"""


@asynccontextmanager
async def open_connections(app: FastAPI) -> AsyncIterator[None]:
    """Prepare the console and the scorer until shutdown.

    Args:
        app: Application whose state gets their connections.

    Yields:
        Nothing; the application serves requests meanwhile.
    """
    # The console first: a missing login setting then shows before the models are loaded.
    async with console_routes.open_console(app), scoring_routes.open_scorer(app):
        yield


def create_app() -> FastAPI:
    """Build the application with every route.

    Returns:
        An application that connects to the services when a server starts it.
    """
    app = FastAPI(title="FraudStream", description=DESCRIPTION, lifespan=open_connections)
    app.add_api_route(
        HEALTH_PATH, read_health, methods=["GET"], response_description="The process is running"
    )
    app.include_router(scoring_routes.router)
    app.include_router(login_router, prefix=CONSOLE_PREFIX)
    app.include_router(console_routes.router, prefix=CONSOLE_PREFIX)
    return app


def read_health() -> dict[str, str]:
    """Tell a probe that the process answers requests.

    Returns:
        A fixed body. Other services are not checked, because restarting the API would not fix them.
    """
    return {"status": "ok"}
