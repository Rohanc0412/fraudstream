"""Create the FastAPI application that the api container runs.

It answers health checks only. The scoring and console routes will be added to this application.

Usage: uvicorn --factory fraudstream.serving.api.app:create_app
"""

from fastapi import FastAPI

HEALTH_PATH = "/healthz"


def create_app() -> FastAPI:
    """Build the application with every route.

    Returns:
        An application that needs no other service to start.
    """
    app = FastAPI(title="FraudStream")
    app.add_api_route(HEALTH_PATH, read_health, methods=["GET"])
    return app


def read_health() -> dict[str, str]:
    """Tell a probe that the process answers requests.

    Returns:
        A fixed body. Other services are not checked, because restarting the API would not fix them.
    """
    return {"status": "ok"}
