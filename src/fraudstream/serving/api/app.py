"""Create the FastAPI application that the api container runs.

It answers health checks and scores single transactions. The console routes will be added to this
application.

Usage: uvicorn --factory fraudstream.serving.api.app:create_app
"""

from fastapi import FastAPI

from fraudstream.serving.api.scoring_routes import open_scorer, router

HEALTH_PATH = "/healthz"


def create_app() -> FastAPI:
    """Build the application with every route.

    Returns:
        An application that connects to Redis and MLflow when a server starts it.
    """
    app = FastAPI(title="FraudStream", lifespan=open_scorer)
    app.add_api_route(HEALTH_PATH, read_health, methods=["GET"])
    app.include_router(router)
    return app


def read_health() -> dict[str, str]:
    """Tell a probe that the process answers requests.

    Returns:
        A fixed body. Other services are not checked, because restarting the API would not fix them.
    """
    return {"status": "ok"}
