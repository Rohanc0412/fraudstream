"""Tests for the FastAPI application."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fraudstream.serving.api import console_routes, scoring_routes
from fraudstream.serving.api.app import HEALTH_PATH, create_app


@pytest.mark.unit
def test_health_endpoint_without_services_answers_ok() -> None:
    response = TestClient(create_app()).get(HEALTH_PATH)

    assert (response.status_code, response.json()) == (200, {"status": "ok"})


@pytest.mark.unit
def test_application_start_opens_console_before_scorer(monkeypatch: pytest.MonkeyPatch) -> None:
    opened = []

    def make_lifespan(name: str) -> object:
        @asynccontextmanager
        async def open_part(_app: FastAPI) -> AsyncIterator[None]:
            opened.append(name)
            yield

        return open_part

    monkeypatch.setattr(console_routes, "open_console", make_lifespan("console"))
    monkeypatch.setattr(scoring_routes, "open_scorer", make_lifespan("scorer"))

    with TestClient(create_app()):
        assert opened == ["console", "scorer"]


# POST /score has no login, so nothing outside this machine may reach it.
@pytest.mark.unit
def test_compose_publishes_api_and_console_on_loopback_only() -> None:
    compose = Path(__file__).parents[4] / "docker-compose.yml"

    services = yaml.safe_load(compose.read_text(encoding="utf-8"))["services"]

    assert services["api"]["ports"] == ["127.0.0.1:8002:8000"]
    assert services["frontend"]["ports"] == ["127.0.0.1:8081:8080"]
