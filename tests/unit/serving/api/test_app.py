"""Tests for the FastAPI application."""

import pytest
from fastapi.testclient import TestClient

from fraudstream.serving.api.app import HEALTH_PATH, create_app


@pytest.mark.unit
def test_health_endpoint_without_services_answers_ok() -> None:
    response = TestClient(create_app()).get(HEALTH_PATH)

    assert (response.status_code, response.json()) == (200, {"status": "ok"})
