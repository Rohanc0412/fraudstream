"""Tests for the login of the console and its session cookie."""

import jwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fraudstream.serving.api import auth
from fraudstream.serving.api.app import CONSOLE_PREFIX, create_app
from fraudstream.serving.api.auth import (
    JWT_ALGORITHM,
    SESSION_COOKIE,
    SESSION_SECONDS,
    create_session_token,
    read_epoch_seconds,
)
from fraudstream.settings import MIN_JWT_SECRET_LENGTH, ConsoleSettings
from tests.fixtures.console_login import PASSWORD, USERNAME, make_client, make_console_settings

pytestmark = pytest.mark.unit

LOGIN_PATH = f"{CONSOLE_PREFIX}/login"
PROTECTED = {
    ("get", "/api/stream/decisions"),
    ("get", "/api/queue"),
    ("post", "/api/labels"),
    ("get", "/api/model/status"),
}


@pytest.fixture(scope="module")
def settings() -> ConsoleSettings:
    """Settings of the test account."""
    return make_console_settings()


@pytest.fixture
def app(settings: ConsoleSettings) -> FastAPI:
    """An application that knows the account, but has no connections."""
    app = create_app()
    app.state.console_settings = settings
    # A request that gets past the login fails on this.
    app.state.console = None
    return app


@pytest.fixture
def client(app: FastAPI) -> TestClient:
    """Client without a session."""
    return make_client(app)


def sign(settings: ConsoleSettings, claims: dict[str, object], key: str | None = None) -> str:
    """Make a token with any claims."""
    secret = key or settings.console_jwt_secret.get_secret_value()
    return jwt.encode(claims, secret, algorithm=JWT_ALGORITHM)


def test_console_routes_are_the_protected_ones(app: FastAPI) -> None:
    found = {
        (method, path)
        for path, operations in app.openapi()["paths"].items()
        for method in operations
        if path.startswith(CONSOLE_PREFIX)
    }

    assert found == PROTECTED | {("post", LOGIN_PATH)}


@pytest.mark.parametrize(("method", "path"), sorted(PROTECTED))
def test_console_route_without_cookie_answers_401(
    client: TestClient, method: str, path: str
) -> None:
    assert client.request(method, path).status_code == 401


def test_login_correct_password_sets_protected_cookie(
    client: TestClient, settings: ConsoleSettings
) -> None:
    response = client.post(LOGIN_PATH, json={"username": USERNAME, "password": PASSWORD})

    assert response.status_code == 204
    attributes = {part.strip().lower() for part in response.headers["set-cookie"].split(";")[1:]}
    assert attributes == {
        "httponly",
        "secure",
        "samesite=strict",
        "path=/api",
        f"max-age={SESSION_SECONDS}",
    }
    token = response.cookies[SESSION_COOKIE]
    claims = jwt.decode(
        token, settings.console_jwt_secret.get_secret_value(), algorithms=[JWT_ALGORITHM]
    )
    assert claims["sub"] == USERNAME
    assert claims["exp"] - claims["iat"] == SESSION_SECONDS


@pytest.mark.parametrize(
    ("username", "password"),
    [
        (USERNAME, "wrong"),
        ("somebody", PASSWORD),
        ("", ""),
        # bcrypt itself raises an error above 72 bytes.
        (USERNAME, PASSWORD + "é" * 40),
        (USERNAME, "null\0byte"),
    ],
)
def test_login_wrong_name_or_password_answers_401_without_cookie(
    client: TestClient, username: str, password: str
) -> None:
    response = client.post(LOGIN_PATH, json={"username": username, "password": password})

    assert response.status_code == 401
    assert "set-cookie" not in response.headers


def make_bad_tokens(settings: ConsoleSettings) -> dict[str, str]:
    """Tokens that must not open a session, by what is wrong with them."""
    now = read_epoch_seconds()
    valid = {"sub": USERNAME, "exp": now + 60}
    return {
        "not a token": "nonsense",
        "other key": sign(settings, valid, key="y" * MIN_JWT_SECRET_LENGTH),
        "no signature": jwt.encode(valid, None, algorithm="none"),
        "expired": sign(settings, valid | {"exp": now - 1}),
        "never ends": sign(settings, {"sub": USERNAME}),
        "other account": sign(settings, valid | {"sub": "somebody"}),
    }


@pytest.mark.parametrize("problem", sorted(make_bad_tokens(make_console_settings())))
def test_console_route_bad_token_answers_401(
    client: TestClient, settings: ConsoleSettings, problem: str
) -> None:
    client.cookies.set(SESSION_COOKIE, make_bad_tokens(settings)[problem])

    assert client.get("/api/queue").status_code == 401


def test_session_ends_after_its_duration(
    client: TestClient, settings: ConsoleSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = read_epoch_seconds()
    monkeypatch.setattr(auth, "read_epoch_seconds", lambda: now - SESSION_SECONDS - 1)
    client.cookies.set(SESSION_COOKIE, create_session_token(settings))

    assert client.get("/api/queue").status_code == 401
