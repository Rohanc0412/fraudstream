"""The console's login for tests: an account, its settings and a client that has logged in."""

import secrets

import bcrypt
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fraudstream.serving.api.auth import SESSION_COOKIE, create_session_token
from fraudstream.settings import ConsoleSettings

USERNAME = "analyst"
PASSWORD = "correct horse battery staple"  # noqa: S105 - of an account that exists only in tests


def make_console_settings(password: str = PASSWORD) -> ConsoleSettings:
    """Settings of the test account, with a new key and the fastest hash that bcrypt offers."""
    return ConsoleSettings(
        _env_file=None,
        console_username=USERNAME,
        console_password_hash=bcrypt.hashpw(password.encode(), bcrypt.gensalt(4)).decode(),
        console_jwt_secret=secrets.token_hex(),
    )


def make_client(app: FastAPI) -> TestClient:
    """Client without a session; HTTPS, because the session cookie is secure."""
    return TestClient(app, base_url="https://testserver")


def make_cookies(settings: ConsoleSettings) -> dict[str, str]:
    """The cookie that a login would set."""
    return {SESSION_COOKIE: create_session_token(settings)}
