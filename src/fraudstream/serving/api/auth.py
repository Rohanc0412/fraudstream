"""Log the analyst in and check the session cookie of every other console request.

There is one account, whose name and bcrypt hash come from ConsoleSettings. A login answers with a
signed JWT in a cookie that scripts cannot read and other sites cannot send. Sessions end in real
time, not in event time, because the simulated clock can stand still or run 1,000 times faster.
"""

import secrets
from datetime import timedelta
from typing import Annotated

import bcrypt
import jwt
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.security import APIKeyCookie

from fraudstream.monitoring.metrics import read_wall_clock_ns
from fraudstream.serving.api.schemas import LoginRequest
from fraudstream.settings import ConsoleSettings

SESSION_COOKIE = "fraudstream_session"
SESSION_SECONDS = int(timedelta(hours=8).total_seconds())
JWT_ALGORITHM = "HS256"
# bcrypt refuses longer passwords instead of comparing them.
MAX_PASSWORD_BYTES = 72

login_router = APIRouter()
# Only documents the cookie in the OpenAPI schema; require_analyst checks it.
session_cookie = APIKeyCookie(
    name=SESSION_COOKIE,
    scheme_name="session",
    description=(
        "`POST /api/login` sets this cookie. It holds a signed JWT that is valid for "
        f"{SESSION_SECONDS // 3600} hours of real time. Scripts in a page cannot read it, other "
        "sites cannot send it, and browsers send it only over HTTPS or to this machine. There is "
        "one account, from `CONSOLE_USERNAME` and `CONSOLE_PASSWORD_HASH` in `.env`."
    ),
    auto_error=False,
)


def read_epoch_seconds() -> int:
    """Read the real time, for the end of a session.

    Returns:
        Whole seconds since 1970.
    """
    return read_wall_clock_ns() // 1_000_000_000


def get_console_settings(request: Request) -> ConsoleSettings:
    """Find the login settings that open_console has read.

    Args:
        request: Current request.

    Returns:
        The settings of the application.
    """
    settings: ConsoleSettings = request.app.state.console_settings
    return settings


def has_valid_login(login: LoginRequest, settings: ConsoleSettings) -> bool:
    """Compare a login with the one account.

    Args:
        login: Name and password to check.
        settings: Name and password hash of the account.

    Returns:
        Whether both match.
    """
    password = login.password.get_secret_value().encode()
    if len(password) > MAX_PASSWORD_BYTES:
        return False
    # Both are always checked, so the time of the answer does not tell which one was wrong.
    is_password_valid = bcrypt.checkpw(
        password, settings.console_password_hash.get_secret_value().encode()
    )
    is_name_valid = secrets.compare_digest(
        login.username.encode(), settings.console_username.encode()
    )
    return is_password_valid and is_name_valid


def create_session_token(settings: ConsoleSettings) -> str:
    """Sign a token that proves a login.

    Args:
        settings: Name of the account and the key for the signature.

    Returns:
        A JWT that is valid for SESSION_SECONDS.
    """
    now = read_epoch_seconds()
    claims = {"sub": settings.console_username, "iat": now, "exp": now + SESSION_SECONDS}
    return jwt.encode(
        claims, settings.console_jwt_secret.get_secret_value(), algorithm=JWT_ALGORITHM
    )


def require_analyst(
    request: Request, settings: Annotated[ConsoleSettings, Depends(get_console_settings)]
) -> int:
    """Let only requests with a valid session cookie through.

    Args:
        request: Current request.
        settings: Name of the account and the key for the signature.

    Returns:
        End of the session in seconds since 1970, for responses that go on for long.

    Raises:
        HTTPException: With status 401 if the cookie is missing, invalid or expired.
    """
    try:
        claims = jwt.decode(
            request.cookies.get(SESSION_COOKIE, ""),
            settings.console_jwt_secret.get_secret_value(),
            algorithms=[JWT_ALGORITHM],
            # After a change of the account name, the old sessions end.
            subject=settings.console_username,
            options={"require": ["sub", "exp"]},
        )
    except jwt.InvalidTokenError as error:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "log in first") from error
    return int(claims["exp"])


# Not async: bcrypt is slow on purpose, so FastAPI runs it in a thread.
@login_router.post(
    "/login",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        status.HTTP_204_NO_CONTENT: {
            "description": "Logged in",
            "headers": {"Set-Cookie": {"description": "Session", "schema": {"type": "string"}}},
        },
        status.HTTP_401_UNAUTHORIZED: {"description": "Wrong name or password"},
    },
)
def log_in(
    login: LoginRequest,
    response: Response,
    settings: Annotated[ConsoleSettings, Depends(get_console_settings)],
) -> None:
    """Start a session.

    Args:
        login: Name and password of the analyst.
        response: Response that gets the session cookie.
        settings: The account.

    Raises:
        HTTPException: With status 401 if the name or the password is wrong.
    """
    if not has_valid_login(login, settings):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "wrong name or password")
    response.set_cookie(
        SESSION_COOKIE,
        create_session_token(settings),
        max_age=SESSION_SECONDS,
        path="/api",
        # Browsers also accept a secure cookie over plain HTTP from this machine.
        secure=True,
        httponly=True,
        samesite="strict",
    )
