"""Integration test: the console container in front of the API container, as a browser uses them.

The session is signed with the key in .env, because the password there exists only as a hash. The
login form itself is tested by `make verify-t35` on kind.
"""

import re
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.data.event_models import DecisionEvent
from fraudstream.settings import ConsoleSettings, Settings
from fraudstream.streaming.topics import DECISIONS
from tests.fixtures.console_login import make_cookies

pytestmark = pytest.mark.integration

CONSOLE = "http://127.0.0.1:8081"
# The API looks for new messages every 0.2 s; a proxy that buffers sends nothing for much longer.
MAX_DELAY_SECONDS = 3
CONNECT_SECONDS = 30


@pytest.fixture
def headers() -> dict[str, str]:
    """Header with a valid session, by hand because httpx keeps secure cookies from plain HTTP."""
    ((name, value),) = make_cookies(ConsoleSettings()).items()
    return {"Cookie": f"{name}={value}"}


@pytest.mark.parametrize("path", ["/", "/queue"])
def test_every_page_answers_with_the_application(path: str) -> None:
    page = httpx.get(CONSOLE + path)

    assert page.status_code == 200
    assert page.headers["cache-control"] == "no-cache"
    (script,) = re.findall(r'src="(/assets/[^"]+\.js)"', page.text)
    asset = httpx.get(CONSOLE + script)
    assert asset.status_code == 200
    assert "immutable" in asset.headers["cache-control"]


def test_missing_asset_is_not_answered_with_a_page() -> None:
    assert httpx.get(f"{CONSOLE}/assets/missing.js").status_code == 404


def test_only_console_routes_reach_the_api(headers: dict[str, str]) -> None:
    login = {"username": "nobody", "password": "wrong"}

    assert httpx.get(f"{CONSOLE}/api/queue").status_code == 401
    assert httpx.post(f"{CONSOLE}/api/login", json=login).status_code == 401
    assert "items" in httpx.get(f"{CONSOLE}/api/queue", headers=headers).json()
    # The API would answer 422. It has no login there, so nginx must not forward the request.
    assert httpx.post(f"{CONSOLE}/score", json={}).status_code == 405


def test_stream_passes_each_decision_on_at_once(headers: dict[str, str]) -> None:
    token = f"test-{uuid4().hex}"
    producer = create_kafka_producer(Settings())

    def send(number: int) -> str:
        # Only on the topic, which nothing but open consoles reads; no table gets a row.
        event = DecisionEvent(
            trans_num=f"{token}-{number}",
            ts=datetime(2019, 1, 1, tzinfo=UTC),
            features={},
            score=0.0,
            decision="approve",
            model_version="1",
            model_role="champion",
        )
        producer.produce(DECISIONS.name, value=event.model_dump_json())
        producer.flush()
        return event.trans_num

    def read_own_events(response: httpx.Response) -> Iterator[str]:
        for line in response.iter_lines():
            if line.startswith("data: ") and token in line:
                yield DecisionEvent.model_validate_json(line.removeprefix("data: ")).trans_num

    with (
        httpx.stream(
            "GET", f"{CONSOLE}/api/stream/decisions", headers=headers, timeout=CONNECT_SECONDS
        ) as response,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        events = read_own_events(response)
        # The stream begins at the end of the topic, some time after the answer has started.
        first = pool.submit(next, events)
        deadline = time.monotonic() + CONNECT_SECONDS
        sent = 0
        while not first.done():
            assert time.monotonic() < deadline, "no event arrived"
            send(sent)
            sent += 1
            time.sleep(0.5)
        first.result()

        # Each is read before the next one is sent, so none can be pushed out by a later one.
        for number in range(sent, sent + 3):
            expected = send(number)
            sent_at = time.monotonic()
            while next(events) != expected:
                pass
            assert time.monotonic() - sent_at < MAX_DELAY_SECONDS
