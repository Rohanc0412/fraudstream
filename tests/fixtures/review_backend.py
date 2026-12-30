"""Give the browser test of the review flow a scorer, an API and a replay of its own.

frontend/e2e/reviewBackend.ts starts this program and talks to it over stdin and stdout, one line
each way. The first line out has the login, made for this run. Then the line ``replay`` sends one
day of the fixture and ``labels`` lists the labels table. The end of stdin stops the program, which
then deletes everything it made. It also ends if the browser test is killed, whereas a signal would
give a process on Windows no time to clean up.

Usage: python -m tests.fixtures.review_backend --port PORT (needs make up)
"""

import argparse
import json
import secrets
import sys
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, redirect_stdout
from datetime import date, timedelta
from uuid import uuid4

import pandas as pd

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.data.ingest import pseudonymize_transactions, read_transactions
from fraudstream.settings import Settings
from fraudstream.streaming.topics import DECISIONS, TRANSACTIONS
from fraudstream.streaming.transaction_replayer import (
    assign_new_ids,
    build_events,
    publish_events,
    select_period,
)
from tests.fixtures.console_login import USERNAME, make_console_settings
from tests.fixtures.generate_sparkov_fixture import FIXTURE_PATH
from tests.fixtures.isolated_api import make_app, serve
from tests.fixtures.isolated_scorer import (
    Scorer,
    create_schema,
    register_small_model,
    start_scorer,
)

REPLAY_DAY = date(2019, 1, 14)
# One simulated hour per second: the replay of the day is still running when the feed has connected.
REPLAY_SPEED = 3_600

# The login, and the function behind each request.
type Backend = tuple[dict[str, str], dict[str, Callable[[], object]]]


def replay(scorer: Scorer, transactions: pd.DataFrame) -> int:
    """Send the transactions and wait until each has a decision; returns their number."""
    producer = create_kafka_producer(scorer.settings)
    topic = scorer.topic(TRANSACTIONS)
    sent_count = publish_events(build_events(transactions), producer, topic, REPLAY_SPEED)
    scorer.wait_until_idle()
    return sent_count


def read_labels(settings: Settings) -> list[dict[str, object]]:
    """Read the whole labels table of the run."""
    with create_postgres_connection(settings) as connection:
        rows = connection.execute("SELECT trans_num, is_fraud, source FROM labels").fetchall()
    return [
        {"trans_num": trans_num, "is_fraud": is_fraud, "source": source}
        for trans_num, is_fraud, source in rows
    ]


@contextmanager
def run_backend(port: int) -> Iterator[Backend]:
    """Start everything; yields the login and what can be asked for."""
    clean = pseudonymize_transactions(read_transactions(FIXTURE_PATH), secrets.token_hex())
    day = select_period(clean, REPLAY_DAY, REPLAY_DAY + timedelta(days=1))
    transactions = assign_new_ids(day, uuid4().hex)
    password = secrets.token_urlsafe()
    with (
        register_small_model(clean) as model_name,
        create_schema(Settings()) as settings,
        start_scorer(transactions, model_name, settings) as scorer,
    ):
        topic = scorer.topic(DECISIONS).name
        app = make_app(settings, model_name, topic, make_console_settings(password))
        with app.state.console.redis_client, serve(app, port):
            yield (
                {"username": USERNAME, "password": password},
                {
                    "replay": lambda: replay(scorer, transactions),
                    "labels": lambda: read_labels(settings),
                },
            )


def answer_requests(backend: AbstractContextManager[Backend]) -> None:
    """Start a backend and answer the browser test until it closes stdin."""
    answers = sys.stdout

    def answer(value: object) -> None:
        print(json.dumps(value), file=answers, flush=True)

    # MLflow and uvicorn print to stdout too, which is only for answers.
    with redirect_stdout(sys.stderr), backend as (login, requests):
        answer(login)
        for line in sys.stdin:
            answer(requests[line.strip()]())


def main() -> None:
    """Read the port and answer the browser test."""
    parser = argparse.ArgumentParser(description="Backend of the review flow's browser test.")
    parser.add_argument("--port", type=int, required=True)
    answer_requests(run_backend(parser.parse_args().port))


if __name__ == "__main__":
    main()
