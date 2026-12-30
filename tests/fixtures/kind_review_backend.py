"""Let the browser test of the review flow use the console in the kind cluster.

It answers the same requests as review_backend.py, but the scorer, the API and the replay are those
of the cluster. The password behind the hash in .env is unknown, so the cluster gets another one
for the length of the test. If the program is killed, `make kind-up` brings the old one back.

Usage: python -m tests.fixtures.kind_review_backend (needs make kind-up)
"""

import base64
import json
import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

from fraudstream.data.ingest import pseudonymize_transactions, read_transactions
from fraudstream.streaming.transaction_replayer import assign_new_ids
from scripts.kind_up import ROLLOUT_TIMEOUT, kubectl, restart
from tests.fixtures.console_login import make_console_settings
from tests.fixtures.generate_sparkov_fixture import FIXTURE_PATH
from tests.fixtures.isolated_scorer import wait_until
from tests.fixtures.kind_replay import (
    clean_up_replay,
    match_run,
    query_postgres,
    replay_day,
    select_replayed,
)
from tests.fixtures.review_backend import Backend, answer_requests

API = "deployment.apps/fraudstream-api"
API_PODS = "app.kubernetes.io/name=api"


def restart_api() -> None:
    """Start the API again, which reads its login only at the start."""
    old_pods = kubectl("get", "pods", f"--selector={API_PODS}", "--output=name").split()
    restart({API})
    kubectl("rollout", "status", API, ROLLOUT_TIMEOUT)
    # Until they are gone, they may still answer, with the old login.
    kubectl("wait", "--for=delete", *old_pods, ROLLOUT_TIMEOUT)


@contextmanager
def replace_login() -> Iterator[dict[str, str]]:
    """Give the console of the cluster a login of its own; yields name and password."""
    secret = json.loads(kubectl("get", "secret", "fraudstream-console", "--output=json"))
    # A Secret with the version it was read with could not be put back later.
    for field in ("resourceVersion", "uid", "creationTimestamp"):
        del secret["metadata"][field]
    password = secrets.token_urlsafe()
    login = make_console_settings(password)
    values = {
        "CONSOLE_USERNAME": login.console_username,
        "CONSOLE_PASSWORD_HASH": login.console_password_hash.get_secret_value(),
        "CONSOLE_JWT_SECRET": login.console_jwt_secret.get_secret_value(),
    }
    data = {name: base64.b64encode(value.encode()).decode() for name, value in values.items()}
    try:
        kubectl("replace", "--filename=-", stdin=json.dumps(secret | {"data": data}))
        restart_api()
        yield {"username": login.console_username, "password": password}
    finally:
        kubectl("replace", "--filename=-", stdin=json.dumps(secret))
        restart_api()


@contextmanager
def use_cluster() -> Iterator[Backend]:
    """Prepare the cluster; yields the login and what can be asked for."""
    # The test judges the newest open case, which must be one of its own.
    if query_postgres("SELECT count(*) FROM decisions") != "0":
        raise RuntimeError("the cluster has decisions of other replays, which the test could judge")
    clean = pseudonymize_transactions(read_transactions(FIXTURE_PATH), secrets.token_hex())
    transactions = assign_new_ids(clean, uuid4().hex)
    is_own = match_run(transactions)

    def replay() -> int:
        replay_day(transactions)
        count = len(select_replayed(transactions))
        stored = f"SELECT count(*) FROM decisions WHERE {is_own}"  # noqa: S608
        wait_until(lambda: int(query_postgres(stored)) >= count, "decision for each")
        return count

    def read_labels() -> object:
        # The replayer stores chargebacks, which the test did not make.
        rows = query_postgres(
            "SELECT coalesce(json_agg(json_build_object('trans_num', trans_num, 'is_fraud', "  # noqa: S608
            f"is_fraud, 'source', source)), '[]') FROM labels WHERE source = 'analyst' AND {is_own}"
        )
        return json.loads(rows)

    with replace_login() as login, clean_up_replay(transactions):
        yield login, {"replay": replay, "labels": read_labels}


if __name__ == "__main__":
    answer_requests(use_cluster())
