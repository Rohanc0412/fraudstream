"""Replay one day of the fixture in the kind cluster, through its real topics and tables.

Cards and transaction numbers are new in each run, and the rows of the run are deleted at the end.
"""

import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pandas as pd

from scripts.kind_up import FIXTURE_REPLAY, kubectl, run_jobs

# The arguments of the Job fraudstream-fixture-replay name the same day. It has fraud to review.
DAY = "2019-02-22"
# The replayer needs rows in every split of the profile. The day after DAY shows that --end works.
OTHER_DAYS = ("2019-01-01", "2019-01-31", "2019-02-10", "2019-02-23")
FIXTURE_CONFIG_MAP = "fraudstream-fixture-replay"


def query_postgres(statement: str) -> str:
    """Run SQL in the Postgres pod and return the plain result."""
    psql = 'psql --username="$POSTGRES_USER" --dbname=fraud --no-align --tuples-only --quiet'
    return kubectl(
        "exec", "--stdin", "fraudstream-postgres-0", "--", "sh", "-c", psql, stdin=statement
    ).strip()


def match_run(transactions: pd.DataFrame) -> str:
    """SQL condition for the rows of one run; every number starts with the token of its run."""
    return f"trans_num LIKE '{transactions['trans_num'].iloc[0].split('-')[0]}-%'"


def select_replayed(transactions: pd.DataFrame) -> pd.DataFrame:
    """The transactions that the Job sends."""
    return transactions[transactions["ts"].dt.strftime("%Y-%m-%d") == DAY]


@contextmanager
def clean_up_replay(transactions: pd.DataFrame) -> Iterator[None]:
    """Delete the Job, its input and the rows of the run when the block ends."""
    try:
        yield
    finally:
        kubectl("delete", "job,configmap", FIXTURE_CONFIG_MAP, "--ignore-not-found")
        for table in ("decisions", "labels"):
            query_postgres(f"DELETE FROM {table} WHERE {match_run(transactions)}")  # noqa: S608


def replay_day(transactions: pd.DataFrame) -> None:
    """Send the transactions of DAY with the replay Job and wait until it is done."""
    days = transactions["ts"].dt.strftime("%Y-%m-%d")
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "transactions.parquet"
        transactions[days.isin([DAY, *OTHER_DAYS])].to_parquet(path, index=False)
        kubectl("delete", "configmap", FIXTURE_CONFIG_MAP, "--ignore-not-found")
        kubectl("create", "configmap", FIXTURE_CONFIG_MAP, f"--from-file={path}")
    run_jobs(FIXTURE_REPLAY)
