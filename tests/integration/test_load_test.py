"""Integration test: a 1-minute load test of the real scorer in each mode, with the test fixture.

It needs `make up`, `make scorer` and Prometheus, because the script measures the deployed scorer.
The row goes to a copy of docs/results.md, so that a check never changes the docs.
"""

import re
import shutil
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.settings import Settings
from scripts import run_load_test
from scripts.run_load_test import RESULTS_HEADER, RESULTS_PATH, load_config
from tests.fixtures.isolated_scorer import run_docker

pytestmark = pytest.mark.integration

CONFIG = load_config()
LATENCY = r"\d+ ms|\d+\.\d\d s"


def count_test_rows() -> int:
    """Count the decisions of load tests in the real table."""
    with create_postgres_connection(Settings()) as connection:
        row = connection.execute(
            "SELECT count(*) FROM decisions WHERE starts_with(trans_num, 'load-')"
        ).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.parametrize(
    ("mode", "scorers", "load"),
    [
        ("capacity", 1, f"{CONFIG.max_lag} waiting"),
        ("steady", 1, f"{CONFIG.steady_rate} per second"),
        ("scale-out", CONFIG.scale_out_scorers, f"{CONFIG.max_lag} waiting"),
    ],
)
def test_short_run_on_fixture_appends_row_and_leaves_no_decisions(
    clean: pd.DataFrame, tmp_path: Path, mode: str, scorers: int, load: str
) -> None:
    source, results = tmp_path / "transactions.parquet", tmp_path / "results.md"
    clean.to_parquet(source, index=False)
    shutil.copyfile(RESULTS_PATH, results)
    old_lines = results.read_text(encoding="utf-8").splitlines()

    # Raises if the lag is not below 100 within 60 s after the replay.
    run_load_test.main(
        [
            *("--mode", mode, "--duration", "60s", "--profile", "fixture"),
            *("--input", str(source), "--results", str(results)),
        ]
    )

    new_lines = results.read_text(encoding="utf-8").splitlines()
    (row,) = [line for line in new_lines if line not in old_lines]
    assert [line for line in new_lines if line != row] == old_lines
    cells = [cell.strip() for cell in row.strip("|").split("|")]
    assert len(cells) == RESULTS_HEADER.strip("|").count("|") + 1
    day, *setup, data, duration, version, rate, p50, p99, peak_lag, recovery, machine = cells
    assert date.fromisoformat(day) <= date.today()
    assert setup == [mode, str(scorers), load]
    assert (data, duration) == ("`fixture`, `replay`", "60 s")
    assert version.isdigit()
    assert int(rate) > 0
    assert re.fullmatch(LATENCY, p50)
    assert re.fullmatch(LATENCY, p99)
    if mode != "steady":
        # Every scrape sees at most the limit, plus messages that were waiting before.
        assert 0 < int(peak_lag) <= CONFIG.max_lag + CONFIG.settled_lag
    assert float(recovery.removesuffix(" s")) <= CONFIG.settle_seconds
    assert re.search(r"\d+ threads, [\d.]+ GiB for containers", machine)
    assert count_test_rows() == 0
    assert len(run_docker("compose", "ps", "--quiet", "scorer").split()) == 1
