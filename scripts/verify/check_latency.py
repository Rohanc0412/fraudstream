"""Fail if the scorer has become slower than its reference load test in docs/results.md.

It measures nothing. It compares two rows of the load test table: the latest one of the mode steady,
and the first one with the same setup and machine, which is the reference. After a change of the
machine, such as its memory for containers, the next run is therefore the new reference. Run
`make load-test MODE=steady` first; it adds a row. The limit is load_test.max_p99_increase in
config/monitoring.yaml.

Usage: uv run python -m scripts.verify.check_latency [--results PATH]
"""

import argparse
import re
import sys
from collections.abc import Sequence
from pathlib import Path

from fraudstream.exceptions import LoadTestError
from scripts.run_load_test import RESULTS_HEADER, RESULTS_PATH, STEADY, load_config

# Rows that differ in one of these cannot be compared.
SETUP_COLUMNS = ("Mode", "Scorers", "Load", "Data", "Duration", "Machine")
MILLISECONDS_PER_UNIT = {"ms": 1.0, "s": 1000.0}


def split_cells(line: str) -> list[str]:
    """Split a line of a Markdown table.

    Args:
        line: The line, with a bar at both ends.

    Returns:
        The text of each cell.
    """
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def read_steady_rows(path: Path) -> list[dict[str, str]]:
    """Read the steady runs from the load test table.

    Args:
        path: Markdown file with a table that starts with RESULTS_HEADER.

    Returns:
        One dictionary per row, from column name to text, oldest first.

    Raises:
        LoadTestError: If the file has no such table.
    """
    lines = path.read_text(encoding="utf-8").splitlines()
    if RESULTS_HEADER not in lines:
        raise LoadTestError(f"{path} has no table with the columns of the load test")
    columns = split_cells(RESULTS_HEADER)
    rows = []
    # The line after the header only separates it from the rows.
    for line in lines[lines.index(RESULTS_HEADER) + 2 :]:
        if not line.startswith("|"):
            break
        rows.append(dict(zip(columns, split_cells(line), strict=True)))
    return [row for row in rows if row["Mode"] == STEADY]


def parse_latency(text: str) -> float:
    """Read a latency that the load test has written.

    Args:
        text: Such as ``43 ms`` or ``7.42 s``.

    Returns:
        Milliseconds.

    Raises:
        LoadTestError: If the text has another form.
    """
    match = re.fullmatch(r"([\d.]+) (ms|s)", text)
    if match is None:
        raise LoadTestError(f"{text!r} is not a latency")
    return float(match[1]) * MILLISECONDS_PER_UNIT[match[2]]


def compare_latency(rows: Sequence[dict[str, str]], max_increase: float) -> tuple[bool, str]:
    """Compare the latest steady run with the first one of the same setup and machine.

    Args:
        rows: Output of read_steady_rows.
        max_increase: Largest allowed increase of the p99, as a share of the first one.

    Returns:
        Whether the p99 is within the limit, and a sentence with the numbers.

    Raises:
        LoadTestError: If the latest run is the only one with its setup and machine.
    """
    comparable = [row for row in rows if all(row[name] == rows[-1][name] for name in SETUP_COLUMNS)]
    if len(comparable) < 2:
        raise LoadTestError(
            "there is no second steady run with the setup and machine of the latest one; "
            "run make load-test MODE=steady"
        )
    first, latest = comparable[0], comparable[-1]
    limit = parse_latency(first["p99 latency"]) * (1 + max_increase)
    return parse_latency(latest["p99 latency"]) <= limit, (
        f"p99 {latest['p99 latency']} on {latest['Date']}, {first['p99 latency']} on "
        f"{first['Date']}, limit {limit:.1f} ms"
    )


def main(arguments: Sequence[str] | None = None) -> None:
    """Compare the rows and exit with 1 if the scorer has become too slow.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Compare the steady load tests in the docs.")
    parser.add_argument("--results", type=Path, default=RESULTS_PATH, help="Markdown file")
    options = parser.parse_args(arguments)
    is_within_limit, summary = compare_latency(
        read_steady_rows(options.results), load_config().max_p99_increase
    )
    print(summary)
    if not is_within_limit:
        sys.exit("the scorer has become too slow")


if __name__ == "__main__":
    main()
