"""Tests for the results table of the README."""

import pytest

from fraudstream.exceptions import DocumentationError
from scripts.results_table import (
    MEASUREMENTS,
    RESULTS_PATH,
    TABLE_HEADER,
    Measurement,
    build_table,
    read_measurement,
    replace_table,
)

pytestmark = pytest.mark.unit

RESULTS = """## Load test

| Date | Mode | p99 |
| --- | --- | --- |
| 1 May | steady | **43 ms** |
| 2 May | steady | 30 ms |

## Other

| Date | Mode | p99 |
| --- | --- | --- |
| 1 May | steady | 99 ms |
"""


def make_measurement(**row: str) -> Measurement:
    """Name the p99 of a row of RESULTS."""
    return Measurement("Latency", "load-test", row, "p99")


def test_read_measurement_uses_only_its_section_and_drops_bold() -> None:
    assert read_measurement(RESULTS, make_measurement(Date="1 May")) == ("Load test", "43 ms")


@pytest.mark.parametrize("row", [{"Mode": "steady"}, {"Date": "3 May"}, {"Machine": "laptop"}])
def test_read_measurement_not_exactly_one_row_raises(row: dict[str, str]) -> None:
    with pytest.raises(DocumentationError, match="rows instead of 1 for 'Latency'"):
        read_measurement(RESULTS, make_measurement(**row))


def test_build_table_finds_every_measurement_in_the_real_results() -> None:
    rows = build_table(RESULTS_PATH.read_text(encoding="utf-8"))

    assert len(rows) == len(MEASUREMENTS)
    assert any("| 43 ms | [Load test](docs/results.md#load-test) |" in row for row in rows)


def test_replace_table_changes_only_the_rows() -> None:
    readme = f"Before\n\n{TABLE_HEADER}\n| --- | --- | --- |\n| old | 1 | x |\n\nAfter\n"

    replaced = replace_table(readme, ["| new | 2 | y |", "| newer | 3 | z |"])

    assert replaced == readme.replace("| old | 1 | x |", "| new | 2 | y |\n| newer | 3 | z |")
    assert replace_table(replaced, ["| old | 1 | x |"]) == readme


def test_replace_table_without_table_raises() -> None:
    with pytest.raises(DocumentationError, match="no table"):
        replace_table("# Empty\n", [])
