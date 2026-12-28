"""Tests for the results table of the demo."""

from datetime import date
from pathlib import Path

import pytest

from fraudstream.exceptions import DemoError
from scripts.demo_results import TABLE_HEADER, DemoResult, write_result
from scripts.run_load_test import RESULTS_PATH

pytestmark = pytest.mark.unit

RESULT = DemoResult(27.04, 6.26, 2, 0.98, 0.021, 0.9, "decline_rate")


def test_write_result_replaces_only_the_row_of_its_mode(tmp_path: Path) -> None:
    path = tmp_path / "results.md"
    path.write_text(
        f"# Results\n\n{TABLE_HEADER}\n| --- |\n| `fast` | old |\n| `full` | kept |\n\nAfter\n",
        encoding="utf-8",
    )

    write_result(path, "fast", date(2026, 12, 26), RESULT, 12.34, "a machine")

    assert path.read_text(encoding="utf-8").splitlines()[4:] == [
        "| `fast` | 2026-12-26 | 27.0 days | 6.3 min | 2 | 0.98 | 0.02 | 0.90 | `decline_rate` "
        "| 12.3 min | a machine |",
        "| `full` | kept |",
        "",
        "After",
    ]


def test_write_result_without_table_raises(tmp_path: Path) -> None:
    path = tmp_path / "results.md"
    path.write_text("# Results\n", encoding="utf-8")

    with pytest.raises(DemoError, match="no table"):
        write_result(path, "fast", date(2026, 12, 26), RESULT, 1.0, "a machine")


def test_results_page_has_the_table() -> None:
    assert TABLE_HEADER in RESULTS_PATH.read_text(encoding="utf-8").splitlines()
