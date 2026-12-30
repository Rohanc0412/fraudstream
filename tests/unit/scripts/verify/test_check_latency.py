"""Tests for the comparison of steady load tests."""

from pathlib import Path

import pytest

from fraudstream.exceptions import DocumentationError, LoadTestError
from scripts.run_load_test import RESULTS_HEADER
from scripts.verify.check_latency import main, parse_latency

pytestmark = pytest.mark.unit


def make_row(mode: str, p99: str, machine: str = "laptop") -> str:
    """One row of the load test table."""
    cells = ["2026-12-24", mode, "1", "100 per second", "`replay`", "600 s", "1", "100", "18 ms"]
    return f"| {' | '.join([*cells, p99, '2', '0.0 s', machine])} |"


def write_results(folder: Path, *rows: str) -> list[str]:
    """Write a results file and give the arguments that name it."""
    path = folder / "results.md"
    separator = "| --- " * RESULTS_HEADER.strip("|").count("|") + "| --- |"
    path.write_text("\n".join(["# R", RESULTS_HEADER, separator, *rows, "", "End"]), "utf-8")
    return ["--results", str(path)]


@pytest.mark.parametrize(("text", "expected"), [("43 ms", 43), ("7.42 s", 7420)])
def test_parse_latency_gives_milliseconds(text: str, expected: float) -> None:
    assert parse_latency(text) == pytest.approx(expected)


def test_parse_latency_other_text_raises() -> None:
    with pytest.raises(LoadTestError, match="not a latency"):
        parse_latency("fast")


def test_main_latest_run_within_limit_passes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Only the first and the last count, and a capacity run never does.
    rows = [make_row("steady", p99) for p99 in ("40 ms", "90 ms", "48 ms")]

    main(write_results(tmp_path, make_row("capacity", "7.50 s"), *rows))

    assert "limit 48.0 ms" in capsys.readouterr().out


def test_main_latest_run_above_limit_exits(tmp_path: Path) -> None:
    rows = [make_row("steady", p99) for p99 in ("40 ms", "41 ms", "49 ms")]

    with pytest.raises(SystemExit, match="too slow"):
        main(write_results(tmp_path, *rows))


def test_main_new_machine_compares_with_its_own_first_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    old = [make_row("steady", p99) for p99 in ("40 ms", "90 ms")]
    new = [make_row("steady", p99, "more memory") for p99 in ("30 ms", "35 ms")]

    main(write_results(tmp_path, *old, *new))

    assert "limit 36.0 ms" in capsys.readouterr().out


def test_main_new_machine_slower_than_its_first_run_exits(tmp_path: Path) -> None:
    # Within the limit of the old machine, 48 ms, but not of the new one.
    new = [make_row("steady", p99, "more memory") for p99 in ("30 ms", "37 ms")]

    with pytest.raises(SystemExit, match="too slow"):
        main(write_results(tmp_path, make_row("steady", "40 ms"), *new))


@pytest.mark.parametrize(
    "later", [[], [make_row("steady", "41 ms", "desktop")], [make_row("capacity", "7.50 s")]]
)
def test_main_without_comparable_run_raises(tmp_path: Path, later: list[str]) -> None:
    with pytest.raises(LoadTestError, match="no second steady run"):
        main(write_results(tmp_path, make_row("steady", "40 ms"), *later))


def test_main_without_table_raises(tmp_path: Path) -> None:
    path = tmp_path / "results.md"
    path.write_text("# Results\n", encoding="utf-8")

    with pytest.raises(DocumentationError, match="no table"):
        main(["--results", str(path)])
