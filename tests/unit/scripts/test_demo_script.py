"""Tests for the step table of the demo guide."""

import json
import re
from pathlib import Path

import pytest

from fraudstream.exceptions import DemoError
from scripts.demo_script import TABLE_HEADER, format_block, load_step_texts
from scripts.demo_steps import Demo
from scripts.prometheus_queries import DASHBOARD_PATH

pytestmark = pytest.mark.unit


def write_guide(folder: Path, *rows: str) -> Path:
    """Write a guide with a table and some text after it."""
    path = folder / "guide.md"
    lines = [
        "# Guide",
        "",
        TABLE_HEADER,
        "| --- | --- |",
        *rows,
        "",
        "| not | a | step | at | all | |",
    ]
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def test_load_step_texts_reads_rows_until_table_ends(tmp_path: Path) -> None:
    path = write_guide(tmp_path, "| 1 | One | 5 s | a | b | c |", "| 2 | Two | 1 min | d | e | f |")

    texts = load_step_texts(path)

    assert texts == [(1, "One", "5 s", "a", "b", "c"), (2, "Two", "1 min", "d", "e", "f")]


@pytest.mark.parametrize(
    ("row", "message"),
    [
        ("| 2 | One | 5 s | a | b | c |", "the number 1"),
        ("| 1 | One | 5 s | a | b |", "6 cells"),
        ("| 1 | One | 5 s | a |  | c |", "filled cells"),
    ],
)
def test_load_step_texts_invalid_row_raises(tmp_path: Path, row: str, message: str) -> None:
    with pytest.raises(DemoError, match=message):
        load_step_texts(write_guide(tmp_path, row))


def test_load_step_texts_without_table_raises(tmp_path: Path) -> None:
    path = tmp_path / "guide.md"
    path.write_text("# Guide\n", encoding="utf-8")

    with pytest.raises(DemoError, match="no table"):
        load_step_texts(path)


def test_format_block_has_every_text(tmp_path: Path) -> None:
    (text,) = load_step_texts(write_guide(tmp_path, "| 1 | One | 5 s | before | panel | words |"))

    block = format_block(text, 9)

    assert all(part in block for part in ("1/9", "One", "5 s", "before", "panel", "words"))


def test_guide_has_one_row_per_step_of_the_demo() -> None:
    steps = Demo.steps(Demo.__new__(Demo))

    assert len(load_step_texts()) == len(steps)


def test_guide_names_only_panels_of_the_dashboard() -> None:
    panels = {p["title"] for p in json.loads(DASHBOARD_PATH.read_text(encoding="utf-8"))["panels"]}

    for text in load_step_texts():
        found = re.search(r"Grafana: ([^.]+)", text.where_to_point)
        if found is not None:
            named = re.split(r", next to | and |, ", found[1])
            assert set(named) <= panels, text.number
