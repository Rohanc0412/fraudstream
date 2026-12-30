"""Tests for the check of the code tour and the interview guide."""

import pytest

from scripts.scorer_group import REPO_ROOT
from scripts.verify.check_code_tour import (
    TOUR_HEADER,
    find_file,
    find_guide_problems,
    find_tour_problems,
    has_name,
    main,
)

pytestmark = pytest.mark.unit


def make_tour(file: str, function: str) -> str:
    """One code tour with one row."""
    return f"{TOUR_HEADER}\n| --- | --- | --- | --- |\n| Clock | {file} | {function} | How |\n"


def test_main_real_pages_pass() -> None:
    assert main() == 0


@pytest.mark.parametrize("path", ["sim_clock.py", "src/fraudstream/sim_clock.py", "Makefile"])
def test_find_file_accepts_paths_from_root_and_package(path: str) -> None:
    assert find_file(path) is not None


def test_find_file_folder_or_unknown_path_is_none() -> None:
    assert find_file("scripts") is None
    assert find_file("gone.py") is None


@pytest.mark.parametrize(
    ("path", "name", "expected"),
    [
        ("src/fraudstream/sim_clock.py", "SimClock.advance", True),
        ("src/fraudstream/sim_clock.py", "SimClock.rewind", False),
        ("tests/unit/test_sim_clock.py", "test_advance_*", True),
        ("tests/unit/test_sim_clock.py", "test_rewind_*", False),
        ("Makefile", "docs-check", True),
        ("Makefile", "no-such-target", False),
    ],
)
def test_has_name(path: str, name: str, expected: bool) -> None:
    assert has_name(REPO_ROOT / path, name) is expected


def test_find_tour_problems_correct_row_gives_none() -> None:
    assert find_tour_problems(make_tour("`sim_clock.py`", "`SimClock`, `SimClock.advance`")) == []


@pytest.mark.parametrize(
    ("file", "function", "problem"),
    [
        ("`gone.py`", "`SimClock`", "Clock: `gone.py` does not exist"),
        ("sim_clock.py", "`SimClock`", "Clock: sim_clock.py does not exist"),
        ("`sim_clock.py`", "whole file", "Clock: the row names no function"),
        ("`sim_clock.py`", "`Watch`", "Clock: `sim_clock.py` has no Watch"),
    ],
)
def test_find_tour_problems_wrong_row_is_reported(file: str, function: str, problem: str) -> None:
    assert find_tour_problems(make_tour(file, function)) == [problem]


def test_find_guide_problems_reports_files_tests_and_topics() -> None:
    guide = """## Deep dives

### Clock

See `src/fraudstream/sim_clock.py`, `tests/unit/gone.py` and
`tests/unit/test_sim_clock.py::test_gone`.

### Watch

## Likely questions

### Not a deep dive
"""

    assert find_guide_problems(guide, make_tour("`sim_clock.py`", "`SimClock`")) == [
        "tests/unit/gone.py does not exist",
        "tests/unit/test_sim_clock.py has no test_gone",
        "Watch is not in the code tour",
    ]
