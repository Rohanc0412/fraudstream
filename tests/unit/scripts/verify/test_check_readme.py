"""Tests for the check of the README."""

from pathlib import Path

import pytest

from fraudstream.exceptions import DocumentationError
from scripts.results_table import README_PATH, RESULTS_PATH
from scripts.scorer_group import REPO_ROOT
from scripts.verify.check_readme import (
    HEADLINE_HEADER,
    find_broken_links,
    find_problems,
    find_unknown_targets,
    find_unmeasured_headlines,
    main,
)

pytestmark = pytest.mark.unit

MAKEFILE = (
    "MODE := x\nup: ## Start\n\tdocker\ndata/raw data/baf:\n\tget\ntrain train-smoke: key := 1\n"
)
RESULTS = "## Load test\n\nThe p99 is 43 ms.\n\n## Other\n\nIt is 7 ms.\n"


def make_headline(headline: str, link: str = "[Load test](docs/results.md#load-test)") -> str:
    """One headline table with one row."""
    return f"{HEADLINE_HEADER}\n| --- | --- | --- |\n| {headline} | Meaning | {link} |\n"


def test_main_real_readme_passes() -> None:
    assert main() == 0


def test_find_unknown_targets_reports_only_missing_rules() -> None:
    readme = "`make up && make train-smoke` and `make fly`"

    assert find_unknown_targets(readme, MAKEFILE) == ["make fly is not in the Makefile"]


def test_find_unknown_targets_variable_is_not_a_target() -> None:
    assert find_unknown_targets("`make mode`", "mode := x\n") == [
        "make mode is not in the Makefile"
    ]


def test_find_broken_links_reports_missing_files_and_unlinked_pages(tmp_path: Path) -> None:
    (tmp_path / "docs").mkdir()
    for name in ("api.md", "results.md"):
        (tmp_path / "docs" / name).touch()
    readme = (
        "[a](docs/api.md#x) [b](docs/gone.md) ![c](docs/no.gif) [d](https://a.test/x) [e](#top)"
    )

    assert find_broken_links(readme, tmp_path) == [
        "docs/gone.md is linked but does not exist",
        "docs/no.gif is linked but does not exist",
        "docs/results.md is not linked",
    ]


def test_find_unmeasured_headlines_looks_only_in_the_linked_section() -> None:
    assert find_unmeasured_headlines(make_headline("**43 ms**"), RESULTS) == []
    assert find_unmeasured_headlines(make_headline("**7 ms**"), RESULTS) == [
        "headline number 7 is not in docs/results.md#load-test"
    ]


@pytest.mark.parametrize(
    "table", [make_headline("fast"), make_headline("43 ms", "[Results](docs/results.md)")]
)
def test_find_unmeasured_headlines_without_number_or_section_raises(table: str) -> None:
    with pytest.raises(DocumentationError, match="needs a number and a link"):
        find_unmeasured_headlines(table, RESULTS)


def test_find_problems_changed_result_is_reported() -> None:
    readme = README_PATH.read_text(encoding="utf-8")
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    results = RESULTS_PATH.read_text(encoding="utf-8").replace(
        "| 0.903 | 0.982 |", "| 0.9 | 0.982 |"
    )

    problems = find_problems(readme, results, makefile, REPO_ROOT)

    assert problems == ["the results table differs from docs/results.md, run make results-table"]
