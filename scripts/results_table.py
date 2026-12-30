"""Write the results table of README.md from the measurements in docs/results.md.

docs/results.md is the only place where numbers are typed. MEASUREMENTS names the cells that the
README shows, so a new measurement reaches the README with `make results-table`.
scripts/verify/check_readme.py fails if the two files differ.

Usage: uv run python -m scripts.results_table
"""

from collections.abc import Mapping
from typing import NamedTuple

from fraudstream.exceptions import DocumentationError
from scripts.markdown_tables import find_tables, read_section, read_table, split_cells
from scripts.scorer_group import REPO_ROOT

README_PATH = REPO_ROOT / "README.md"
RESULTS_PATH = REPO_ROOT / "docs" / "results.md"
TABLE_HEADER = "| Measurement | Result | Measured in |"


class Measurement(NamedTuple):
    """One row of the README table, and the cell of docs/results.md behind it.

    Attributes:
        label: What was measured, for a reader who does not know the project.
        anchor: Section of docs/results.md.
        row: Cells that identify the row, from column name to text.
        column: Column with the value.
    """

    label: str
    anchor: str
    row: Mapping[str, str]
    column: str


FIRST_LOAD_TEST = {"Date": "2026-12-24"}
MEASUREMENTS = (
    Measurement(
        "PR-AUC on 3 unseen months, baseline without card history",
        "training-pipeline",
        {"Measurement": "PR-AUC on `holdout`"},
        "Baseline",
    ),
    Measurement(
        "The same, tuned model with card-history features",
        "training-pipeline",
        {"Measurement": "PR-AUC on `holdout`"},
        "Tuned model",
    ),
    Measurement(
        "Fraud caught when 1% of legitimate transactions are flagged",
        "training-pipeline",
        {"Tuned model on `holdout`": "Recall at 1% FPR"},
        "Value",
    ),
    Measurement(
        "Legitimate transactions declined at the chosen threshold",
        "training-pipeline",
        {"Tuned model on `holdout`": "False decline rate at the decline threshold"},
        "Value",
    ),
    Measurement(
        "Feature values that are equal in training and serving",
        "feature-parity",
        {"Features": "All 75,000 values"},
        "Share matching",
    ),
    Measurement(
        "Median latency at 100 events per second",
        "load-test",
        FIRST_LOAD_TEST | {"Mode": "steady"},
        "p50 latency",
    ),
    Measurement(
        "p99 latency at 100 events per second",
        "load-test",
        FIRST_LOAD_TEST | {"Mode": "steady"},
        "p99 latency",
    ),
    Measurement(
        "Events per second, one scorer",
        "load-test",
        FIRST_LOAD_TEST | {"Mode": "capacity"},
        "Events/s",
    ),
    Measurement(
        "Events per second, three scorers",
        "load-test",
        FIRST_LOAD_TEST | {"Mode": "scale-out"},
        "Events/s",
    ),
    Measurement(
        "Retrainings fired by 152 days of clean data",
        "clean-data",
        {"Period": "2020-07-02 to 2020-11-30"},
        "Triggers",
    ),
    Measurement(
        "Fraud caught before a new fraud tactic, as a share",
        "scripted-demo",
        {"Mode": "`full`"},
        "Capture before",
    ),
    Measurement(
        "Lowest share caught after the tactic starts",
        "scripted-demo",
        {"Mode": "`full`"},
        "Lowest capture",
    ),
    Measurement(
        "Share caught by the automatically retrained model",
        "scripted-demo",
        {"Mode": "`full`"},
        "Capture after",
    ),
    Measurement(
        "Failed health check to rollback of a bad model",
        "rollback",
        {"Measurement": "From the failed check to the row `rolled_back`"},
        "Bad challenger",
    ),
)


def read_measurement(results: str, measurement: Measurement) -> tuple[str, str]:
    """Find the value of a measurement.

    Args:
        results: Text of docs/results.md.
        measurement: Section, row and column to look up.

    Returns:
        The heading of the section, and the cell without bold marks.

    Raises:
        DocumentationError: If not exactly one row of the section matches.
    """
    heading, section = read_section(results, measurement.anchor)
    needed = {*measurement.row, measurement.column}
    found = [
        row[measurement.column]
        for header in find_tables(section)
        if needed <= set(split_cells(header))
        for row in read_table(section, header)
        if measurement.row.items() <= row.items()
    ]
    if len(found) != 1:
        raise DocumentationError(
            f"{len(found)} rows instead of 1 for {measurement.label!r} in #{measurement.anchor}"
        )
    return heading, found[0].replace("**", "")


def build_table(results: str) -> list[str]:
    """Build the rows of the README table.

    Args:
        results: Text of docs/results.md.

    Returns:
        One line of Markdown per measurement.
    """
    lines = []
    for measurement in MEASUREMENTS:
        heading, value = read_measurement(results, measurement)
        link = f"[{heading}](docs/results.md#{measurement.anchor})"
        lines.append(f"| {measurement.label} | {value} | {link} |")
    return lines


def replace_table(readme: str, rows: list[str]) -> str:
    """Put new rows into the results table.

    Args:
        readme: Text of README.md.
        rows: Output of build_table.

    Returns:
        The text with the new rows.

    Raises:
        DocumentationError: If the README has no results table.
    """
    lines = readme.splitlines()
    if TABLE_HEADER not in lines:
        raise DocumentationError(f"README.md has no table with the header {TABLE_HEADER}")
    first = end = lines.index(TABLE_HEADER) + 2
    while end < len(lines) and lines[end].startswith("|"):
        end += 1
    lines[first:end] = rows
    return "\n".join(lines) + "\n"


def main() -> None:
    """Rewrite the results table of README.md."""
    rows = build_table(RESULTS_PATH.read_text(encoding="utf-8"))
    readme = replace_table(README_PATH.read_text(encoding="utf-8"), rows)
    README_PATH.write_text(readme, encoding="utf-8", newline="\n")
    print(f"wrote {len(rows)} rows to README.md")


if __name__ == "__main__":
    main()
