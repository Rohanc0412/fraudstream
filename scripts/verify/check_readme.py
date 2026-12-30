"""Fail when README.md names something that does not exist, or a number that was not measured.

It checks that every make target and every linked file exists, that every page of the docs is
linked, that the results table equals the output of scripts/results_table.py, and that the headline
numbers are in the section of docs/results.md that they link to.

Usage: uv run python -m scripts.verify.check_readme
"""

import re
import sys
from pathlib import Path

from fraudstream.exceptions import DocumentationError
from scripts.markdown_tables import find_tables, read_section, read_table
from scripts.results_table import README_PATH, RESULTS_PATH, TABLE_HEADER, build_table
from scripts.scorer_group import REPO_ROOT

HEADLINE_HEADER = "| Headline | What it means | Measured in |"
MAKE_COMMAND = re.compile(r"\bmake ([a-z][a-z0-9-]*)")
MAKE_RULE = re.compile(r"^([a-z0-9/ -]+):(?!=)", re.MULTILINE)
LINK = re.compile(r"\]\(([^)#\s]*)(?:#([^)\s]+))?\)")
NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")


def find_unknown_targets(readme: str, makefile: str) -> list[str]:
    """Find make commands without a rule.

    Args:
        readme: Text of README.md.
        makefile: Text of the Makefile.

    Returns:
        One description per target.
    """
    known = {name for rule in MAKE_RULE.findall(makefile) for name in rule.split()}
    used = set(MAKE_COMMAND.findall(readme))
    return [f"make {target} is not in the Makefile" for target in sorted(used - known)]


def find_broken_links(readme: str, root: Path) -> list[str]:
    """Find links to missing files, and pages of the docs that nothing links to.

    Args:
        readme: Text of README.md.
        root: Folder that the links start from.

    Returns:
        One description per file.
    """
    targets = {path for path, _anchor in LINK.findall(readme) if path and "://" not in path}
    pages = {f"docs/{page.name}" for page in (root / "docs").glob("*.md")}
    return [
        *(
            f"{path} is linked but does not exist"
            for path in sorted(targets)
            if is_missing(root, path)
        ),
        *(f"{page} is not linked" for page in sorted(pages - targets)),
    ]


def is_missing(root: Path, path: str) -> bool:
    """Tell whether a linked file does not exist.

    Args:
        root: Folder that the link starts from.
        path: Path in the link.

    Returns:
        True if there is no such file or folder.
    """
    return not (root / path).exists()


def find_unmeasured_headlines(readme: str, results: str) -> list[str]:
    """Find headline numbers that their section of docs/results.md does not have.

    Args:
        readme: Text of README.md.
        results: Text of docs/results.md.

    Returns:
        One description per number.

    Raises:
        DocumentationError: If the table is missing, or a row has no number or no linked section.
    """
    problems = []
    for row in read_table(readme, HEADLINE_HEADER):
        numbers, link = NUMBER.findall(row["Headline"]), LINK.search(row["Measured in"])
        if not numbers or link is None or link[2] is None:
            raise DocumentationError(f"{row['Headline']} needs a number and a link to a section")
        _heading, section = read_section(results, link[2])
        measured = set(NUMBER.findall(section))
        problems += [
            f"headline number {number} is not in docs/results.md#{link[2]}"
            for number in numbers
            if number not in measured
        ]
    return problems


def find_problems(readme: str, results: str, makefile: str, root: Path) -> list[str]:
    """Run every check.

    Args:
        readme: Text of README.md.
        results: Text of docs/results.md.
        makefile: Text of the Makefile.
        root: Root of the repository.

    Returns:
        One description per problem; empty if the README is correct.
    """
    problems = [
        *find_unknown_targets(readme, makefile),
        *find_broken_links(readme, root),
        *find_unmeasured_headlines(readme, results),
    ]
    if find_tables(readme).get(TABLE_HEADER) != build_table(results):
        problems.append("the results table differs from docs/results.md, run make results-table")
    return problems


def main() -> int:
    """Check README.md.

    Returns:
        0 if it is correct, else 1.
    """
    problems = find_problems(
        README_PATH.read_text(encoding="utf-8"),
        RESULTS_PATH.read_text(encoding="utf-8"),
        (REPO_ROOT / "Makefile").read_text(encoding="utf-8"),
        REPO_ROOT,
    )
    for problem in problems:
        print(f"README.md: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
