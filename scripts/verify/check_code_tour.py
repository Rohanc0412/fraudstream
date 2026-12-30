"""Fail when docs/code-tour.md or docs/interview-guide.md names code that does not exist.

A Python name is imported and looked up, so a renamed function is found even if its old name still
stands in a comment. In every other file, the name must occur in the text. The interview guide may
only discuss concepts that the code tour has, under the same name.

Usage: uv run python -m scripts.verify.check_code_tour
"""

import importlib
import re
import sys
from fnmatch import fnmatchcase
from pathlib import Path

from scripts.markdown_tables import read_section, read_table
from scripts.scorer_group import REPO_ROOT

CODE_TOUR_PATH = REPO_ROOT / "docs" / "code-tour.md"
INTERVIEW_GUIDE_PATH = REPO_ROOT / "docs" / "interview-guide.md"
TOUR_HEADER = "| Concept | File | Function | How |"
DEEP_DIVES_ANCHOR = "deep-dives"
PACKAGE_FOLDER = "src/fraudstream"
CODE = re.compile(r"`([^`]+)`")
# A file with a folder, and for a test also the name of the test: tests/unit/test_x.py::test_y.
FILE_REFERENCE = re.compile(r"`([\w.-]+/[\w./-]+\.\w+)(?:::(\w+))?`")


def find_file(path: str) -> Path | None:
    """Find a file that the docs name.

    Args:
        path: Path from the root of the repository, or from src/fraudstream.

    Returns:
        The file, or None if there is none.
    """
    candidates = (REPO_ROOT / path, REPO_ROOT / PACKAGE_FOLDER / path)
    return next((candidate for candidate in candidates if candidate.is_file()), None)


def has_name(file: Path, name: str) -> bool:
    """Tell whether a file has a function, class, constant or setting.

    Args:
        file: File in the repository.
        name: Such as ``gate``, ``SimClock.advance`` or, for a group of tests, ``test_run_*``.

    Returns:
        For a Python file, whether the imported module has the name; for others, whether the text
        has it.
    """
    if file.suffix != ".py":
        return name in file.read_text(encoding="utf-8")
    parts = file.relative_to(REPO_ROOT).with_suffix("").parts
    found: object = importlib.import_module(".".join(parts[1:] if parts[0] == "src" else parts))
    if "*" in name:
        return any(fnmatchcase(existing, name) for existing in dir(found))
    for part in name.split("."):
        found = getattr(found, part, None)
    return found is not None


def find_tour_problems(tour: str) -> list[str]:
    """Check the rows of the code tour.

    Args:
        tour: Text of docs/code-tour.md.

    Returns:
        One description per problem.
    """
    problems = []
    for row in read_table(tour, TOUR_HEADER):
        concept = row["Concept"]
        paths, names = CODE.findall(row["File"]), CODE.findall(row["Function"])
        files = [file for path in paths if (file := find_file(path)) is not None]
        if not paths or len(files) < len(paths):
            problems.append(f"{concept}: {row['File']} does not exist")
        elif not names:
            problems.append(f"{concept}: the row names no function")
        else:
            problems += [
                f"{concept}: {row['File']} has no {name}"
                for name in names
                if not any(has_name(file, name) for file in files)
            ]
    return problems


def find_guide_problems(guide: str, tour: str) -> list[str]:
    """Check the files and concepts of the interview guide.

    Args:
        guide: Text of docs/interview-guide.md.
        tour: Text of docs/code-tour.md.

    Returns:
        One description per problem.
    """
    problems = []
    for path, name in FILE_REFERENCE.findall(guide):
        file = find_file(path)
        if file is None:
            problems.append(f"{path} does not exist")
        elif name and not has_name(file, name):
            problems.append(f"{path} has no {name}")
    _heading, deep_dives = read_section(guide, DEEP_DIVES_ANCHOR)
    concepts = {row["Concept"] for row in read_table(tour, TOUR_HEADER)}
    topics = re.findall(r"^### (.+)$", deep_dives, flags=re.MULTILINE)
    problems += [f"{topic} is not in the code tour" for topic in topics if topic not in concepts]
    return problems


def main() -> int:
    """Check both pages.

    Returns:
        0 if everything exists, else 1.
    """
    tour = CODE_TOUR_PATH.read_text(encoding="utf-8")
    guide = INTERVIEW_GUIDE_PATH.read_text(encoding="utf-8")
    problems = [
        *(f"code-tour.md: {problem}" for problem in find_tour_problems(tour)),
        *(f"interview-guide.md: {problem}" for problem in find_guide_problems(guide, tour)),
    ]
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
