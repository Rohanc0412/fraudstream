"""Tests for the repository layout check."""

import pytest

from scripts.verify.check_repo_hygiene import find_problems

MODULE = "src/fraudstream/features/state_store.py"


@pytest.mark.unit
def test_find_problems_allowed_files_returns_nothing() -> None:
    paths = [
        "README.md",
        MODULE,
        "src/fraudstream/__init__.py",
        "scripts/verify/check_repo_hygiene.py",
        "tests/unit/test_init.py",
        "tests/unit/features/test_state_store.py",
        "tests/unit/scripts/verify/test_check_repo_hygiene.py",
        "tests/fixtures/generate_sparkov_fixture.py",
        "tests/unit/fixtures/test_generate_sparkov_fixture.py",
        "tests/parity/test_batch_stream_parity.py",
        "deploy/terraform/modules/network/main.tf",
    ]

    assert find_problems(paths) == []


@pytest.mark.unit
@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("src/fraudstream/features/utils.py", "banned name"),
        ("src/fraudstream/features/date_helpers.py", "banned name"),
        ("src/fraudstream/features/state_store_v2.py", "banned name"),
        ("frontend/src/common/index.ts", "banned name"),
        ("notebooks/explore.ipynb", "outside the layout"),
        ("src/fraudstream/billing/invoice.py", "outside the layout"),
        ("notes.txt", "outside the layout"),
        ("data/raw/fraudTrain.csv", "generated file"),
        ("site/index.html", "generated file"),
        ("src/fraudstream/__pycache__/settings.cpython-312.pyc", "generated file"),
        ("tests/unit/features/test_missing.py", "src/fraudstream/features/missing.py"),
        ("tests/unit/fixtures/test_missing.py", "tests/fixtures/missing.py"),
    ],
)
def test_find_problems_bad_path_is_reported(path: str, expected: str) -> None:
    problems = find_problems([MODULE, path])

    assert len(problems) == 1
    assert expected in problems[0]
