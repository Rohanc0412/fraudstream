"""Tests for the check of commit messages."""

import subprocess
from pathlib import Path

import pytest

from scripts.verify import check_commit_message
from scripts.verify.check_commit_message import find_problems, main, read_commit_messages

GOOD_MESSAGE = """\
fix(features): exclude current txn from 1h window

The online path counted the event being scored, so cnt_1h was off by one
versus the batch builder and the parity test failed.
"""


@pytest.mark.unit
@pytest.mark.parametrize(
    "message",
    [
        GOOD_MESSAGE,
        f"{GOOD_MESSAGE}\nRefs: T03\n",
        "chore: add agent rules and repo settings\n",
        "fix: read offsets\n# Please enter the commit message\n# On branch main\n",
        "Merge branch 'main' into t02-ingest\n",
    ],
)
def test_find_problems_valid_message_returns_nothing(message: str) -> None:
    assert find_problems(message) == []


@pytest.mark.unit
@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("", "message is empty"),
        ("add scorer", "subject must look like"),
        ("feature(api): add scorer", "subject must look like"),
        ("feat(api): Add scorer", "lowercase after the colon"),
        ("feat(api): add scorer.", "must not end with a period"),
        (f"feat(api): add {'x' * 200}", "subject is longer than 200"),
        ("feat: add scorer\nno blank line", "leave a blank line"),
        (f"feat: add scorer\n\n{'word ' * 50}", "body line is longer than 200"),
        ("feat: add scorer\n\n- one\n- two", "no headings or bullets"),
        ("feat: add scorer\n\n## Why", "no headings or bullets"),
        ("feat: add scorer\n\nRefs: 1", "footer must look like"),
        ("feat: add scorer\n\nCo-authored-by: A <a@example.com>", "no AI attribution"),
        ("feat: add scorer\n\nClaude-Session: abc", "no AI attribution"),
        ("feat: add scorer\n\nGenerated with a tool", "no AI attribution"),
        ("feat: add comprehensive scorer", "banned wording: 'comprehensive'"),
        ("feat: add scorer\n\nThis commit adds it.", "banned wording: 'This commit'"),
        ("feat: enhance scorer", "banned wording: 'enhance'"),
        ("feat: ensure offsets are committed", "banned wording: 'ensure'"),
        ("feat: add scorer \U0001f680", "no emoji"),
    ],
)
def test_find_problems_broken_rule_is_reported(message: str, expected: str) -> None:
    assert any(expected in problem for problem in find_problems(message))


@pytest.mark.unit
@pytest.mark.parametrize(
    ("message", "expected_exit_code"),
    [(GOOD_MESSAGE, 0), (f"{GOOD_MESSAGE}\nCo-authored-by: A <a@example.com>\n", 1)],
)
def test_main_message_file_returns_exit_code(
    tmp_path: Path, message: str, expected_exit_code: int
) -> None:
    message_file = tmp_path / "COMMIT_EDITMSG"
    message_file.write_text(message, encoding="utf-8")

    assert main([str(message_file)]) == expected_exit_code


@pytest.mark.unit
def test_main_commit_range_names_only_rejected_commits(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    messages = {"abc1234": GOOD_MESSAGE, "def5678": "add scorer\n"}
    monkeypatch.setattr(check_commit_message, "read_commit_messages", {"main..HEAD": messages}.get)

    exit_code = main(["--commits", "main..HEAD"])

    report = capsys.readouterr().err
    assert exit_code == 1
    assert "def5678: subject must look like" in report
    assert "abc1234" not in report


@pytest.mark.unit
def test_main_commit_range_with_valid_messages_returns_0(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = {"abc1234": GOOD_MESSAGE}
    monkeypatch.setattr(check_commit_message, "read_commit_messages", {"main..HEAD": messages}.get)

    assert main(["--commits", "main..HEAD"]) == 0


@pytest.mark.unit
def test_read_commit_messages_returns_full_message_by_hash() -> None:
    # This repository's own history; CI may have only its latest commit.
    commit, message = subprocess.run(
        ["git", "log", "-1", "--format=%h%n%B"],  # noqa: S607
        capture_output=True,
        check=True,
        encoding="utf-8",
    ).stdout.split("\n", maxsplit=1)

    messages = read_commit_messages("HEAD")

    assert next(iter(messages)) == commit
    assert messages[commit].strip() == message.strip()


@pytest.mark.unit
def test_read_commit_messages_unknown_range_raises() -> None:
    with pytest.raises(subprocess.CalledProcessError):
        read_commit_messages("no-such-branch..HEAD")
