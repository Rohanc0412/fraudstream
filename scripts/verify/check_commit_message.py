"""Reject commit messages that break docs/agent-rules/git.md: commit-msg hook and CI check.

Usage: check_commit_message.py PATH_TO_MESSAGE_FILE
       check_commit_message.py --commits BASE..HEAD

Tone, imperative mood and body length in sentences need human judgement and are not checked.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

MAX_LINE_LENGTH = 200
SUBJECT_PATTERN = re.compile(r"(feat|fix|test|docs|chore|refactor|ci)(\([a-z0-9-]+\))?!?: \S.*")
REFS_PATTERN = re.compile(r"Refs: T\d{2,}(, T\d{2,})*")
ATTRIBUTION_PATTERN = re.compile(
    r"^\s*(co-authored-by|claude-session|generated-by|assisted-by|co-developed-by)\s*:"
    r"|\b(generated|written|created) (with|by) (\[?claude|chatgpt|copilot|cursor|gemini|ai\b)"
    r"|\bgenerated with\b",
    re.IGNORECASE | re.MULTILINE,
)
BANNED_WORDING_PATTERN = re.compile(
    r"\bthis (?:commit|pr)\b"
    r"|\b(?:comprehensive|robust|seamless)(?:ly|ness)?\b"
    r"|\bleverag(?:e|es|ed|ing)\b"
    r"|\benhanc(?:e|es|ed|ing|ements?)\b"
    r"|\bstreamlin(?:e|es|ed|ing)\b"
    r"|\bdelv(?:e|es|ed|ing)\b"
    r"|\bensur(?:e|es|ed|ing)\b",
    re.IGNORECASE,
)
EMOJI_PATTERN = re.compile("[\U0001f000-\U0001faff\u2600-\u27bf\u2b00-\u2bff\ufe0f]")
MARKDOWN_BLOCK_PATTERN = re.compile(r"^\s*(#{2,6}\s|[-*+\u2022]\s|\d+[.)]\s)")
SCISSORS = "# ------------------------ >8 ------------------------"


def strip_git_comments(message: str) -> str:
    """Remove the lines Git adds for the editor.

    Args:
        message: Raw contents of the commit message file.

    Returns:
        The message without comment lines or the diff added by ``git commit --verbose``.
    """
    text = message.split(SCISSORS, maxsplit=1)[0]
    lines = [line.rstrip() for line in text.splitlines() if not re.match(r"#(?!#)", line)]
    return "\n".join(lines).strip()


def find_subject_problems(subject: str) -> list[str]:
    """Check the subject line.

    Args:
        subject: First line of the message.

    Returns:
        One description per broken rule.
    """
    if subject.startswith("Merge "):  # Written by git merge, not by a person.
        return []
    problems = []
    if not SUBJECT_PATTERN.fullmatch(subject):
        problems.append("subject must look like 'type(scope): what changed'")
    elif subject.split(": ", maxsplit=1)[1][0].isupper():
        problems.append("subject must be lowercase after the colon")
    if subject.endswith("."):
        problems.append("subject must not end with a period")
    if len(subject) > MAX_LINE_LENGTH:
        problems.append(f"subject is longer than {MAX_LINE_LENGTH} characters")
    return problems


def find_body_problems(body_lines: list[str]) -> list[str]:
    """Check everything after the subject line.

    Args:
        body_lines: Lines after the subject.

    Returns:
        One description per broken rule.
    """
    problems = []
    if body_lines and body_lines[0]:
        problems.append("leave a blank line between subject and body")
    for line in body_lines:
        if len(line) > MAX_LINE_LENGTH and "://" not in line:
            problems.append(f"body line is longer than {MAX_LINE_LENGTH} characters: {line!r}")
        if MARKDOWN_BLOCK_PATTERN.match(line):
            problems.append(f"no headings or bullets: {line!r}")
        if line.lower().startswith("refs:") and not REFS_PATTERN.fullmatch(line):
            problems.append(f"footer must look like 'Refs: T01': {line!r}")
    return problems


def find_problems(message: str) -> list[str]:
    """Check a commit message against the Git rules.

    Args:
        message: Raw contents of the commit message file.

    Returns:
        One description per broken rule; empty when the message is accepted.
    """
    text = strip_git_comments(message)
    if not text:
        return ["message is empty"]
    subject, *body_lines = text.splitlines()
    problems = find_subject_problems(subject) + find_body_problems(body_lines)
    if ATTRIBUTION_PATTERN.search(text):
        problems.append("no AI attribution or co-author trailers")
    problems += [
        f"banned wording: {match.group()!r}" for match in BANNED_WORDING_PATTERN.finditer(text)
    ]
    if EMOJI_PATTERN.search(text):
        problems.append("no emoji")
    return problems


def read_commit_messages(commit_range: str) -> dict[str, str]:
    """Read the messages of the commits in a range of the current repository.

    Args:
        commit_range: Range in Git's notation, such as main..HEAD.

    Returns:
        Messages by abbreviated commit hash, newest first.

    Raises:
        subprocess.CalledProcessError: If Git does not know the range.
    """
    log = subprocess.run(  # noqa: S603 - one argument, which cannot be read as an option
        ["git", "log", "-z", "--format=%h%n%B", "--end-of-options", commit_range],  # noqa: S607
        stdout=subprocess.PIPE,
        check=True,
        encoding="utf-8",
    ).stdout
    entries = (entry.partition("\n") for entry in log.split("\0") if entry)
    return {commit: message for commit, _, message in entries}


def main(arguments: list[str]) -> int:
    """Check one message file or the messages of a range of commits.

    Args:
        arguments: Command-line arguments: the path of the message file, or --commits and a range.

    Returns:
        0 if every message is accepted, 1 if one is rejected.
    """
    parser = argparse.ArgumentParser(description="Check commit messages")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("message_file", type=Path, nargs="?")
    source.add_argument("--commits", metavar="BASE..HEAD", help="check these commits instead")
    options = parser.parse_args(arguments)

    if options.commits is None:
        messages = {"commit message": options.message_file.read_text(encoding="utf-8")}
    else:
        messages = read_commit_messages(options.commits)
    problems = [
        f"{name}: {problem}" for name, text in messages.items() for problem in find_problems(text)
    ]
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
