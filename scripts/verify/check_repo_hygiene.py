"""Fail when a file breaks the repository layout or naming rules in AGENTS.md.

Checks every tracked file and every untracked file that is not ignored, so a problem shows up
before it is committed. Update ALLOWED_PATHS when the tree in AGENTS.md changes.
"""

import re
import subprocess
import sys
from pathlib import Path, PurePosixPath

REPO_ROOT = Path(__file__).resolve().parents[2]

ALLOWED_ROOT_FILES = frozenset(
    {
        "AGENTS.md",
        "CLAUDE.md",
        "README.md",
        "LICENSE",
        "Makefile",
        "pyproject.toml",
        "uv.lock",
        "mkdocs.yml",
        "docker-compose.yml",
        ".env.example",
        ".gitignore",
        ".gitattributes",
        ".editorconfig",
        ".pre-commit-config.yaml",
        ".markdownlint.yaml",
    }
)
_PACKAGES = (
    "clients|data|features|training|registry|streaming|serving|serving/api|monitoring"
    "|simulation|pipelines"
)
_TERRAFORM_MODULES = "network|compute|database|registry|storage|iam|observability"
ALLOWED_PATHS = tuple(
    re.compile(pattern)
    for pattern in (
        r"\.github/(workflows/[^/]+\.yml|pull_request_template\.md)",
        r"config/[^/]+\.yaml",
        rf"src/fraudstream/(({_PACKAGES})/)?[^/]+\.py",
        r"migrations/\d{4}_[a-z0-9_]+\.sql",
        r"frontend/.+",
        r"deploy/docker/[^/]+\.Dockerfile",
        r"deploy/k8s/(kind-cluster\.yaml|(base|overlays/kind|overlays/aws)/.+)",
        rf"deploy/terraform/(bootstrap|modules/({_TERRAFORM_MODULES})|envs/aws)/.+",
        r"observability/(prometheus|grafana)/.+",
        r"load_tests/[^/]+\.js",
        r"scripts/(verify/)?[^/]+\.py",
        r"tests/(conftest\.py|(unit|integration|parity|e2e|fixtures)/.+)",
        r"docs/([^/]+\.md|images/.+|agent-rules/[^/]+\.md)",
    )
)
BANNED_NAME = re.compile(
    r"(^|[_-])(utils?|helpers?|common|misc|core)$|[_-](v\d+|old|final)$", re.IGNORECASE
)
GENERATED_PATH = re.compile(
    r"^(data|site|mlruns|mlartifacts)/"
    r"|(^|/)(__pycache__|node_modules|dist|htmlcov|\.venv|\.terraform|\.[a-z]+_cache)/"
    r"|(^|/)(\.coverage(\..+)?|coverage\.xml|\.DS_Store)$"
    r"|\.(py[cod]|log|tfstate|tsbuildinfo)$"
)


def list_repo_files(repo_root: Path) -> list[str]:
    """List tracked and untracked, non-ignored files that exist on disk.

    Args:
        repo_root: Root of the Git work tree.

    Returns:
        Sorted POSIX paths relative to the root.
    """
    result = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],  # noqa: S607
        cwd=repo_root,
        capture_output=True,
        check=True,
        encoding="utf-8",
    )
    paths = {path for path in result.stdout.split("\0") if path}
    return sorted(path for path in paths if (repo_root / path).exists())


def is_allowed_path(path: str) -> bool:
    """Tell whether the AGENTS.md tree has a place for a file.

    Args:
        path: POSIX path relative to the repository root.

    Returns:
        True if the location is part of the allowed layout.
    """
    return path in ALLOWED_ROOT_FILES or any(rule.fullmatch(path) for rule in ALLOWED_PATHS)


def has_banned_name(path: str) -> bool:
    """Tell whether a file or one of its folders has a name that says nothing.

    Args:
        path: POSIX path relative to the repository root.

    Returns:
        True if any path component uses a banned name.
    """
    return any(BANNED_NAME.search(part.split(".")[0]) for part in PurePosixPath(path).parts)


def find_mirrored_module(test_path: str) -> str | None:
    """Work out which module a unit test covers.

    Args:
        test_path: POSIX path relative to the repository root.

    Returns:
        The expected module path, or None if the file is not a unit test. Tests under
        tests/unit/scripts/ mirror scripts/, those under tests/unit/fixtures/ mirror
        tests/fixtures/, and all others mirror src/fraudstream/.
    """
    match = re.fullmatch(r"tests/unit/(.*/)?test_([^/]+)\.py", test_path)
    if match is None:
        return None
    folder, name = match.group(1) or "", match.group(2)
    source_roots = {"scripts": "", "fixtures": "tests/"}
    source_root = source_roots.get(folder.split("/")[0], "src/fraudstream/")
    module = "__init__" if name == "init" else name
    return f"{source_root}{folder}{module}.py"


def find_problems(paths: list[str]) -> list[str]:
    """Check a list of repository files.

    Args:
        paths: POSIX paths relative to the repository root.

    Returns:
        One description per problem; empty when the layout is clean.
    """
    known_paths = set(paths)
    problems = []
    for path in paths:
        if GENERATED_PATH.search(path):
            problems.append(f"{path}: generated file, add it to .gitignore")
        elif not is_allowed_path(path):
            problems.append(f"{path}: outside the layout in AGENTS.md")
        if has_banned_name(path):
            problems.append(f"{path}: banned name, say what the file does")
        module = find_mirrored_module(path)
        if module is not None and module not in known_paths:
            problems.append(f"{path}: mirrors {module}, which does not exist")
    return problems


def main() -> int:
    """Check the repository.

    Returns:
        0 if the layout is clean, 1 otherwise.
    """
    problems = find_problems(list_repo_files(REPO_ROOT))
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
