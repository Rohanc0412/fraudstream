"""Prove that the gitleaks hook blocks a commit containing an AWS key.

Runs the project's hook configuration in a temporary Git repository, so a fake key never touches
this work tree or its index. A clean file is scanned first: that shows a later failure comes from
the key and not from a broken hook.
"""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
HOOK_CONFIG = ".pre-commit-config.yaml"
# Split so that this file does not trigger the scanner it tests.
FAKE_AWS_KEY = "AKIA" + "Z7QX2MLP5RTW4KVN"


def run_command(arguments: list[str], repo: Path) -> subprocess.CompletedProcess[str]:
    """Run a command in the temporary repository.

    Args:
        arguments: Command and arguments.
        repo: Working directory.

    Returns:
        The finished process with its combined output in stdout.
    """
    return subprocess.run(  # noqa: S603 - arguments are constants in this file
        arguments,
        cwd=repo,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def scan_staged_file(repo: Path, content: str) -> subprocess.CompletedProcess[str]:
    """Stage a file and run the gitleaks hook on it.

    Args:
        repo: Temporary Git repository.
        content: Text to write to the staged file.

    Returns:
        The finished pre-commit process.
    """
    (repo / "settings.txt").write_text(content, encoding="utf-8")
    run_command(["git", "add", "settings.txt", HOOK_CONFIG], repo).check_returncode()
    return run_command([sys.executable, "-m", "pre_commit", "run", "gitleaks"], repo)


def main() -> int:
    """Scan a clean file, then a file with a fake key.

    Returns:
        0 if only the fake key is blocked, 1 otherwise.
    """
    with tempfile.TemporaryDirectory() as folder:
        repo = Path(folder)
        run_command(["git", "init", "--quiet"], repo).check_returncode()
        shutil.copy(REPO_ROOT / HOOK_CONFIG, repo / HOOK_CONFIG)
        clean_scan = scan_staged_file(repo, "region = eu-west-1\n")
        if clean_scan.returncode != 0:
            print(f"gitleaks failed on a clean file:\n{clean_scan.stdout}", file=sys.stderr)
            return 1
        key_scan = scan_staged_file(repo, f"aws_access_key_id = {FAKE_AWS_KEY}\n")
    if key_scan.returncode == 0 or "aws-access-token" not in key_scan.stdout:
        print(f"gitleaks did not block a fake AWS key:\n{key_scan.stdout}", file=sys.stderr)
        return 1
    print("gitleaks blocks a staged AWS key")
    return 0


if __name__ == "__main__":
    sys.exit(main())
