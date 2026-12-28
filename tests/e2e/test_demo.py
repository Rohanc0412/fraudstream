"""End-to-end test: the fast demo works three times on new services, and once after a reset.

It runs in a Compose project of its own, so deleting the volumes never touches the developer's
models and decisions. Both projects need the same ports. The developer's services are therefore
stopped during the test and started again afterwards.
"""

import os
import subprocess
import time
from collections.abc import Iterator

import pytest

from scripts.scorer_group import REPO_ROOT

pytestmark = pytest.mark.e2e

PROJECT = "fraudstream-demo-test"
NEW_STARTS = 3
RESET_LIMIT_SECONDS = 120
DEMO_LIMIT_SECONDS = 15 * 60


def run_make(*arguments: str) -> float:
    """Run a Make target in the project of the test and return its duration in seconds."""
    started = time.monotonic()
    subprocess.run(  # noqa: S603 - targets from this file
        ["make", "--no-print-directory", *arguments],  # noqa: S607
        cwd=REPO_ROOT,
        env=os.environ | {"COMPOSE_PROJECT_NAME": PROJECT, "PYTHONUNBUFFERED": "1"},
        check=True,
    )
    return time.monotonic() - started


def run_docker(*arguments: str) -> list[str]:
    """Run a Docker command and return the words that it prints."""
    return subprocess.run(  # noqa: S603 - arguments from this file
        ["docker", *arguments],  # noqa: S607
        cwd=REPO_ROOT,
        check=True,
        stdout=subprocess.PIPE,
        encoding="utf-8",
    ).stdout.split()


@pytest.fixture
def separate_project() -> Iterator[None]:
    """Free the ports for the project of the test, and undo everything at the end."""
    paused = run_docker("compose", "--profile", "*", "ps", "--status", "running", "--quiet")
    if paused:
        run_docker("stop", *paused)
    try:
        yield
    finally:
        run_make("down", "VOLUMES=1")
        if paused:
            run_docker("start", *paused)


def test_fast_demo_passes_on_new_services_and_after_reset(separate_project: None) -> None:  # noqa: ARG001
    for _ in range(NEW_STARTS):
        run_make("down", "VOLUMES=1")
        run_make("up")
        assert run_make("demo", "FAST=1") < DEMO_LIMIT_SECONDS

    assert run_make("demo-reset") < RESET_LIMIT_SECONDS
    assert run_make("demo", "FAST=1") < DEMO_LIMIT_SECONDS
