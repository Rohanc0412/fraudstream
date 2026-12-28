"""Tests for the control of the demo's services. No service is contacted."""

import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from mlflow import MlflowClient

from fraudstream.exceptions import DemoError
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.settings import Settings
from scripts import demo_stack
from scripts.demo_stack import DemoStack, export_settings, run_compose

pytestmark = pytest.mark.unit

MODEL = "demo-model"


@pytest.fixture
def stack(tmp_path: Path) -> DemoStack:
    """A stack without connections, whose workspace has a folder for logs."""
    (tmp_path / "logs").mkdir()
    stack = DemoStack.__new__(DemoStack)
    stack._workspace = tmp_path
    stack._processes = {}
    return stack


def add_process(stack: DemoStack, name: str, code: str) -> None:
    """Start Python code as one of the stack's processes."""
    with stack._log_path(name).open("wb") as log:
        stack._processes[name] = subprocess.Popen(  # noqa: S603 - code from this file
            [sys.executable, "-c", code], stdout=log, stderr=subprocess.STDOUT
        )


def test_wait_until_dead_process_raises_with_its_log(stack: DemoStack) -> None:
    add_process(stack, "labels", "import sys; print('port in use'); sys.exit(1)")

    with pytest.raises(DemoError, match=r"(?s)labels has stopped.*port in use"):
        stack.wait_until(lambda: False, "nothing", timeout_seconds=30)


def test_wait_until_timeout_names_what_is_missing(stack: DemoStack) -> None:
    with pytest.raises(DemoError, match="no alert within 0 s"):
        stack.wait_until(lambda: False, "alert", timeout_seconds=0)


def test_wait_for_exit_failure_raises(stack: DemoStack) -> None:
    add_process(stack, "training", "raise SystemExit(3)")

    with pytest.raises(DemoError, match="training failed"):
        stack.wait_for_exit("training", timeout_seconds=30)


def test_stop_process_ends_it(stack: DemoStack) -> None:
    add_process(stack, "drift", "import time; time.sleep(60)")
    process = stack._processes["drift"]

    stack.stop_process("drift")

    assert process.poll() is not None
    assert stack._processes == {}


def test_restore_first_champion_removes_later_versions(
    stack: DemoStack, offline_client: MlflowClient
) -> None:
    offline_client.create_registered_model(MODEL)
    for _ in range(3):
        offline_client.create_model_version(MODEL, "mlflow-artifacts:/unused")
    aliases = ModelAliases(offline_client, MODEL)
    aliases.promote("2")
    aliases.set_challenger("3")
    stack.mlflow_client = offline_client

    is_restored = stack.restore_first_champion(MODEL)

    versions = [found.version for found in offline_client.search_model_versions(f"name='{MODEL}'")]
    assert is_restored
    assert [str(version) for version in versions] == ["1"]
    assert (aliases.get(CHAMPION), aliases.get(CHALLENGER)) == ("1", None)


def test_restore_first_champion_unknown_model_gives_false(
    stack: DemoStack, offline_client: MlflowClient
) -> None:
    stack.mlflow_client = offline_client

    assert not stack.restore_first_champion("never-trained")


def test_export_settings_gives_every_variable_as_text(settings: Settings) -> None:
    variables = export_settings(settings)

    assert variables["CARD_ID_SALT"] == "salt-for-tests"
    assert {name.upper() for name in Settings.model_fields} == set(variables)


def test_run_compose_failure_raises_with_output(monkeypatch: pytest.MonkeyPatch) -> None:
    result = SimpleNamespace(returncode=1, stdout="no such service")
    monkeypatch.setattr(demo_stack.subprocess, "run", Mock(return_value=result))

    with pytest.raises(DemoError, match="no such service"):
        run_compose("up")
