"""Tests for the command line of the demo. No service is contacted."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from fraudstream.exceptions import DemoError
from fraudstream.settings import Settings
from scripts import run_demo
from scripts.demo_script import StepText, load_step_texts

pytestmark = pytest.mark.unit

TEXTS = [StepText(1, "One", "5 s", "a", "b", "c"), StepText(2, "Two", "5 s", "d", "e", "f")]


@pytest.fixture
def stack(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """A running system without rows of other replays."""
    stack = Mock()
    stack.has_foreign_rows.return_value = False

    @contextmanager
    def open_stack(_mode: str) -> Iterator[tuple[Mock, Path]]:
        yield stack, Path()

    monkeypatch.setattr(run_demo, "open_stack", open_stack)
    monkeypatch.setattr(run_demo, "describe_machine", lambda: "a machine")
    return stack


@pytest.fixture
def demo(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """A demo with two steps that only record their calls."""
    demo = Mock(paused_seconds=0.0)
    demo.steps.return_value = [demo.first, demo.second]
    monkeypatch.setattr(run_demo, "Demo", Mock(return_value=demo))
    return demo


@pytest.fixture
def write_result(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Keeps docs/results.md as it is."""
    write_result = Mock()
    monkeypatch.setattr(run_demo, "write_result", write_result)
    return write_result


def test_main_presenter_dry_run_prints_one_block_per_step_without_services(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_demo, "Settings", Mock(side_effect=AssertionError))
    monkeypatch.setattr(run_demo, "open_stack", Mock(side_effect=AssertionError))

    code = run_demo.main(["--presenter", "--dry-run"])

    blocks = capsys.readouterr().out.strip().split("\n\n")
    assert code == 0
    assert len(blocks) == len(load_step_texts())
    for text, block in zip(load_step_texts(), blocks, strict=True):
        assert text.title in block
        assert text.talking_point in block


def test_main_failed_step_gives_exit_code_1(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_demo, "run_demo", Mock(side_effect=DemoError("expected: more")))

    code = run_demo.main(["--fast"])

    assert code == 1
    assert "expected: more" in capsys.readouterr().err


def test_run_demo_runs_steps_in_order_and_writes_result(
    stack: Mock,
    demo: Mock,
    write_result: Mock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    run_demo.run_demo("fast", TEXTS, is_presenter=False)

    assert [call[0] for call in demo.method_calls] == ["steps", "first", "second", "result"]
    assert "Step 1/2: One" in capsys.readouterr().out
    write_result.assert_called_once()
    stack.has_foreign_rows.assert_called_once()


def test_run_demo_foreign_rows_raises_before_any_step(stack: Mock, demo: Mock) -> None:
    stack.has_foreign_rows.return_value = True

    with pytest.raises(DemoError, match="demo-reset"):
        run_demo.run_demo("fast", TEXTS, is_presenter=False)

    demo.first.assert_not_called()
    stack.reset.assert_not_called()


def test_run_demo_failed_step_stops_without_result(
    stack: Mock,  # noqa: ARG001 - replaces the services
    demo: Mock,
    write_result: Mock,
) -> None:
    demo.first.side_effect = DemoError("no")

    with pytest.raises(DemoError):
        run_demo.run_demo("fast", TEXTS, is_presenter=False)

    demo.second.assert_not_called()
    write_result.assert_not_called()


def test_run_demo_presenter_shows_each_block_before_its_step(
    stack: Mock,  # noqa: ARG001 - replaces the services
    demo: Mock,
    write_result: Mock,  # noqa: ARG001 - keeps the docs as they are
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("builtins.input", demo.enter)

    run_demo.run_demo("fast", TEXTS, is_presenter=True)

    names = [call[0] for call in demo.method_calls]
    assert names == ["steps", "enter", "first", "enter", "second", "result"]
    assert "Say:          c" in demo.enter.call_args_list[0].args[0]


def test_reset_demo_restores_both_models(stack: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    prepare = Mock()
    monkeypatch.setattr(run_demo, "prepare_clean_state", prepare)

    assert run_demo.main(["--reset"]) == 0

    prepare.assert_called_once_with(stack)
    stack.restore_first_champion.assert_called_once_with("fraud-scorer-demo")


@pytest.mark.parametrize(("console_url", "tab_count"), [("null", 3), ("http://localhost:1", 4)])
def test_open_tabs_skips_only_a_missing_console(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    console_url: str,
    tab_count: int,
) -> None:
    path = tmp_path / "demo.yaml"
    path.write_text(f"console_url: {console_url}", encoding="utf-8")
    open_tab = Mock()
    monkeypatch.setattr(run_demo.webbrowser, "open", open_tab)

    run_demo.open_tabs(settings, path)

    urls = [call.args[0] for call in open_tab.call_args_list]
    assert len(urls) == tab_count
    assert "http://localhost:4200" in urls
    assert "http://localhost:3000/d/fraudstream-scoring" in urls
