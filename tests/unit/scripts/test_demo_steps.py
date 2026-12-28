"""Tests for the checks of the demo's steps, with a stack that only gives prepared answers."""

from datetime import UTC, date, datetime, timedelta
from unittest.mock import Mock

import pytest

from fraudstream.exceptions import DemoError
from fraudstream.monitoring.retrain_trigger import load_trigger_config
from fraudstream.pipelines.rollout_events import CANARY, STOP
from fraudstream.registry.model_loader import Baseline
from scripts import demo_steps
from scripts.demo_stack import RolloutEvent
from scripts.demo_steps import Demo, check, load_alert_wait, prepare_clean_state

pytestmark = pytest.mark.unit

NOW = datetime(2019, 4, 1, tzinfo=UTC)
CONFIG = load_trigger_config()


@pytest.fixture
def demo(monkeypatch: pytest.MonkeyPatch) -> Demo:
    """A demo whose champion caught 90% of the fraud on holdout."""
    baseline = Baseline("1", 0.9)
    monkeypatch.setattr(demo_steps, "load_baseline", Mock(return_value=baseline))
    demo = Demo.__new__(Demo)
    demo._stack = Mock()
    demo._stack.wait_until.side_effect = lambda is_done, *_: is_done()
    demo._stream = Mock()
    demo._stream.send_until.side_effect = lambda is_done, _: is_done()
    demo._mode = Mock()
    demo._trigger_config = CONFIG
    demo._best_capture = 0.95
    demo._trainings = 0
    return demo


def set_gauges(demo: Demo, capture_rate: float, fraud_count: int = 60) -> None:
    """Let both pipelines report values measured at NOW."""
    demo._stack.read_gauges.return_value = {
        "capture_rate": capture_rate,
        "fraud_in_window": fraud_count,
        "live_measured_at_seconds": NOW.timestamp(),
    }


def make_event(step: str, pct: int, result: str, reason: str | None = None) -> RolloutEvent:
    """Create a row of rollout_events."""
    return RolloutEvent(1, NOW, "2", step, pct, result, reason)


def test_check_unmet_raises() -> None:
    with pytest.raises(DemoError, match="expected: it works"):
        check(False, "it works")


def test_check_capture_drop_below_limit_passes(demo: Demo) -> None:
    set_gauges(demo, 0.5)

    demo.check_capture_drop()


@pytest.mark.parametrize(("capture_rate", "fraud_count"), [(0.9, 60), (0.5, CONFIG.min_fraud - 1)])
def test_check_capture_drop_without_clear_drop_raises(
    demo: Demo, capture_rate: float, fraud_count: int
) -> None:
    set_gauges(demo, capture_rate, fraud_count)

    with pytest.raises(DemoError):
        demo.check_capture_drop()


def test_has_new_trigger_during_cooldown_is_false(demo: Demo) -> None:
    set_gauges(demo, 0.1)
    seen = NOW - timedelta(days=CONFIG.cooldown_days - 1)

    assert not demo._has_new_trigger(seen)


def test_has_new_trigger_with_signal_waits_for_the_row(demo: Demo) -> None:
    set_gauges(demo, 0.1)
    demo._stack.query_one.return_value = NOW

    assert demo._has_new_trigger()
    demo._stack.wait_until.assert_called_once()


@pytest.mark.parametrize(("gate_result", "is_passed"), [("passed", True), ("rejected", False)])
def test_run_training_gives_result_of_the_gate(
    demo: Demo, gate_result: str, is_passed: bool
) -> None:
    demo._stack.query_one.return_value = NOW
    demo._stack.read_gate_result.return_value = (gate_result, "")

    assert demo._run_training() is is_passed
    assert demo._trainings == 1


def test_send_until_rollout_has_gives_the_event(demo: Demo) -> None:
    wanted = make_event(CANARY, 10, "started")
    demo._stack.read_rollout_events.return_value = [make_event("shadow", 0, "passed"), wanted]

    assert demo._send_until_rollout_has(CANARY, 10, "started") is wanted


def test_send_until_rollout_has_unexpected_rollback_raises(demo: Demo) -> None:
    demo._stack.read_rollout_events.return_value = [
        make_event(STOP, 0, "rolled_back", "p99_latency")
    ]

    with pytest.raises(DemoError, match="p99_latency"):
        demo._send_until_rollout_has(CANARY, 50, "started")


def test_send_malformed_messages_lost_message_raises(demo: Demo) -> None:
    demo._stream.next_day = date(2019, 4, 1)
    demo._injection = Mock(seed=42, malformed_share=0.05)
    demo._stack.count_dead_letters.return_value = 0
    demo._stack.query_one.return_value = 0

    with pytest.raises(DemoError, match=r"transactions\.dlq"):
        demo.send_malformed_messages()


def test_result_of_unfinished_demo_raises(demo: Demo) -> None:
    demo._full_traffic_at = None

    with pytest.raises(DemoError, match="not finished"):
        demo.result()


@pytest.mark.parametrize("has_version", [True, False])
def test_prepare_clean_state_trains_only_without_version_1(has_version: bool) -> None:
    stack = Mock()
    stack.restore_first_champion.return_value = has_version

    prepare_clean_state(stack)

    stack.reset.assert_called_once()
    assert stack.train_first_champion.called is not has_version


def test_load_alert_wait_is_longer_than_scrape_and_evaluation() -> None:
    assert load_alert_wait() > 30
