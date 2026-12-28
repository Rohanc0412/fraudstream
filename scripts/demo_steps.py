"""The nine steps of the scripted demo, each with its expected outcome.

scripts/run_demo.py calls them in order. A step sends transactions day by day, waits for the normal
pipelines to react, and checks the result in the tables, the gauges and Prometheus.
"""

import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path

import pandas as pd
import yaml

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as TRANSACTIONS_PATH
from fraudstream.data.time_split import DEFAULT_PROFILE, load_split_starts
from fraudstream.exceptions import DemoError
from fraudstream.monitoring.drift_detector import load_drift_config
from fraudstream.monitoring.label_join import (
    VersionCapture,
    compute_capture_by_version,
    join_released_labels,
    load_live_performance_config,
)
from fraudstream.monitoring.metrics import DRIFT_PORT, LABEL_PORT, query_prometheus
from fraudstream.monitoring.retrain_trigger import find_signals, load_trigger_config
from fraudstream.pipelines.rollout_events import CANARY, CHAMPION_ONLY, PROMOTE, SHADOW, STOP
from fraudstream.registry.model_aliases import CHAMPION
from fraudstream.registry.model_loader import load_baseline
from fraudstream.serving.model_router import BUCKET_COUNT, read_rollout_controls
from fraudstream.simulation.drift_injectors import (
    TACTIC_SHIFT,
    MessageCorrupter,
    find_low_fraud_categories,
    load_injection_config,
)
from fraudstream.streaming.transaction_replayer import load_label_delay
from scripts.demo_results import DemoResult
from scripts.demo_stack import FIRST_VERSION, TRIGGER, DemoStack, RolloutEvent
from scripts.demo_stream import ONE_DAY, DemoStream
from scripts.demo_workspace import DEMO_CONFIG_PATH, load_demo_mode

ALERTS = ("DriftHigh", "CaptureDrop")
FIRST_CANARY_PCT = 10
FOLLOW_SECONDS = 180
TRAINING_SECONDS = 60 * 60
ROLLOUT_START_SECONDS = 180


def report(message: str) -> None:
    """Print a line of a step.

    Args:
        message: What was found.
    """
    print(f"    {message}", flush=True)


def check(is_met: bool, expectation: str) -> None:
    """Assert an expected outcome.

    Args:
        is_met: Whether it is there.
        expectation: What was expected, with the measured values.

    Raises:
        DemoError: If it is not there.
    """
    if not is_met:
        raise DemoError(f"expected: {expectation}")
    report(f"OK  {expectation}")


class Demo:
    """One run of the demo. Each step is a method and relies on those before it."""

    def __init__(self, mode_name: str, stack: DemoStack, workspace: Path) -> None:
        """Load the data and the limits of the mode.

        Args:
            mode_name: FULL or FAST.
            stack: The running system.
            workspace: Folder from create_workspace.
        """
        self._mode = load_demo_mode(mode_name)
        self._stack = stack
        monitoring = stack.config_path("monitoring")
        self._trigger_config = load_trigger_config(monitoring)
        self._drift_window = timedelta(days=load_drift_config(monitoring).drift_window_days)
        self._label_window = timedelta(days=load_live_performance_config(monitoring).window_days)
        self._injection = load_injection_config(monitoring)

        transactions = pd.read_parquet(workspace / TRANSACTIONS_PATH)
        starts = load_split_starts(DEFAULT_PROFILE, stack.config_path("split"))
        first = pd.Timestamp(self._mode.first_day, tz="UTC")
        self._history = transactions[transactions["ts"] < first]
        self._train = transactions[transactions["ts"] < starts["val"]]
        self._stream = DemoStream(
            transactions[transactions["ts"] >= first],
            self._mode.first_day,
            self._mode.last_day,
            load_label_delay(monitoring),
            create_kafka_producer(stack.settings),
            stack.connection,
            self._wait_until_followed,
        )
        self._stream_start: datetime = transactions["ts"][len(self._history)].to_pydatetime()
        self.paused_seconds = 0.0
        self._best_capture: float | None = None
        self._lowest_capture = 1.0
        self._alerted_at = datetime.min
        self._alerted_clock = 0.0
        self._alert_pause = 0.0
        self._trainings = 0
        self._new_version = ""
        self._full_traffic_at: datetime | None = None
        self._full_traffic_minutes = 0.0
        self._recovered_capture = 0.0
        self._rollback_reason = ""

    def steps(self) -> list[Callable[[], None]]:
        """List the steps in the order of the table in docs/demo-guide.md.

        Returns:
            One method per step.
        """
        return [
            self.start_with_first_champion,
            self.replay_clean_period,
            self.inject_tactic_shift,
            self.wait_for_alert,
            self.check_capture_drop,
            self.retrain_and_start_canary,
            self.promote_and_recover,
            self.send_malformed_messages,
            self.roll_back_bad_challenger,
        ]

    def start_with_first_champion(self) -> None:
        """Step 1: a clean system with version 1 as champion."""
        prepare_clean_state(self._stack)
        self._stack.load_card_history(self._history)
        self._stack.start_scorer()
        self._stack.start_pipelines()
        baseline = load_baseline(self._stack.mlflow_client, self._stack.model_name)
        check(baseline.model_version == FIRST_VERSION, "the champion is version 1")
        check(self._count_decisions() == 0, "there are no decisions yet")
        controls = read_rollout_controls(self._stack.redis_client)
        check(controls == CHAMPION_ONLY, "the canary share is 0 and shadow mode is off")
        report(f"it caught {baseline.capture_rate:.0%} of the fraud on its holdout data")

    def replay_clean_period(self) -> None:
        """Step 2: normal traffic, which must not start a retraining."""
        drift: dict[float, tuple[float, float]] = {}
        while self._stream.next_day < self._mode.inject_start:
            self._stream.send_day(self._mode.days_per_minute)
            gauges = self._read_gauges()
            if "drift_share" in gauges:
                measured = gauges["drift_share"], gauges.get("score_psi", float("nan"))
                drift[gauges["drift_measured_at_seconds"]] = measured
        for seconds, (share, psi) in drift.items():
            week_end = datetime.fromtimestamp(seconds, UTC).date()
            report(f"week until {week_end}: drift_share {share:.2f}, score_psi {psi:.3f}")
        check(bool(drift), "the drift pipeline has compared at least one week")
        check(self._count_decisions() == self._stream.sent_count, "every transaction is decided")
        check(self._read_latest_trigger() is None, "clean traffic fired no retraining")

    def inject_tactic_shift(self) -> None:
        """Step 3: fraud moves to other categories, to the daytime and to smaller amounts."""
        shifted = self._stream.inject(
            TACTIC_SHIFT, self._mode.inject_start, self._train, self._injection
        )
        fraud = shifted[shifted["is_fraud"] == 1]
        targets = find_low_fraud_categories(self._train, self._injection.shift_category_count)
        check(
            set(fraud["category"]) <= set(targets),
            f"all fraud from {self._mode.inject_start} on is in {', '.join(targets)}",
        )
        self._stream.send_day(self._mode.days_per_minute)
        check(self._count_decisions() == self._stream.sent_count, "the scorer keeps deciding")

    def wait_for_alert(self) -> None:
        """Step 4: Prometheus notices what the shift does."""
        self._stream.send_until(self._has_new_trigger, self._mode.days_per_minute)
        firing: list[str] = []

        def is_any_firing() -> bool:
            firing[:] = [name for name in ALERTS if self._is_firing(name)]
            return bool(firing)

        self._stack.wait_until(is_any_firing, f"alert ({' or '.join(ALERTS)})", load_alert_wait())
        self._alerted_clock, self._alert_pause = time.monotonic(), self.paused_seconds
        fired_at = self._read_latest_trigger()
        if fired_at is None:
            raise DemoError("the trigger has no row although it fired")
        self._alerted_at = fired_at
        days = (fired_at.date() - self._mode.inject_start).days
        check(True, f"{' and '.join(firing)} fires, {days} simulated days after the shift")

    def check_capture_drop(self) -> None:
        """Step 5: the labels show that the champion misses the new fraud."""
        gauges = self._read_gauges()
        baseline = load_baseline(self._stack.mlflow_client, self._stack.model_name)
        limit = (1 - self._trigger_config.max_capture_drop) * baseline.capture_rate
        rate, count = gauges["capture_rate"], int(gauges["fraud_in_window"])
        if self._best_capture is None:
            raise DemoError("the capture rate before the drop is unknown")
        check(
            rate < limit and count >= self._trigger_config.min_fraud,
            f"capture_rate fell from {self._best_capture:.2f} to {rate:.2f}, below the limit of "
            f"{limit:.2f}, on {count} labelled frauds",
        )

    def retrain_and_start_canary(self) -> None:
        """Step 6: retrain until the gate passes, then shadow mode and the first canary share."""
        while not self._run_training():
            seen = self._read_latest_trigger()
            self._stream.send_until(
                partial(self._has_new_trigger, seen), self._mode.days_per_minute
            )
        events = self._stack.read_rollout_events
        self._stack.wait_until(lambda: bool(events()), "rollout", ROLLOUT_START_SECONDS)
        self._new_version = events()[0].model_version
        self._send_until_rollout_has(CANARY, FIRST_CANARY_PCT, "started")
        history = [(event.step, event.pct, event.result) for event in events()]
        check(
            history[:2] == [(SHADOW, 0, "started"), (SHADOW, 0, "passed")],
            f"version {self._new_version} passed the health check in shadow mode",
        )
        controls = read_rollout_controls(self._stack.redis_client)
        check(
            controls.canary_pct == FIRST_CANARY_PCT,
            f"it now decides {controls.canary_pct}% of the transactions",
        )

    def promote_and_recover(self) -> None:
        """Step 7: 50%, 100% and promotion, until labels show that the new model catches fraud."""
        full = self._send_until_rollout_has(CANARY, BUCKET_COUNT, "started")
        self._full_traffic_at = full.time
        paused = self.paused_seconds - self._alert_pause
        self._full_traffic_minutes = (time.monotonic() - self._alerted_clock - paused) / 60
        self._send_until_rollout_has(PROMOTE, 0, "promoted")
        check(
            self._stack.aliases.get(CHAMPION) == self._new_version,
            f"version {self._new_version} is the champion for 100% of the transactions",
        )
        # The window still holds fraud that version 1 missed, so the trigger would soon fire again.
        self._stack.stop_process(TRIGGER)
        enough = self._mode.min_recovery_fraud
        self._stream.send_until(
            lambda: self._measure_new_version().fraud_count >= enough, self._mode.days_per_minute
        )
        capture = self._measure_new_version()
        self._recovered_capture = capture.capture_rate
        baseline = load_baseline(self._stack.mlflow_client, self._stack.model_name)
        limit = (1 - self._trigger_config.max_capture_drop) * baseline.capture_rate
        check(
            capture.capture_rate >= limit and capture.capture_rate > self._lowest_capture,
            f"version {self._new_version} catches {capture.capture_rate:.0%} of the "
            f"{capture.fraud_count} labelled frauds it decided; the limit is {limit:.0%}, and the "
            f"lowest live rate was {self._lowest_capture:.0%}",
        )

    def send_malformed_messages(self) -> None:
        """Step 8: broken messages go to the dead letter queue and stop nothing."""
        dead, decided = self._stack.count_dead_letters(), self._count_decisions()
        corrupter = MessageCorrupter(self._stream.next_day, self._injection)
        sent = self._stream.send_day(self._mode.days_per_minute, corrupter)
        broken = corrupter.corrupted_count
        check(
            0 < broken == self._stack.count_dead_letters() - dead,
            f"all {broken} broken messages of {sent} went to transactions.dlq",
        )
        check(
            self._count_decisions() - decided == sent - broken,
            f"the other {sent - broken} were decided",
        )

    def roll_back_bad_challenger(self) -> None:
        """Step 9: a model that skipped the gate is stopped at the first canary share."""
        seen = self._stack.read_rollout_events()[-1].id
        self._stack.start_bad_challenger()
        self._stack.wait_until(
            lambda: bool(self._stack.read_rollout_events(seen)),
            "canary of the bad challenger",
            ROLLOUT_START_SECONDS,
        )
        end = self._send_until_rollout_has(STOP, 0, "rolled_back", seen)
        self._rollback_reason = end.reason or ""
        shares = {event.pct for event in self._stack.read_rollout_events(seen)}
        check(
            max(shares) == FIRST_CANARY_PCT,
            f"version {end.model_version} was rolled back at {max(shares)}%: {end.reason}",
        )
        check(
            self._stack.aliases.get(CHAMPION) == self._new_version,
            f"version {self._new_version} is still the champion",
        )
        controls = read_rollout_controls(self._stack.redis_client)
        check(controls == CHAMPION_ONLY, "the champion decides everything again")
        self._stack.wait_for_exit("bad_challenger", ROLLOUT_START_SECONDS)

    def result(self) -> DemoResult:
        """Collect the measured values. Only for a demo that has finished.

        Returns:
            The values for docs/results.md.
        """
        if self._full_traffic_at is None or self._best_capture is None:
            raise DemoError("the demo has not finished")
        return DemoResult(
            days_to_full_traffic=(self._full_traffic_at - self._alerted_at) / ONE_DAY,
            minutes_to_full_traffic=self._full_traffic_minutes,
            trainings=self._trainings,
            capture_before=self._best_capture,
            capture_lowest=self._lowest_capture,
            capture_after=self._recovered_capture,
            rollback_reason=self._rollback_reason,
        )

    def _run_training(self) -> bool:
        fired_at = self._read_latest_trigger()
        if fired_at is None:
            raise DemoError("no retraining was fired")
        self._trainings += 1
        results: list[tuple[str, str]] = []

        def has_result() -> bool:
            result = self._stack.read_gate_result(fired_at)
            results.extend([] if result is None else [result])
            return result is not None

        self._stack.wait_until(has_result, "result of the training", TRAINING_SECONDS)
        gate_result, reasons = results[-1]
        why = f" ({reasons})" if reasons else ""
        check(True, f"retraining of {fired_at.date()} finished; the gate says {gate_result}{why}")
        return gate_result == "passed"

    def _send_until_rollout_has(
        self, step: str, pct: int, result: str, after_id: int = 0
    ) -> RolloutEvent:
        found: list[RolloutEvent] = []

        def has_event() -> bool:
            for event in self._stack.read_rollout_events(after_id):
                if (event.step, event.pct, event.result) == (step, pct, result):
                    found.append(event)
                    return True
                if event.step == STOP:
                    raise DemoError(
                        f"version {event.model_version} was {event.result}: {event.reason}"
                    )
            return False

        self._stream.send_until(has_event, self._mode.rollout_days_per_minute)
        return found[0]

    def _wait_until_followed(self, latest: datetime) -> None:
        stack = self._stack
        stack.wait_until(lambda: stack.read_lag() == 0, "end of the backlog", FOLLOW_SECONDS)
        for port, gauge, window in (
            (LABEL_PORT, "live_measured_at_seconds", ONE_DAY),
            (DRIFT_PORT, "drift_measured_at_seconds", self._drift_window),
        ):
            passed = (latest - self._stream_start) // window
            if passed == 0:
                continue
            due = (self._stream_start + passed * window).timestamp()
            stack.wait_until(
                lambda port=port, gauge=gauge, due=due: (
                    stack.read_gauges(port).get(gauge, 0) >= due
                ),
                f"{gauge} of {latest.date()}",
                FOLLOW_SECONDS,
            )
        gauges = self._read_gauges()
        if gauges.get("fraud_in_window", 0) >= self._trigger_config.min_fraud:
            rate = gauges["capture_rate"]
            self._lowest_capture = min(self._lowest_capture, rate)
            if self._best_capture is None or rate > self._best_capture:
                self._best_capture = rate

    def _has_new_trigger(self, seen: datetime | None = None) -> bool:
        """Tell whether the trigger has fired since ``seen``; wait for it if it is about to."""
        gauges = self._read_gauges()
        times = [gauges[name] for name in gauges if name.endswith("_measured_at_seconds")]
        if not times:
            return False
        baseline = load_baseline(self._stack.mlflow_client, self._stack.model_name)
        signals = find_signals(gauges, baseline.capture_rate, self._trigger_config)
        now = datetime.fromtimestamp(max(times), UTC)
        cooldown = timedelta(days=self._trigger_config.cooldown_days)
        if not signals or (seen is not None and now - seen < cooldown):
            return False
        self._stack.wait_until(lambda: self._read_latest_trigger() != seen, "retrain trigger")
        report(f"the trigger fired on {now.date()} because of {', '.join(signals)}")
        return True

    def _measure_new_version(self) -> VersionCapture:
        now = datetime.fromtimestamp(self._read_gauges()["live_measured_at_seconds"], UTC)
        joined = join_released_labels(self._stack.connection, now, self._label_window)
        return compute_capture_by_version(joined).get(self._new_version, VersionCapture(0.0, 0))

    def _is_firing(self, alert: str) -> bool:
        expression = f'count(ALERTS{{alertname="{alert}", alertstate="firing"}})'
        return query_prometheus(self._stack.settings.prometheus_url, expression) is not None

    def _read_gauges(self) -> dict[str, float]:
        return self._stack.read_gauges(DRIFT_PORT) | self._stack.read_gauges(LABEL_PORT)

    def _read_latest_trigger(self) -> datetime | None:
        latest: datetime | None = self._stack.query_one(
            "SELECT max(fired_at) FROM retrain_triggers"
        )
        return latest

    def _count_decisions(self) -> int:
        return int(self._stack.query_one("SELECT count(*) FROM decisions"))


def load_alert_wait(path: Path = DEMO_CONFIG_PATH) -> float:
    """Read how long an alert may take.

    Args:
        path: YAML file with ``alert_wait_seconds``.

    Returns:
        Seconds of real time.
    """
    return float(yaml.safe_load(path.read_text(encoding="utf-8"))["alert_wait_seconds"])


def prepare_clean_state(stack: DemoStack) -> None:
    """Clear the state of an earlier run and make version 1 the champion, training it if needed.

    Args:
        stack: The running system.
    """
    stack.reset()
    if not stack.restore_first_champion(stack.model_name):
        report("training version 1; later runs reuse it")
        stack.train_first_champion()
