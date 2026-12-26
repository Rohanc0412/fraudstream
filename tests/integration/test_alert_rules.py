"""Integration test: when the alerts fire, checked with promtool and with a scorer that dies."""

from pathlib import Path
from typing import Any

import pytest
import yaml

from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH
from fraudstream.monitoring.retrain_trigger import find_signals, load_trigger_config
from tests.fixtures.isolated_prometheus import list_firing_alerts
from tests.fixtures.isolated_scorer import Scorer, run_docker, wait_until

pytestmark = pytest.mark.integration

TRIGGER = load_trigger_config()
ALERTS = yaml.safe_load(MONITORING_CONFIG_PATH.read_text(encoding="utf-8"))["alerts"]
BASELINE = 0.95
LOWEST_CAPTURE = (1 - TRIGGER.max_capture_drop) * BASELINE
CLEAN = {
    "drift_share": 0.33,
    "score_psi": 0.01,
    "capture_rate": 0.95,
    "fraud_in_window": TRIGGER.min_fraud,
}
# Changed gauges by the name of the case. NaN is what a gauge shows while its value is unknown.
GAUGE_CASES = {
    "clean": {},
    "drift share at limit": {"drift_share": TRIGGER.max_drift_share},
    "drift share above limit": {"drift_share": TRIGGER.max_drift_share + 0.001},
    "score psi at limit": {"score_psi": TRIGGER.max_score_psi},
    "score psi above limit": {"score_psi": TRIGGER.max_score_psi + 0.001},
    "capture above limit": {"capture_rate": LOWEST_CAPTURE + 0.001},
    "capture below limit": {"capture_rate": LOWEST_CAPTURE - 0.001},
    "capture of too few frauds": {"capture_rate": 0.1, "fraud_in_window": TRIGGER.min_fraud - 1},
    "drift and capture": {"score_psi": 1.5, "capture_rate": 0.1},
    "unknown": dict.fromkeys(CLEAN, float("nan")),
}
ALERT_BY_SIGNAL = {
    "drift_share": "DriftHigh",
    "score_psi": "DriftHigh",
    "capture_rate": "CaptureDrop",
}
SCORER_UP = {'up{job="scorer", instance="a"}': "1x30"}
MINUTES = ALERTS["window_minutes"]


def make_case(name: str, series: dict[str, str], alerts: set[str]) -> dict[str, Any]:
    """A promtool test: these alerts, and no others, fire after 20 minutes of the series."""
    return {
        "name": name,
        "interval": "1m",
        "input_series": [{"series": key, "values": values} for key, values in series.items()],
        "promql_expr_test": [
            {
                "expr": 'count by (alertname) (ALERTS{alertstate="firing"})',
                "eval_time": "20m",
                "exp_samples": [
                    {"labels": f'{{alertname="{alert}"}}', "value": 1} for alert in sorted(alerts)
                ],
            }
        ],
    }


def make_gauge_case(name: str, changes: dict[str, float]) -> dict[str, Any]:
    """The alerts must agree with the signals of the retrain trigger for the same gauges."""
    gauges = CLEAN | changes
    known = {key: value for key, value in gauges.items() if value == value}
    alerts = {ALERT_BY_SIGNAL[signal] for signal in find_signals(known, BASELINE, TRIGGER)}
    shown = gauges | {"capture_rate_baseline": BASELINE}
    # promtool reads only the spelling NaN, and cannot repeat it with x30.
    series = {
        f'{key}{{job="pipeline"}}': "NaN " * 30 if value != value else f"{value}x30"
        for key, value in shown.items()
    }
    return make_case(name, SCORER_UP | series, alerts)


def make_canary_case(
    name: str, decisions: float, decline_increase: float, alerts: set[str], champion: float = 0.0
) -> dict[str, Any]:
    """The challenger makes this many decisions per window, the champion ten times as many."""
    series = {}
    for role, count, share in (
        ("champion", 10 * decisions, champion),
        ("challenger", decisions, champion + decline_increase),
    ):
        for decision, part in (("decline", share), ("approve", 1 - share)):
            # A counter that has never counted has no series.
            if part:
                key = f'decisions_total{{model_role="{role}", decision="{decision}"}}'
                series[key] = f"0+{count * part / MINUTES}x30"
    return make_case(name, SCORER_UP | series, alerts)


def make_error_case(name: str, errors: float, alerts: set[str]) -> dict[str, Any]:
    """The scorer survives this many errors per window."""
    series = {'scoring_errors_total{kind="model_refresh"}': f"0+{errors / MINUTES}x30"}
    return make_case(name, SCORER_UP | series, alerts)


def test_alert_rules_fire_beyond_the_limits_of_the_config(tmp_path: Path) -> None:
    enough, limit = 1.1 * ALERTS["min_canary_decisions"], ALERTS["max_decline_increase"]
    spike = {"CanaryDeclineSpike"}
    cases = [make_gauge_case(name, changes) for name, changes in GAUGE_CASES.items()]
    cases += [
        make_canary_case("canary above limit", enough, 1.1 * limit, spike),
        make_canary_case("canary above declining champion", enough, 1.1 * limit, spike, 0.05),
        make_canary_case("canary below limit", enough, 0.9 * limit, set(), 0.05),
        make_canary_case("canary without declines", enough, 0, set()),
        make_canary_case("canary with few decisions", 0.8 * enough, 0.5, set()),
        make_error_case("errors above limit", 1.2 * ALERTS["max_scorer_errors"], {"ScorerErrors"}),
        make_error_case("errors below limit", 0.8 * ALERTS["max_scorer_errors"], set()),
        make_case("scorer down", {'up{job="scorer"}': "1x10 0x20"}, {"ScorerDown"}),
        make_case("scorer missing", {'up{job="scorer"}': "1x10 stale"}, {"ScorerDown"}),
        make_case("scorer just down", {'up{job="scorer"}': "1x19 0x10"}, set()),
    ]
    path = tmp_path / "cases.yml"
    content = {"rule_files": ["/etc/prometheus/alert_rules.yml"], "tests": cases}
    path.write_text(yaml.safe_dump(content, sort_keys=False), encoding="utf-8")

    # Fails, and prints the differing cases, if promtool finds any.
    run_docker(
        *("compose", "run", "--rm", "--no-deps", "--entrypoint", "promtool"),
        *("--volume", f"{path.as_posix()}:/tmp/cases.yml:ro"),
        *("prometheus", "test", "rules", "/tmp/cases.yml"),  # noqa: S108 - in the container
    )


def test_scorer_down_fires_after_scorer_dies(scorer: Scorer, isolated_prometheus: str) -> None:
    assert "ScorerDown" not in list_firing_alerts(isolated_prometheus)

    run_docker("kill", scorer.container)

    wait_until(lambda: "ScorerDown" in list_firing_alerts(isolated_prometheus), "ScorerDown")
