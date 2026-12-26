"""Tests for the alert receiver, and for the alert files that repeat numbers of the config."""

import http.client
import json
import re
import urllib.error
import urllib.request
from collections.abc import Iterator
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
import yaml

from fraudstream.monitoring import alert_webhook
from fraudstream.monitoring.alert_webhook import load_webhook_port, serve_alert_webhook
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH
from fraudstream.monitoring.retrain_trigger import load_trigger_config

pytestmark = pytest.mark.unit

RULES_PATH = Path("observability/prometheus/alert_rules.yml")
ALERTMANAGER_PATH = Path("observability/prometheus/alertmanager.yml")
# Whole numbers in names, such as p99, are left out; 10m is a number with its unit.
NUMBER = re.compile(r"(?<![\w.])\d+(?:\.\d+)?[smhd]?(?![\w.])")
FIRING = {
    "status": "firing",
    "labels": {"alertname": "DriftHigh", "severity": "warning"},
    "annotations": {"summary": "Drift"},
}


def read_yaml(path: Path) -> Any:
    """Read a configuration file."""
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.fixture
def server() -> Iterator[ThreadingHTTPServer]:
    """The receiver on a free port."""
    server = serve_alert_webhook(0)
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def logger(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Stands for the log."""
    logger = Mock()
    monkeypatch.setattr(alert_webhook, "get_logger", lambda _: logger)
    return logger


def post(server: ThreadingHTTPServer, body: bytes, path: str = "/alerts") -> int:
    """Send a request and return the status of the answer."""
    url = f"http://127.0.0.1:{server.server_address[1]}{path}"
    try:
        with urllib.request.urlopen(url, data=body, timeout=5) as response:
            return int(response.status)
    except urllib.error.HTTPError as error:
        return error.code


def test_webhook_logs_every_alert_of_a_notification(
    server: ThreadingHTTPServer, logger: Mock
) -> None:
    body = json.dumps({"version": "4", "alerts": [FIRING, {**FIRING, "status": "resolved"}]})

    status = post(server, body.encode())

    assert status == 204
    assert [call.args[2] for call in logger.log.call_args_list] == ["firing", "resolved"]
    extra = {"labels": FIRING["labels"], "summary": "Drift"}
    assert all(call.kwargs == {"extra": extra} for call in logger.log.call_args_list)


@pytest.mark.parametrize(
    ("body", "path", "status"),
    [
        (b"{}", "/alerts", 400),
        (b"not json", "/alerts", 400),
        (b'{"alerts": []}', "/retrain", 404),
    ],
)
def test_webhook_invalid_request_is_rejected(
    server: ThreadingHTTPServer, logger: Mock, body: bytes, path: str, status: int
) -> None:
    assert post(server, body, path) == status
    logger.log.assert_not_called()


def test_webhook_body_above_limit_is_rejected_unread(
    server: ThreadingHTTPServer, logger: Mock
) -> None:
    connection = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
    connection.putrequest("POST", "/alerts")
    connection.putheader("Content-Length", str(alert_webhook.MAX_BODY_BYTES + 1))
    connection.endheaders()

    # Answers although the announced body never comes.
    assert connection.getresponse().status == 400
    connection.close()
    logger.log.assert_not_called()


def test_alert_rules_have_the_limits_of_the_config() -> None:
    trigger = load_trigger_config()
    alerts = read_yaml(MONITORING_CONFIG_PATH)["alerts"]
    window = f"{alerts['window_minutes']}m"
    expected = {
        "DriftHigh": [trigger.max_drift_share, trigger.max_score_psi],
        "CaptureDrop": [1, trigger.max_capture_drop, trigger.min_fraud],
        "CanaryDeclineSpike": [
            *(window, window, window, 0, window),
            *(alerts["max_decline_increase"], window, alerts["min_canary_decisions"]),
        ],
        "ScorerErrors": [window, alerts["max_scorer_errors"]],
        "ScorerDown": [0, f"{alerts['scorer_down_minutes']}m"],
    }

    (group,) = read_yaml(RULES_PATH)["groups"]

    found = {
        rule["alert"]: NUMBER.findall(f"{rule['expr']} {rule.get('for', '')}")
        for rule in group["rules"]
    }
    assert found == {
        name: [str(number) for number in numbers] for name, numbers in expected.items()
    }


def test_alertmanager_sends_to_the_port_of_the_config() -> None:
    (receiver,) = read_yaml(ALERTMANAGER_PATH)["receivers"]

    (webhook,) = receiver["webhook_configs"]

    assert webhook["url"] == f"http://host.docker.internal:{load_webhook_port()}/alerts"
