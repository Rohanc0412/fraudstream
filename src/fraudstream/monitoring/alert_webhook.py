"""Receive alerts from Alertmanager and write them to the log.

Runs inside the process of the retrain trigger, so that its log shows alerts next to its own
decisions. It only informs: it has no access to the trigger or the training pipeline, because the
trigger decides from the gauges alone. The limits of the alerts are in config/monitoring.yaml.
"""

import logging
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from typing import Literal

import yaml
from pydantic import BaseModel, ValidationError

from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH, PIPELINE_HOST

ALERTS_PATH = "/alerts"
# Far more than Alertmanager sends for the few alerts there are.
MAX_BODY_BYTES = 1_000_000
REQUEST_TIMEOUT_SECONDS = 10


class Alert(BaseModel):
    """One alert in a notification.

    Attributes:
        status: Whether the alert started or ended.
        labels: Labels of the alert, among them ``alertname``.
        annotations: Texts for people, among them ``summary``.
    """

    status: Literal["firing", "resolved"]
    labels: dict[str, str]
    annotations: dict[str, str] = {}


class AlertNotification(BaseModel):
    """The part of Alertmanager's webhook message that is used.

    Attributes:
        alerts: Every alert of the group.
    """

    alerts: list[Alert]


class AlertRequestHandler(BaseHTTPRequestHandler):
    """Answers the requests of Alertmanager."""

    timeout = REQUEST_TIMEOUT_SECONDS

    def do_POST(self) -> None:
        """Log each alert of a notification; an invalid request changes nothing."""
        length = self.headers.get("Content-Length", "")
        if not length.isdecimal() or int(length) > MAX_BODY_BYTES:
            self.send_error(HTTPStatus.BAD_REQUEST)
            return
        # Read before any other answer: closing a connection with unread data can reset it, and the
        # sender then never sees the answer.
        body = self.rfile.read(int(length))
        if self.path != ALERTS_PATH:
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        try:
            notification = AlertNotification.model_validate_json(body)
        except ValidationError as error:
            get_logger("alert_webhook").warning(
                "rejected notification", extra={"problem_count": error.error_count()}
            )
            self.send_error(HTTPStatus.BAD_REQUEST)
            return
        for alert in notification.alerts:
            log_alert(alert)
        self.send_response(HTTPStatus.NO_CONTENT)
        self.end_headers()

    def log_message(self, *_: object) -> None:
        """Keep the server's own request log, which is not JSON, out of stderr."""


def log_alert(alert: Alert) -> None:
    """Write one alert to the log.

    Args:
        alert: Alert that started or ended.
    """
    get_logger("alert_webhook").log(
        logging.WARNING if alert.status == "firing" else logging.INFO,
        "alert %s",
        alert.status,
        extra={"labels": alert.labels, "summary": alert.annotations.get("summary")},
    )


def load_webhook_port(path: Path = MONITORING_CONFIG_PATH) -> int:
    """Read the port on which alerts arrive.

    Args:
        path: YAML file with ``alerts.webhook_port``.

    Returns:
        The port.
    """
    return int(yaml.safe_load(path.read_text(encoding="utf-8"))["alerts"]["webhook_port"])


def serve_alert_webhook(port: int, host: str = PIPELINE_HOST) -> ThreadingHTTPServer:
    """Receive alerts in a background thread that ends with the process.

    Args:
        port: Port to listen on; 0 picks a free one.
        host: Address to listen on.

    Returns:
        The running server.

    Raises:
        OSError: If the port is in use.
    """
    server = ThreadingHTTPServer((host, port), AlertRequestHandler)
    Thread(target=server.serve_forever, daemon=True).start()
    return server
