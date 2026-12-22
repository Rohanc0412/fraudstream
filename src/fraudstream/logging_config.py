"""Structured JSON logging used by every component.

Each line on stderr is one JSON object with a component field, so logs from the scorer, API and
pipelines can be filtered the same way. Timestamps are wall-clock and describe the log line only;
event-time logic belongs to the simulation clock.
"""

import json
import logging
from datetime import UTC, datetime

ROOT_LOGGER_NAME = "fraudstream"
_STANDARD_RECORD_FIELDS = frozenset(logging.makeLogRecord({}).__dict__) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    """Format a log record as a single-line JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        """Serialize a record, including fields passed through ``extra``.

        Args:
            record: The log record to serialize.

        Returns:
            A JSON object with timestamp, level, component, message and any extra fields.
        """
        payload: dict[str, object] = {
            key: value
            for key, value in record.__dict__.items()
            if key not in _STANDARD_RECORD_FIELDS
        }
        payload.update(
            timestamp=datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            level=record.levelname,
            component=record.name.removeprefix(f"{ROOT_LOGGER_NAME}."),
            message=record.getMessage(),
        )
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(component: str) -> logging.Logger:
    """Return the JSON logger for a component.

    Args:
        component: Name written to the component field, such as ``scoring_consumer``.

    Returns:
        A logger that writes through the shared JSON handler.
    """
    root = logging.getLogger(ROOT_LOGGER_NAME)
    # Other tools may attach handlers to this logger, so look for the JSON one specifically.
    if not any(isinstance(handler.formatter, JsonFormatter) for handler in root.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        root.addHandler(handler)
        root.setLevel(logging.INFO)
        # The host process (uvicorn, Prefect) may configure the root logger; avoid double output.
        root.propagate = False
    return root.getChild(component)
