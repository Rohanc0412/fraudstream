"""Tests for JSON logging."""

import io
import json
import logging
from collections.abc import Iterator

import pytest

from fraudstream.logging_config import ROOT_LOGGER_NAME, JsonFormatter, get_logger


def find_json_handlers() -> list[logging.Handler]:
    """Return the shared JSON handlers, leaving out those pytest attaches."""
    handlers = logging.getLogger(ROOT_LOGGER_NAME).handlers
    return [handler for handler in handlers if isinstance(handler.formatter, JsonFormatter)]


@pytest.fixture
def log_output() -> Iterator[io.StringIO]:
    """Redirect the shared handler to a buffer for one test."""
    get_logger("setup")
    handler = find_json_handlers()[0]
    assert isinstance(handler, logging.StreamHandler)
    buffer = io.StringIO()
    original_stream = handler.setStream(buffer)
    yield buffer
    handler.setStream(original_stream)


@pytest.mark.unit
def test_get_logger_output_is_json_with_component(log_output: io.StringIO) -> None:
    get_logger("scoring_consumer").info("scored %d events", 3)

    entry = json.loads(log_output.getvalue())
    assert entry["component"] == "scoring_consumer"
    assert entry["message"] == "scored 3 events"
    assert entry["level"] == "INFO"


@pytest.mark.unit
def test_get_logger_extra_fields_are_included(log_output: io.StringIO) -> None:
    get_logger("api").info("scored", extra={"trans_num": "abc", "model_version": 7})

    entry = json.loads(log_output.getvalue())
    assert (entry["trans_num"], entry["model_version"]) == ("abc", 7)


@pytest.mark.unit
def test_get_logger_exception_stays_on_one_line(log_output: io.StringIO) -> None:
    try:
        raise ValueError("bad amount")
    except ValueError:
        get_logger("api").exception("scoring failed")

    assert log_output.getvalue().count("\n") == 1
    assert "ValueError: bad amount" in json.loads(log_output.getvalue())["exception"]


@pytest.mark.unit
def test_get_logger_called_twice_adds_one_handler() -> None:
    get_logger("api")
    get_logger("api")

    assert len(find_json_handlers()) == 1
