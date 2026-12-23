"""Tests for the event models."""

from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pytest
from pydantic import ValidationError

from fraudstream.data.event_models import TransactionEvent

pytestmark = pytest.mark.unit


@pytest.fixture
def row(clean: pd.DataFrame) -> dict[str, Any]:
    """One valid transaction without its label."""
    values: dict[str, Any] = clean.drop(columns="is_fraud").iloc[0].to_dict()
    return values


def test_transaction_event_fields_are_all_ingested_columns_except_label(
    clean: pd.DataFrame,
) -> None:
    assert set(TransactionEvent.model_fields) == set(clean.columns) - {"is_fraud"}


def test_transaction_event_json_round_trip_returns_equal_event(row: dict[str, Any]) -> None:
    event = TransactionEvent.model_validate(row)

    assert TransactionEvent.model_validate_json(event.model_dump_json()) == event


def test_transaction_event_other_timezone_is_converted_to_utc(row: dict[str, Any]) -> None:
    event = TransactionEvent.model_validate(row | {"ts": "2019-01-01T07:00:00-05:00"})

    assert event.ts == datetime(2019, 1, 1, 12, tzinfo=UTC)
    assert event.ts.tzinfo is UTC


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("is_fraud", 0, id="label"),
        pytest.param("card_id", "9999950187601656", id="raw card number"),
        pytest.param("ts", "2019-01-01T00:00:00", id="time without timezone"),
        pytest.param("amt", 0, id="amount too low"),
        pytest.param("amt", float("nan"), id="amount not a number"),
        pytest.param("category", "casino", id="unknown category"),
        pytest.param("lat", 91, id="latitude"),
        pytest.param("merch_long", -181, id="longitude"),
        pytest.param("dob", "20-10-1969", id="birth date"),
        pytest.param("trans_num", "", id="empty trans_num"),
        pytest.param("trans_num", "a\x00b", id="trans_num with NUL"),
        pytest.param("trans_num", "a" * 65, id="trans_num too long"),
        pytest.param("ts", "0001-01-01T00:00:00+05:00", id="time before year 1 in UTC"),
    ],
)
def test_transaction_event_invalid_field_is_rejected_without_its_value(
    row: dict[str, Any], field: str, value: object
) -> None:
    with pytest.raises(ValidationError) as error:
        TransactionEvent.model_validate(row | {field: value})

    assert [problem["loc"] for problem in error.value.errors()] == [(field,)]
    assert "input_value" not in str(error.value)
