"""Tests for the request bodies of the API load test."""

import json
from pathlib import Path

import pandas as pd
import pytest

from fraudstream.data.event_models import TransactionEvent
from scripts import write_score_payloads


@pytest.mark.unit
def test_main_writes_last_transactions_as_valid_events(clean: pd.DataFrame, tmp_path: Path) -> None:
    source, output = tmp_path / "transactions.parquet", tmp_path / "payloads.json"
    clean.head(50).to_parquet(source, index=False)

    write_score_payloads.main(["--input", str(source), "--output", str(output), "--count", "5"])

    events = [TransactionEvent.model_validate(body) for body in json.loads(output.read_text())]
    assert [event.trans_num for event in events] == list(clean["trans_num"].iloc[45:50])
