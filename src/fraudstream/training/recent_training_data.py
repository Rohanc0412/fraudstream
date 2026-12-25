"""Collect the rows for a retraining: what the scorer saw lately, with the labels known by then.

The training pipeline calls this module when the retrain trigger has fired. Days that the scorer has
handled come from the decisions table, because the live stream can differ from the ingested file.
Earlier days come from the feature table. It upholds the event-time rule: a row counts only if its
label had been released by the time of the trigger.
"""

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg
import yaml

from fraudstream.data.time_split import RecentWindow
from fraudstream.exceptions import ConfigurationError
from fraudstream.features.batch_feature_builder import LABEL_COLUMN
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.training.train_baseline import MODEL_CONFIG_PATH

SELECT_FIRST_DECISION = "SELECT min(ts) FROM decisions"
SELECT_LABELLED = """
    SELECT decisions.ts, labels.is_fraud, decisions.features
    FROM decisions JOIN labels USING (trans_num)
    WHERE labels.source = 'chargeback' AND labels.available_at <= %s
    ORDER BY decisions.ts, decisions.trans_num
"""
TRAINING_COLUMNS = ["ts", LABEL_COLUMN, *FEATURE_NAMES]


def load_recent_window(path: Path = MODEL_CONFIG_PATH) -> RecentWindow:
    """Read how much data a retraining uses.

    Args:
        path: YAML file with a ``retraining`` mapping.

    Returns:
        The lengths.

    Raises:
        ConfigurationError: If a length is not positive.
    """
    window = RecentWindow(**yaml.safe_load(path.read_text(encoding="utf-8"))["retraining"])
    if min(window) <= 0:
        raise ConfigurationError(f"{path} needs retraining values above 0")
    return window


def collect_labelled_rows(
    connection: psycopg.Connection, history: pd.DataFrame, now: datetime, label_delay: timedelta
) -> pd.DataFrame:
    """Join everything whose label is known at a point in event time.

    Args:
        connection: Open connection to the database with the decisions and labels tables.
        history: Feature table of the ingested transactions; not modified. Only its rows from
            before the first decision are used.
        now: Event time.
        label_delay: Event time from a transaction until its label is released. The labels table
            has no rows for the history, so the delay is applied to it here.

    Returns:
        Rows in event-time order with the columns TRAINING_COLUMNS.
    """
    with connection.transaction():
        row = connection.execute(SELECT_FIRST_DECISION).fetchone()
        scored = connection.execute(SELECT_LABELLED, (now,)).fetchall()
    first_decision = None if row is None else row[0]
    is_used = history["ts"] <= now - label_delay
    if first_decision is not None:
        is_used &= history["ts"] < first_decision
    earlier = history.loc[is_used, TRAINING_COLUMNS]
    if not scored:
        return earlier
    times, labels, features = zip(*scored, strict=True)
    recent = pd.DataFrame(features, columns=list(FEATURE_NAMES)).assign(
        ts=pd.to_datetime(list(times), utc=True).astype(history["ts"].dtype),
        **{LABEL_COLUMN: [int(is_fraud) for is_fraud in labels]},
    )
    return pd.concat([earlier, recent[TRAINING_COLUMNS]], ignore_index=True)
