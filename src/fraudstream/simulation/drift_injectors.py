"""Change the replayed stream from a chosen day on, to test how the system reacts to drift.

The transaction replayer calls this module between reading its split and sending it. Two injectors
change rows of the table, labels included, and one breaks messages just before they are sent. It
upholds the event-time rule: the start is a simulated day, a moved transaction stays on its day, and
changed rows are put back into event-time order. The seed is in the config, so runs are repeatable.
"""

import json
from datetime import date
from pathlib import Path
from typing import NamedTuple

import numpy as np
import pandas as pd
import yaml

from fraudstream.data.event_models import TransactionEvent
from fraudstream.data.schemas import AMOUNT_RANGE
from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH

TACTIC_SHIFT = "tactic_shift"
VOLUME_SPIKE = "volume_spike"
MALFORMED = "malformed"
INJECTOR_NAMES = (TACTIC_SHIFT, VOLUME_SPIKE, MALFORMED)

# What a converted row takes from a real fraud. The merchant belongs to the category.
FRAUD_ATTRIBUTES = ["category", "merchant", "amt"]
HOURS_PER_DAY = 24


class DriftInjectionConfig(NamedTuple):
    """Settings of the injectors.

    Attributes:
        seed: Seed of every random choice.
        shift_category_count: Number of low-fraud categories that tactic_shift moves fraud to.
        shift_start_hour: First hour of the day that tactic_shift moves fraud to.
        shift_end_hour: Hour of the day before which the moved fraud ends.
        shift_amount_factor: Factor on the amount of fraud in tactic_shift.
        spike_fraud_factor: Factor on the fraud rate in volume_spike.
        malformed_share: Share of the messages that malformed breaks.
    """

    seed: int
    shift_category_count: int
    shift_start_hour: int
    shift_end_hour: int
    shift_amount_factor: float
    spike_fraud_factor: float
    malformed_share: float


def load_injection_config(path: Path = MONITORING_CONFIG_PATH) -> DriftInjectionConfig:
    """Read the settings of the injectors.

    Args:
        path: YAML file with a ``drift_injection`` mapping.

    Returns:
        The settings.

    Raises:
        ConfigurationError: If a value is outside its range.
    """
    content = yaml.safe_load(path.read_text(encoding="utf-8"))["drift_injection"]
    config = DriftInjectionConfig(**content)
    is_valid = (
        config.shift_category_count >= 1
        and 0 <= config.shift_start_hour < config.shift_end_hour <= HOURS_PER_DAY
        and config.shift_amount_factor > 0
        and config.spike_fraud_factor > 1
        and 0 < config.malformed_share <= 1
    )
    if not is_valid:
        raise ConfigurationError(f"{path} has drift_injection values outside their range")
    return config


def inject_rows(
    name: str,
    transactions: pd.DataFrame,
    train: pd.DataFrame,
    start: date,
    config: DriftInjectionConfig,
) -> pd.DataFrame:
    """Apply an injector that changes rows.

    Args:
        name: TACTIC_SHIFT or VOLUME_SPIKE.
        transactions: Labelled rows in ts order; not modified.
        train: Labelled rows that show which categories had little fraud; not modified.
        start: First simulated day to change.
        config: Settings of the injectors.

    Returns:
        The same number of rows. Those before start come first and are unchanged; the others are
        ordered by ts, then trans_num, as ingestion orders them.

    Raises:
        DataValidationError: If there is no fraud from start on, or too few legitimate rows to
            convert.
        ValueError: If no injector that changes rows has this name.
    """
    is_before = transactions["ts"] < pd.Timestamp(start, tz="UTC")
    rows = transactions[~is_before]
    if not rows["is_fraud"].any():
        raise DataValidationError(f"there is no fraud from {start} on, which {name} needs")
    rng = np.random.default_rng(config.seed)
    if name == TACTIC_SHIFT:
        categories = find_low_fraud_categories(train, config.shift_category_count)
        changed = shift_tactic(rows, categories, config, rng)
    elif name == VOLUME_SPIKE:
        changed = spike_volume(rows, config.spike_fraud_factor, rng)
    else:
        raise ValueError(f"{name!r} does not change rows")
    return pd.concat([transactions[is_before], changed.sort_values(["ts", "trans_num"])])


def find_low_fraud_categories(transactions: pd.DataFrame, count: int) -> list[str]:
    """Find the categories with the lowest fraud rate.

    Args:
        transactions: Labelled rows; not modified.
        count: Number of categories to return.

    Returns:
        The categories, lowest rate first; equal rates in alphabetical order.
    """
    # groupby sorts by name, and a stable sort keeps that order for equal rates.
    fraud_rates = transactions.groupby("category")["is_fraud"].mean()
    return fraud_rates.sort_values(kind="stable").index[:count].tolist()


def shift_tactic(
    rows: pd.DataFrame,
    categories: list[str],
    config: DriftInjectionConfig,
    rng: np.random.Generator,
) -> pd.DataFrame:
    """Make fraud look ordinary: other categories, daytime and small amounts.

    Args:
        rows: Labelled rows; not modified.
        categories: Categories to choose from.
        config: Settings of the injectors.
        rng: Source of the random choices.

    Returns:
        The rows in their old order, with changed values in the fraud rows only.
    """
    fraud = rows[rows["is_fraud"] == 1]
    hours = rng.integers(config.shift_start_hour, config.shift_end_hour, len(fraud))
    moves = pd.to_timedelta(hours - fraud["ts"].dt.hour, unit="h")
    amounts = (fraud["amt"] * config.shift_amount_factor).round(2)
    return replace_rows(
        rows,
        move_in_time(fraud, moves).assign(
            category=rng.choice(categories, len(fraud)),
            amt=amounts.clip(lower=AMOUNT_RANGE["min_value"]),
        ),
    )


def spike_volume(rows: pd.DataFrame, factor: float, rng: np.random.Generator) -> pd.DataFrame:
    """Raise the fraud rate by turning legitimate rows of defrauded cards into fraud.

    Each converted row copies the category, merchant, amount and time of day of a random real fraud.
    It keeps its ID, its card and its day.

    Args:
        rows: Labelled rows with some fraud; not modified.
        factor: Factor on the number of fraud rows; above 1.
        rng: Source of the random choices.

    Returns:
        The rows in their old order, with changed values in the converted rows only.

    Raises:
        DataValidationError: If the defrauded cards have too few legitimate rows.
    """
    fraud = rows[rows["is_fraud"] == 1]
    candidates = rows[(rows["is_fraud"] == 0) & rows["card_id"].isin(fraud["card_id"])]
    count = round(len(fraud) * (factor - 1))
    if count > len(candidates):
        raise DataValidationError(
            f"{VOLUME_SPIKE} needs {count} legitimate rows of defrauded cards, "
            f"but there are only {len(candidates)}"
        )
    chosen = candidates.sample(count, random_state=rng)
    # Reindexed, so that pandas pairs each chosen row with one fraud row.
    examples = fraud.sample(count, replace=True, random_state=rng).set_index(chosen.index)
    moves = get_time_of_day(examples["ts"]) - get_time_of_day(chosen["ts"])
    converted = move_in_time(chosen, moves).assign(is_fraud=1)
    converted[FRAUD_ATTRIBUTES] = examples[FRAUD_ATTRIBUTES]
    return replace_rows(rows, converted)


def get_time_of_day(ts: "pd.Series[pd.Timestamp]") -> "pd.Series[pd.Timedelta]":
    """Compute the time since midnight.

    Args:
        ts: Event times in UTC.

    Returns:
        One duration below 24 hours per time.
    """
    return ts - ts.dt.normalize()


def move_in_time(rows: pd.DataFrame, moves: "pd.Series[pd.Timedelta]") -> pd.DataFrame:
    """Move transactions in time, with both of their time columns.

    Args:
        rows: Rows with ts and unix_time; not modified.
        moves: Whole seconds to add to each row, with the index of rows.

    Returns:
        The rows in their old order. The distance between ts and unix_time stays as it was, because
        in the Sparkov data unix_time is years behind.
    """
    return rows.assign(
        ts=(rows["ts"] + moves).astype(rows["ts"].dtype),
        unix_time=rows["unix_time"] + moves // pd.Timedelta(seconds=1),
    )


def replace_rows(rows: pd.DataFrame, changed: pd.DataFrame) -> pd.DataFrame:
    """Swap some rows of a table for changed versions.

    Args:
        rows: Rows with a unique index; not modified.
        changed: New versions of some of the rows, under the same index labels.

    Returns:
        Every row once, in the old order.
    """
    return pd.concat([rows.drop(changed.index), changed]).loc[rows.index]


class MessageCorrupter:
    """Turns events into messages, some of which the scoring consumer must reject.

    Attributes:
        corrupted_count: Number of messages broken so far.
    """

    def __init__(self, start: date, config: DriftInjectionConfig) -> None:
        """Prepare the random choices.

        Args:
            start: First simulated day with broken messages.
            config: Settings of the injectors.
        """
        self.corrupted_count = 0
        self._start = pd.Timestamp(start, tz="UTC")
        self._share = config.malformed_share
        self._rng = np.random.default_rng(config.seed)

    def __call__(self, event: TransactionEvent) -> str:
        """Write an event as JSON, or as something close to it.

        Args:
            event: Valid event.

        Returns:
            The body of the message. Before start it is always the unchanged event.
        """
        message = event.model_dump_json()
        if event.ts < self._start or self._rng.random() >= self._share:
            return message
        self.corrupted_count += 1
        return corrupt_message(message, self._rng)


def corrupt_message(message: str, rng: np.random.Generator) -> str:
    """Break a message in one of three ways, each equally likely.

    Args:
        message: Valid event as JSON.
        rng: Source of the random choices.

    Returns:
        The message without one field, with a value of the wrong type, or cut off in the middle.
    """
    kind = rng.choice(["missing_field", "wrong_type", "bad_json"])
    if kind == "bad_json":
        return message[: rng.integers(1, len(message))]
    body = json.loads(message)
    field = rng.choice(list(body))
    if kind == "missing_field":
        del body[field]
    else:
        # No field accepts a list. Text would not do, because Pydantic reads "5" as a number.
        body[field] = [body[field]]
    return json.dumps(body)
