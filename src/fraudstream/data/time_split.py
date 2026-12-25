"""Divide transactions into train, val, holdout and replay periods.

Runs after ingestion and validation: training reads the first three splits and the replayer streams
the last. It upholds the rule that splits are by event time, never random, so no model is trained
on transactions that happen after the ones it is judged on.
"""

from collections.abc import Mapping
from datetime import datetime
from itertools import pairwise
from pathlib import Path
from typing import NamedTuple

import pandas as pd
import yaml

from fraudstream.exceptions import ConfigurationError, DataValidationError

SPLIT_CONFIG_PATH = Path("config/split.yaml")
DEFAULT_PROFILE = "sparkov"
SPLIT_NAMES = ("train", "val", "holdout", "replay")


class RecentWindow(NamedTuple):
    """Lengths in event time of the data for a retraining.

    Attributes:
        window_months: Months in train, val and holdout together.
        val_days: Days in val, right before holdout.
        holdout_days: Days in holdout, the latest ones.
    """

    window_months: int
    val_days: int
    holdout_days: int


def load_split_starts(profile: str, path: Path = SPLIT_CONFIG_PATH) -> dict[str, pd.Timestamp]:
    """Read the start of each split.

    Args:
        profile: Name of a set of boundaries in the file.
        path: YAML file with a ``profiles`` mapping.

    Returns:
        Start times in UTC keyed by split name, earliest first.

    Raises:
        ConfigurationError: If the profile does not exist, or its splits are not exactly
            SPLIT_NAMES in strictly increasing time order.
    """
    profiles = yaml.safe_load(path.read_text(encoding="utf-8"))["profiles"]
    if profile not in profiles:
        raise ConfigurationError(f"{path} has no profile {profile!r}; it has {', '.join(profiles)}")
    starts = {name: pd.Timestamp(day, tz="UTC") for name, day in profiles[profile].items()}
    is_ordered = all(earlier < later for earlier, later in pairwise(starts.values()))
    if tuple(starts) != SPLIT_NAMES or not is_ordered:
        raise ConfigurationError(
            f"profile {profile!r} in {path} must list {', '.join(SPLIT_NAMES)} in time order"
        )
    return starts


def split_by_time(df: pd.DataFrame, profile: str) -> dict[str, pd.DataFrame]:
    """Assign every transaction to one split by its event time.

    Args:
        df: Transactions that passed schemas.validate; not modified.
        profile: Name of a set of boundaries in config/split.yaml.

    Returns:
        One table per split, keyed by the names in SPLIT_NAMES. Rows keep their order and index.

    Raises:
        ConfigurationError: If the profile is missing or invalid.
        DataValidationError: If a row has no time or one before the first split, or if a split
            would be empty, which usually means the profile does not fit the data.
    """
    starts = load_split_starts(profile)
    event_times = df["ts"]
    # Negated, so missing times count as well.
    unassigned_count = int((~(event_times >= starts["train"])).sum())
    if unassigned_count:
        raise DataValidationError(f"{unassigned_count} rows have no ts or one before train starts")

    splits = _divide(df, starts)
    empty_names = [name for name, split in splits.items() if split.empty]
    if empty_names:
        raise DataValidationError(f"profile {profile!r} leaves empty: {', '.join(empty_names)}")
    return splits


def split_recent(df: pd.DataFrame, end: datetime, window: RecentWindow) -> dict[str, pd.DataFrame]:
    """Divide the latest months into train, val and holdout, for a retraining.

    Args:
        df: Rows with a UTC ts; not modified. Rows outside the window are left out.
        end: Latest event time to use, which is included.
        window: Lengths of the window and of its last two splits.

    Returns:
        One table per split, without replay. Rows keep their order and index.

    Raises:
        DataValidationError: If a split would be empty.
    """
    last = pd.Timestamp(end)
    holdout = last - pd.Timedelta(days=window.holdout_days)
    starts = {
        "train": last - pd.DateOffset(months=window.window_months),
        "val": holdout - pd.Timedelta(days=window.val_days),
        "holdout": holdout,
    }
    splits = _divide(df[df["ts"] <= last], starts)
    empty_names = [name for name, split in splits.items() if split.empty]
    if empty_names:
        raise DataValidationError(f"the months until {end} leave empty: {', '.join(empty_names)}")
    return splits


def _divide(df: pd.DataFrame, starts: Mapping[str, pd.Timestamp]) -> dict[str, pd.DataFrame]:
    # A split ends where the next one starts, and the last one has no end.
    ends = [*list(starts.values())[1:], None]
    splits = {}
    for (name, start), end in zip(starts.items(), ends, strict=True):
        is_in_split = df["ts"] >= start
        if end is not None:
            is_in_split &= df["ts"] < end
        splits[name] = df[is_in_split]
    return splits
