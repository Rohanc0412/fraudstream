"""Check transaction tables before any later stage reads them.

Applies to the tables that ingestion writes, ahead of the time split, the batch feature builder and
the replayer. It upholds the event-time rule: rows must already be in event-time order, because
features may only use prior events. Single stream events are validated by event_models.py instead.
"""

from itertools import count
from pathlib import Path
from typing import Annotated

import pandas as pd
import pandera.pandas as pa
import yaml
from pandera.errors import SchemaErrors
from pandera.typing import Series

from fraudstream.exceptions import DataValidationError

CATEGORIES_PATH = Path("config/categories.yaml")
DEFAULT_REPORT_DIR = Path("logs/validation")

AMOUNT_RANGE = {"min_value": 0.01, "max_value": 50_000}
LATITUDE_RANGE = {"min_value": -90, "max_value": 90}
LONGITUDE_RANGE = {"min_value": -180, "max_value": 180}
BIRTH_DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"


def load_categories(path: Path = CATEGORIES_PATH) -> list[str]:
    """Read the allowed merchant categories.

    Args:
        path: YAML file with a ``categories`` list.

    Returns:
        The category names.
    """
    categories: list[str] = yaml.safe_load(path.read_text(encoding="utf-8"))["categories"]
    return categories


class TxnSchema(pa.DataFrameModel):
    """Contract for a table of transactions; columns not listed here are allowed.

    Every listed column must be present, except is_fraud, and must hold no missing values.
    """

    trans_num: Series[str] = pa.Field(unique=True)
    card_id: Series[str]
    ts: Series[Annotated[pd.DatetimeTZDtype, "us", "UTC"]]
    amt: Series[float] = pa.Field(in_range=AMOUNT_RANGE)
    category: Series[str] = pa.Field(isin=load_categories())
    lat: Series[float] = pa.Field(in_range=LATITUDE_RANGE)
    long: Series[float] = pa.Field(in_range=LONGITUDE_RANGE)
    merch_lat: Series[float] = pa.Field(in_range=LATITUDE_RANGE)
    merch_long: Series[float] = pa.Field(in_range=LONGITUDE_RANGE)
    city_pop: Series[int] = pa.Field(ge=0)
    dob: Series[str] = pa.Field(str_matches=BIRTH_DATE_PATTERN)
    # Unlabelled tables have no such column.
    is_fraud: Series[int] | None = pa.Field(isin=[0, 1])

    @pa.check("ts", name="ts_monotonic")
    @classmethod
    def is_not_before_previous_row(cls, ts: Series[pd.Timestamp]) -> "pd.Series[bool]":
        """Mark each row whose time is not earlier than the row before it."""
        # Negated, so the first row passes although it has no row to compare with.
        return ~(ts < ts.shift())


def validate(df: pd.DataFrame, report_dir: Path = DEFAULT_REPORT_DIR) -> pd.DataFrame:
    """Check a table of transactions against TxnSchema and report every problem at once.

    Args:
        df: Transactions in event-time order; not modified.
        report_dir: Folder for the failure report; created if missing.

    Returns:
        The validated table.

    Raises:
        DataValidationError: If any check fails. The message names each failed check with its
            number of failures and the path of the report.
    """
    try:
        return TxnSchema.validate(df, lazy=True)
    except SchemaErrors as error:
        failure_cases = error.failure_cases
        report_path = write_failure_report(failure_cases, report_name(df), report_dir)
        # Values stay out of the message because it can end up in logs.
        raise DataValidationError(
            f"{summarize_failures(failure_cases)}; see {report_path.as_posix()}"
        ) from None


def summarize_failures(failure_cases: pd.DataFrame) -> str:
    """List the failed checks with their number of failures.

    Args:
        failure_cases: Failure cases from Pandera.

    Returns:
        Text such as ``amt in_range(0.01, 50000): 1, card_id not_nullable: 2``.
    """
    # For a missing column, Pandera puts its name in "failure_case" and the schema in "column".
    is_missing_column = failure_cases["check"] == "column_in_dataframe"
    columns = failure_cases["column"].mask(is_missing_column, failure_cases["failure_case"])
    labels = columns.astype(str) + " " + failure_cases["check"]
    return ", ".join(
        f"{label}: {total}" for label, total in labels.value_counts(sort=False).items()
    )


def report_name(df: pd.DataFrame) -> str:
    """Name a report after the latest event time in the table.

    Args:
        df: The table that failed, whose ts column may itself be missing or malformed.

    Returns:
        A time such as ``20190301T235959Z``, or ``no-event-time`` if the table has none.
    """
    if "ts" in df and isinstance(df["ts"].dtype, pd.DatetimeTZDtype) and df["ts"].notna().any():
        latest: pd.Timestamp = df["ts"].max()
        return latest.tz_convert("UTC").strftime("%Y%m%dT%H%M%SZ")
    return "no-event-time"


def write_failure_report(failure_cases: pd.DataFrame, name: str, report_dir: Path) -> Path:
    """Write failure cases to a new CSV file without replacing an earlier report.

    Args:
        failure_cases: Failure cases from Pandera.
        name: File name without extension; a number is added if it is taken.
        report_dir: Folder for the report; created if missing.

    Returns:
        Path of the file written.
    """
    report_dir.mkdir(parents=True, exist_ok=True)
    for number in count(1):
        path = report_dir / (f"{name}.csv" if number == 1 else f"{name}-{number}.csv")
        try:
            failure_cases.to_csv(path, index=False, mode="x")
        except FileExistsError:
            continue
        break
    return path
