"""Turn the downloaded Sparkov CSV files into one pseudonymized Parquet file.

First step of the pipeline: the time split, the batch feature builder and the replayer all read its
output. It upholds the rule that no raw card number exists outside data/raw. Cards are identified by
card_id from here on, and rows are in event-time order.

Usage: uv run python -m fraudstream.data.ingest [--input PATH ...] [--output PATH]
"""

import argparse
import hashlib
import hmac
from collections.abc import Sequence
from pathlib import Path

import pandas as pd

from fraudstream.exceptions import DataValidationError
from fraudstream.logging_config import get_logger
from fraudstream.settings import Settings

DEFAULT_INPUT_PATHS = (Path("data/raw/fraudTrain.csv"), Path("data/raw/fraudTest.csv"))
DEFAULT_OUTPUT_PATH = Path("data/processed/transactions.parquet")

SOURCE_TIME_COLUMN = "trans_date_trans_time"
SOURCE_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
PERSONAL_COLUMNS = ("cc_num", "first", "last", "street")
REQUIRED_COLUMNS = frozenset({SOURCE_TIME_COLUMN, "trans_num", *PERSONAL_COLUMNS})
# The real files start with an unnamed row number that restarts in each file.
ROW_NUMBER_COLUMN = "Unnamed: 0"


def compute_card_id(card_number: str, salt: str) -> str:
    """Derive the pseudonymous identifier of a card.

    Args:
        card_number: Raw card number, digits only.
        salt: Secret key; the same salt always gives the same identifier.

    Returns:
        HMAC-SHA256 of the card number, as 64 hexadecimal characters.
    """
    return hmac.new(salt.encode(), card_number.encode(), hashlib.sha256).hexdigest()


def read_transactions(path: Path) -> pd.DataFrame:
    """Read one Sparkov CSV file.

    Args:
        path: CSV file with the Sparkov columns.

    Returns:
        The rows without the row number column; card numbers are text.

    Raises:
        DataValidationError: If a column that ingestion needs is missing.
    """
    # As a number, a card number could lose leading zeros or precision, which changes its card_id.
    # The default float parser can be off in the last digit, depending on the pandas version.
    transactions = pd.read_csv(path, dtype={"cc_num": "str"}, float_precision="round_trip")
    missing_columns = REQUIRED_COLUMNS - set(transactions.columns)
    if missing_columns:
        raise DataValidationError(f"{path} lacks columns: {', '.join(sorted(missing_columns))}")
    return transactions.drop(columns=ROW_NUMBER_COLUMN, errors="ignore")


def pseudonymize_transactions(transactions: pd.DataFrame, salt: str) -> pd.DataFrame:
    """Replace personal data with card_id, parse event times and sort.

    Args:
        transactions: Rows with the Sparkov columns; not modified.
        salt: Secret key for card_id.

    Returns:
        The same number of rows ordered by ts, then trans_num. The columns ts (UTC) and card_id
        come first and replace the source time and the personal columns.

    Raises:
        DataValidationError: If a card number is not made of digits, a time cannot be parsed, or
            a trans_num is missing or repeated.
    """
    card_numbers = transactions["cc_num"]
    invalid_count = int((~card_numbers.str.fullmatch(r"[0-9]+", na=False)).sum())
    if invalid_count:
        # The values stay out of the message because it can end up in logs.
        raise DataValidationError(f"{invalid_count} rows have a cc_num that is not all digits")
    if transactions["trans_num"].isna().any() or transactions["trans_num"].duplicated().any():
        raise DataValidationError("trans_num has missing or repeated values")
    event_times = pd.to_datetime(
        transactions[SOURCE_TIME_COLUMN], format=SOURCE_TIME_FORMAT, utc=True, errors="coerce"
    )
    if event_times.isna().any():
        raise DataValidationError(f"{SOURCE_TIME_COLUMN} has missing or malformed values")

    card_ids = {number: compute_card_id(number, salt) for number in card_numbers.unique()}
    result = transactions.drop(columns=[SOURCE_TIME_COLUMN, *PERSONAL_COLUMNS])
    # The default unit depends on the pandas version; TxnSchema requires microseconds.
    result.insert(0, "ts", event_times.dt.as_unit("us"))
    result.insert(1, "card_id", card_numbers.map(card_ids))
    return result.sort_values(["ts", "trans_num"], ignore_index=True)


def ingest(paths: Sequence[Path], out_path: Path, salt: str) -> int:
    """Combine Sparkov CSV files into one pseudonymized Parquet file.

    Args:
        paths: CSV files to combine, in any order.
        out_path: Parquet file to create or overwrite; missing folders are created.
        salt: Secret key for card_id.

    Returns:
        Number of rows written, equal to the number of rows read.

    Raises:
        DataValidationError: If a file lacks a column or holds invalid values.
    """
    source = pd.concat([read_transactions(path) for path in paths], ignore_index=True)
    transactions = pseudonymize_transactions(source, salt)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    transactions.to_parquet(out_path, index=False)
    return len(transactions)


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line and ingest the files.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Ingest the Sparkov CSV files into Parquet.")
    parser.add_argument("--input", type=Path, nargs="+", default=DEFAULT_INPUT_PATHS)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH)
    options = parser.parse_args(arguments)

    salt = Settings().card_id_salt.get_secret_value()
    row_count = ingest(options.input, options.output, salt)
    get_logger("ingest").info(
        "ingested transactions", extra={"rows": row_count, "output": options.output.as_posix()}
    )


if __name__ == "__main__":
    main()
