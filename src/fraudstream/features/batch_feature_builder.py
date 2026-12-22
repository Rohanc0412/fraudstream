"""Build the feature table that models are trained on.

Runs after ingestion. It passes every transaction, in event-time order, through the same feature
code as the scoring consumer. This upholds the rule of one home for feature logic, and a
transaction's features come from prior events only.

Usage: uv run python -m fraudstream.features.batch_feature_builder [--input PATH]
[--output-dir PATH] [--profile NAME]
"""

import argparse
import hashlib
from collections.abc import Sequence
from pathlib import Path

import pandas as pd

from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as DEFAULT_INPUT_PATH
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import DEFAULT_PROFILE, load_split_starts
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.features.state_store import InMemoryStore, process
from fraudstream.logging_config import get_logger

DEFAULT_OUTPUT_DIR = Path("data/processed/features")

ID_COLUMNS = ["trans_num", "ts", "card_id"]
LABEL_COLUMN = "is_fraud"
# What process reads. Passing only these keeps the label out of reach of the feature code.
EVENT_COLUMNS = ["card_id", "ts", "amt", "category", "lat", "long", "merch_lat", "merch_long"]


def compute_feature_table(transactions: pd.DataFrame) -> pd.DataFrame:
    """Compute the features of every transaction from the card's earlier ones.

    Args:
        transactions: Labelled rows that passed schemas.validate; not modified.

    Returns:
        One row per transaction, ordered by ts and then trans_num, with the columns trans_num, ts,
        card_id, FEATURE_NAMES and is_fraud.
    """
    ordered = transactions.sort_values(["ts", "trans_num"], ignore_index=True)
    identifiers, labels = ordered[ID_COLUMNS], ordered[LABEL_COLUMN]
    store = InMemoryStore()
    # Tuples, because one dictionary per row takes far more memory on the full data.
    feature_rows = [
        tuple(process(dict(zip(EVENT_COLUMNS, event, strict=True)), store).values())
        for event in ordered[EVENT_COLUMNS].itertuples(index=False, name=None)
    ]
    features = pd.DataFrame(feature_rows, columns=list(FEATURE_NAMES))
    return pd.concat([identifiers, features, labels], axis="columns")


def compute_cache_key(input_path: Path, profile: str) -> str:
    """Identify a feature table by the data and the split profile it was built for.

    The key does not cover the feature code, so a change there needs the old tables deleted.

    Args:
        input_path: Parquet file from ingestion.
        profile: Name of a set of boundaries in config/split.yaml.

    Returns:
        SHA-256 of the file contents, the profile name and its boundaries, in hexadecimal.

    Raises:
        ConfigurationError: If the profile is missing or invalid.
    """
    starts = load_split_starts(profile)
    with input_path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256")
    boundaries = [f"{name}={start.isoformat()}" for name, start in starts.items()]
    digest.update("\n".join([profile, *boundaries]).encode())
    return digest.hexdigest()


def build_features(
    input_path: Path = DEFAULT_INPUT_PATH,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    profile: str = DEFAULT_PROFILE,
) -> Path:
    """Write the feature table of a transaction file, unless it was built before.

    Args:
        input_path: Parquet file from ingestion.
        output_dir: Folder for feature tables; created if missing.
        profile: Name of a set of boundaries in config/split.yaml. It is part of the cache key
            only; the table always covers every row.

    Returns:
        Path of the Parquet file, which is named after its cache key.

    Raises:
        ConfigurationError: If the profile is missing or invalid.
        DataValidationError: If the transactions break TxnSchema.
    """
    logger = get_logger("batch_feature_builder")
    output_path = output_dir / f"{compute_cache_key(input_path, profile)}.parquet"
    if output_path.exists():
        logger.info("reused feature table", extra={"output": output_path.as_posix()})
        return output_path

    table = compute_feature_table(validate(pd.read_parquet(input_path)))
    output_dir.mkdir(parents=True, exist_ok=True)
    # The final name comes last, so an interrupted write is never taken for a cached table.
    partial_path = output_path.with_suffix(".partial")
    table.to_parquet(partial_path, index=False)
    partial_path.replace(output_path)
    logger.info("built feature table", extra={"rows": len(table), "output": output_path.as_posix()})
    return output_path


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line and build the feature table.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Build the feature table for training.")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT_PATH)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument(
        "--profile", default=DEFAULT_PROFILE, help="split boundaries in config/split.yaml"
    )
    options = parser.parse_args(arguments)
    build_features(options.input, options.output_dir, options.profile)


if __name__ == "__main__":
    main()
