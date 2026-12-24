"""Write transactions as request bodies for load_tests/score_endpoint.js.

The bodies are built like the messages of the replayer, so the load test sends what the scorer sees.

Usage: uv run python scripts/write_score_payloads.py --input PARQUET --output JSON [--count N]
"""

import argparse
import json
from collections.abc import Sequence
from pathlib import Path

import pandas as pd

from fraudstream.streaming.transaction_replayer import build_events

DEFAULT_COUNT = 1_000


def write_payloads(transactions: pd.DataFrame, path: Path, count: int) -> None:
    """Write the last transactions as a JSON list.

    Args:
        transactions: Rows in the form that ingestion writes.
        path: File to write.
        count: Number of transactions.
    """
    bodies = [event.model_dump(mode="json") for event in build_events(transactions.tail(count))]
    path.write_text(json.dumps(bodies), encoding="utf-8")


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line and write the file.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Write request bodies for POST /score.")
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--count", type=int, default=DEFAULT_COUNT)
    options = parser.parse_args(arguments)
    write_payloads(pd.read_parquet(options.input), options.output, options.count)


if __name__ == "__main__":
    main()
