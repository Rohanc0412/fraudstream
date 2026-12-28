"""Prepare the folder in which the pipelines of the demo run.

Every pipeline reads config/ and data/ relative to its working directory. The demo gives them a
folder with a changed copy of config/ and with its own transactions, so the normal code runs with
short windows and needs no switch for a demo. The scorer container gets the same config folder.
"""

import json
import shutil
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any, NamedTuple

import pandas as pd
import yaml

from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as TRANSACTIONS_PATH
from fraudstream.data.ingest import ingest
from fraudstream.exceptions import DemoError
from fraudstream.streaming.transaction_replayer import assign_new_ids
from scripts.scorer_group import REPO_ROOT

DEMO_CONFIG_PATH = REPO_ROOT / "config" / "demo.yaml"
FIXTURE_CSV = REPO_ROOT / "tests" / "fixtures" / "sparkov_small.csv"
FULL, FAST = "full", "fast"
# Start of every trans_num of the demo, which tells its rows from those of other replays.
ID_PREFIX = "demo-"
COMPOSE_FILE_NAME = "compose.yaml"


class DemoMode(NamedTuple):
    """One mode from config/demo.yaml, whose comments explain the values."""

    model_name: str
    first_day: date
    inject_start: date
    last_day: date
    days_per_minute: float
    rollout_days_per_minute: float
    min_recovery_fraud: int
    passes: int
    legitimate_copies: int
    # Any: the overrides have the shape of the files in config/.
    overrides: dict[str, Any]


def load_demo_mode(name: str, path: Path = DEMO_CONFIG_PATH) -> DemoMode:
    """Read the settings of a mode.

    Args:
        name: FULL or FAST.
        path: YAML file with a ``modes`` mapping.

    Returns:
        The settings.

    Raises:
        DemoError: If the days are not in order, or the pipelines would use another model.
    """
    mode = DemoMode(**yaml.safe_load(path.read_text(encoding="utf-8"))["modes"][name])
    if not mode.first_day < mode.inject_start < mode.last_day:
        raise DemoError(f"{path} needs first_day, inject_start and last_day of {name} in order")
    if mode.overrides["model"]["registered_model_name"] != mode.model_name:
        raise DemoError(f"{path} names two different models for {name}")
    return mode


def merge(base: dict[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Replace single values in nested settings.

    Args:
        base: Settings; not modified.
        overrides: New values in the same structure.

    Returns:
        The settings with the new values.

    Raises:
        DemoError: If a key does not exist in base, which is most likely a typing error.
    """
    merged = dict(base)
    for key, value in overrides.items():
        if key not in base:
            raise DemoError(f"config/demo.yaml overrides {key!r}, which does not exist")
        merged[key] = merge(base[key], value) if isinstance(value, Mapping) else value
    return merged


def write_config(mode: DemoMode, target: Path, source: Path = REPO_ROOT / "config") -> None:
    """Copy config/ with the overrides of a mode.

    Args:
        mode: The mode.
        target: Folder to write to; its YAML files are replaced.
        source: Folder with the normal config.

    Raises:
        DemoError: If an override names a file or a key that does not exist.
    """
    names = {path.stem for path in source.glob("*.yaml")}
    if unknown := set(mode.overrides) - names:
        raise DemoError(f"config/demo.yaml overrides unknown files: {', '.join(sorted(unknown))}")
    target.mkdir(parents=True, exist_ok=True)
    for name in names:
        content = yaml.safe_load((source / f"{name}.yaml").read_text(encoding="utf-8"))
        merged = merge(content, mode.overrides.get(name, {}))
        text = yaml.safe_dump(merged, sort_keys=False)
        (target / f"{name}.yaml").write_text(text, encoding="utf-8", newline="\n")


def build_transactions(source: pd.DataFrame, mode: DemoMode) -> pd.DataFrame:
    """Turn the source data into the transactions of the demo.

    Args:
        source: Rows in the form that ingestion writes; not modified.
        mode: How often to repeat the data and how much legitimate traffic to add.

    Returns:
        The rows in event-time order. Every trans_num starts with ID_PREFIX. A card keeps its
        card_id in every pass, so it has a history from the first pass on.
    """
    legitimate = source[source["is_fraud"] == 0]
    copies = [
        assign_new_ids(legitimate, f"copy{number}") for number in range(mode.legitimate_copies)
    ]
    traffic = pd.concat([source, *copies], ignore_index=True)
    days = (source["ts"].max().normalize() - source["ts"].min().normalize()).days + 1
    parts = [
        traffic.assign(
            trans_num=f"{ID_PREFIX}{number}-" + traffic["trans_num"],
            ts=(traffic["ts"] + pd.Timedelta(days=number * days)).astype(traffic["ts"].dtype),
            unix_time=traffic["unix_time"] + number * days * 24 * 60 * 60,
        )
        for number in range(mode.passes)
    ]
    return pd.concat(parts).sort_values(["ts", "trans_num"], ignore_index=True)


def create_workspace(name: str, mode: DemoMode, card_id_salt: str) -> Path:
    """Write everything that the pipelines and the scorer of a mode read.

    Args:
        name: FULL or FAST.
        mode: Settings of that mode.
        card_id_salt: Key for the card IDs of the fixture.

    Returns:
        The folder. Feature tables of earlier runs stay in it.

    Raises:
        DemoError: If the real data is needed but has not been ingested.
    """
    folder = REPO_ROOT / "data" / "processed" / "demo" / name
    write_config(mode, folder / "config")

    output = folder / TRANSACTIONS_PATH
    if name == FAST:
        source_path = folder / "fixture.parquet"
        ingest([FIXTURE_CSV], source_path, card_id_salt)
    else:
        source_path = REPO_ROOT / TRANSACTIONS_PATH
        if not source_path.exists():
            raise DemoError("run make data and the ingestion first, or use FAST=1")
    output.parent.mkdir(parents=True, exist_ok=True)
    build_transactions(pd.read_parquet(source_path), mode).to_parquet(output, index=False)

    # JSON is valid YAML, and it needs no care with the backslashes of a Windows path.
    volume = {
        "type": "bind",
        "source": str(folder / "config"),
        "target": "/app/config",
        "read_only": True,
    }
    compose = {"services": {"scorer": {"volumes": [volume]}}}
    (folder / COMPOSE_FILE_NAME).write_text(json.dumps(compose), encoding="utf-8")
    shutil.rmtree(folder / "logs", ignore_errors=True)
    (folder / "logs").mkdir()
    return folder
