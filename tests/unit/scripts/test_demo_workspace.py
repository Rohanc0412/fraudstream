"""Tests for the folder in which the pipelines of the demo run."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml

from fraudstream.data.event_models import TransactionEvent
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import DEFAULT_PROFILE, load_split_starts
from fraudstream.exceptions import DemoError
from scripts import demo_workspace
from scripts.demo_workspace import (
    FAST,
    FULL,
    ID_PREFIX,
    build_transactions,
    create_workspace,
    load_demo_mode,
    merge,
    write_config,
)

pytestmark = pytest.mark.unit

# Durations, amounts of work and names. A limit in this list would make the demo easier to pass.
CHANGEABLE = {
    *("registered_model_name", "alias_poll_seconds", "n_trials", "poll_seconds"),
    *("window_months", "val_days", "holdout_days", "delay_days", "window_days", "cooldown_days"),
    *("stall_timeout_seconds", "train", "val", "holdout", "replay"),
}


def list_leaves(content: dict[str, Any]) -> Iterator[str]:
    """Names of all values in nested settings."""
    for key, value in content.items():
        if isinstance(value, dict):
            yield from list_leaves(value)
        else:
            yield key


@pytest.mark.parametrize("name", [FULL, FAST])
def test_demo_mode_changes_no_limit(name: str) -> None:
    assert set(list_leaves(load_demo_mode(name).overrides)) <= CHANGEABLE


def test_load_demo_mode_days_out_of_order_raises(tmp_path: Path) -> None:
    content = yaml.safe_load(demo_workspace.DEMO_CONFIG_PATH.read_text(encoding="utf-8"))
    content["modes"][FAST]["inject_start"] = content["modes"][FAST]["last_day"]
    path = tmp_path / "demo.yaml"
    path.write_text(yaml.safe_dump(content), encoding="utf-8")

    with pytest.raises(DemoError, match="in order"):
        load_demo_mode(FAST, path)


def test_merge_replaces_nested_value_only() -> None:
    base = {"a": {"b": 1, "c": 2}, "d": 3}

    merged = merge(base, {"a": {"b": 9}})

    assert merged == {"a": {"b": 9, "c": 2}, "d": 3}
    assert base["a"] == {"b": 1, "c": 2}


def test_merge_unknown_key_raises() -> None:
    with pytest.raises(DemoError, match="'x'"):
        merge({"a": {"b": 1}}, {"a": {"x": 2}})


def test_write_config_unknown_file_raises(tmp_path: Path) -> None:
    mode = load_demo_mode(FAST)._replace(overrides={"nothing": {}})

    with pytest.raises(DemoError, match="nothing"):
        write_config(mode, tmp_path)


def test_build_transactions_fast_gives_valid_events_with_history(clean: pd.DataFrame) -> None:
    mode = load_demo_mode(FAST)

    rows = build_transactions(clean, mode)

    validate(rows)
    assert rows["trans_num"].is_unique
    assert rows["trans_num"].str.startswith(ID_PREFIX).all()
    assert rows["is_fraud"].sum() == mode.passes * clean["is_fraud"].sum()
    assert rows["card_id"].nunique() == (1 + mode.legitimate_copies) * clean["card_id"].nunique()
    assert rows["ts"].max() >= pd.Timestamp(mode.last_day, tz="UTC")
    fields = list(TransactionEvent.model_fields)
    TransactionEvent.model_validate(rows[fields].iloc[-1].to_dict())


def test_create_workspace_fast_has_config_data_and_compose_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config").mkdir()
    for path in (demo_workspace.REPO_ROOT / "config").glob("*.yaml"):
        (tmp_path / "config" / path.name).write_bytes(path.read_bytes())
    monkeypatch.setattr(demo_workspace, "REPO_ROOT", tmp_path)
    mode = load_demo_mode(FAST)
    monkeypatch.setattr(
        demo_workspace,
        "write_config",
        lambda mode, target: write_config(mode, target, tmp_path / "config"),
    )

    folder = create_workspace(FAST, mode, "salt")

    starts = load_split_starts(DEFAULT_PROFILE, folder / "config" / "split.yaml")
    assert starts["replay"] == pd.Timestamp(mode.first_day, tz="UTC")
    assert (folder / "data" / "processed" / "transactions.parquet").exists()
    compose = yaml.safe_load((folder / "compose.yaml").read_text(encoding="utf-8"))
    (volume,) = compose["services"]["scorer"]["volumes"]
    assert volume["source"] == str(folder / "config")


def test_create_workspace_full_without_data_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(demo_workspace, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(demo_workspace, "write_config", lambda *_: None)

    with pytest.raises(DemoError, match="make data"):
        create_workspace(FULL, load_demo_mode(FULL), "salt")
