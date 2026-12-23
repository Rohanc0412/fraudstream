"""Tests for the search settings and the way trial values are chosen."""

from pathlib import Path

import optuna
import pytest
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.training.hyperparameter_tuning import (
    SearchRange,
    load_tuning_config,
    suggest_params,
)

VALID_RANGE = {"start": 31, "low": 8, "high": 128, "log": True}


def write_config(folder: Path, *, values: dict[str, object], **settings: int) -> Path:
    """Write a model config with one search range and changes to the counts."""
    counts = {"n_trials": 5, "max_boost_rounds": 100, "early_stopping_rounds": 10}
    tuning = {**counts, **settings, "search_space": {"num_leaves": values}}
    path = folder / "model.yaml"
    path.write_text(yaml.safe_dump({"seed": 1, "tuning": tuning}), encoding="utf-8")
    return path


@pytest.mark.unit
def test_load_tuning_config_reads_repository_defaults() -> None:
    config = load_tuning_config()

    assert config.n_trials == 30
    assert config.search_space["num_leaves"] == SearchRange(start=31, low=8, high=128, log=True)


@pytest.mark.unit
def test_load_tuning_config_trial_count_replaces_file_value() -> None:
    assert load_tuning_config(n_trials=3) == load_tuning_config()._replace(n_trials=3)


@pytest.mark.unit
@pytest.mark.parametrize("name", ["n_trials", "max_boost_rounds", "early_stopping_rounds"])
def test_load_tuning_config_count_below_one_raises(tmp_path: Path, name: str) -> None:
    path = write_config(tmp_path, values=VALID_RANGE, **{name: 0})

    with pytest.raises(ConfigurationError, match="at least one trial"):
        load_tuning_config(path=path)


@pytest.mark.unit
@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"start": 200}, id="start-above-high"),
        pytest.param({"low": 129}, id="low-above-high"),
        pytest.param({"low": 0}, id="log-scale-from-zero"),
    ],
)
def test_load_tuning_config_invalid_range_raises(
    tmp_path: Path, changes: dict[str, object]
) -> None:
    path = write_config(tmp_path, values=VALID_RANGE | changes)

    with pytest.raises(ConfigurationError, match="num_leaves"):
        load_tuning_config(path=path)


@pytest.mark.unit
def test_suggest_params_stays_in_range_and_keeps_whole_numbers_whole() -> None:
    space = {
        "num_leaves": SearchRange(start=5, low=2, high=6, log=True),
        "lambda_l2": SearchRange(start=0.0, low=0.0, high=1.0, log=False),
    }
    study = optuna.create_study(sampler=optuna.samplers.RandomSampler(seed=1))

    suggestions = [suggest_params(study.ask(), space) for _ in range(20)]

    for params in suggestions:
        assert isinstance(params["num_leaves"], int)
        assert 2 <= params["num_leaves"] <= 6
        assert 0 <= params["lambda_l2"] <= 1
