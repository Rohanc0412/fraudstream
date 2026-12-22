"""Smoke test: every module in the package can be imported."""

import importlib
import pkgutil

import pytest

import fraudstream

MODULE_NAMES = [
    module.name for module in pkgutil.walk_packages(fraudstream.__path__, prefix="fraudstream.")
]


@pytest.mark.unit
@pytest.mark.parametrize("module_name", MODULE_NAMES)
def test_import_every_module_succeeds(module_name: str) -> None:
    assert importlib.import_module(module_name).__doc__
