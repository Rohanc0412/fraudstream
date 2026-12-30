"""Tests for moving model aliases, in an offline MLflow store."""

import pytest
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from fraudstream.exceptions import ModelRegistryError
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases


@pytest.fixture
def aliases(offline_client: MlflowClient, request: pytest.FixtureRequest) -> ModelAliases:
    """Aliases of a model with versions 1 and 2, separate for each test."""
    name = request.node.name
    offline_client.create_registered_model(name)
    for _ in range(2):
        offline_client.create_model_version(name, source="mlflow-artifacts:/unused")
    return ModelAliases(offline_client, name)


@pytest.mark.unit
def test_get_unset_alias_returns_none(aliases: ModelAliases) -> None:
    assert aliases.get(CHAMPION) is None


@pytest.mark.unit
def test_require_unset_alias_raises(aliases: ModelAliases) -> None:
    with pytest.raises(ModelRegistryError, match="has no champion"):
        aliases.require(CHAMPION)


@pytest.mark.unit
def test_require_set_alias_returns_version(aliases: ModelAliases) -> None:
    aliases.promote("2")

    assert aliases.require(CHAMPION) == "2"


@pytest.mark.unit
def test_bootstrap_without_champion_uses_first_version(aliases: ModelAliases) -> None:
    assert aliases.bootstrap() == "1"
    assert aliases.get(CHAMPION) == "1"


@pytest.mark.unit
def test_bootstrap_with_champion_keeps_it(aliases: ModelAliases) -> None:
    aliases.promote("2")

    assert aliases.bootstrap() == "2"
    assert aliases.get(CHAMPION) == "2"


@pytest.mark.unit
def test_bootstrap_without_versions_raises(offline_client: MlflowClient) -> None:
    offline_client.create_registered_model("empty")

    with pytest.raises(ModelRegistryError, match="empty has no version"):
        ModelAliases(offline_client, "empty").bootstrap()


@pytest.mark.unit
def test_promote_moves_champion_only(aliases: ModelAliases) -> None:
    aliases.promote("1")
    aliases.set_challenger("2")

    aliases.promote("2")

    assert aliases.get(CHAMPION) == "2"
    assert aliases.get(CHALLENGER) == "2"


@pytest.mark.unit
def test_set_challenger_leaves_champion(aliases: ModelAliases) -> None:
    aliases.promote("1")

    aliases.set_challenger("2")

    assert aliases.get(CHAMPION) == "1"
    assert aliases.get(CHALLENGER) == "2"


@pytest.mark.unit
def test_promote_missing_version_raises_and_keeps_champion(aliases: ModelAliases) -> None:
    aliases.promote("1")

    with pytest.raises(MlflowException, match="not found"):
        aliases.promote("9")

    assert aliases.get(CHAMPION) == "1"
