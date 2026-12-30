"""Decide which model version is live by moving aliases in the MLflow registry.

Runs after a version is registered. It upholds the rule that models are selected through the aliases
champion and challenger, so a promotion or rollback needs no code change.
"""

from typing import Final

from mlflow import MlflowClient

from fraudstream.exceptions import ModelRegistryError

CHAMPION: Final = "champion"
CHALLENGER: Final = "challenger"


class ModelAliases:
    """The aliases of one registered model."""

    def __init__(self, client: MlflowClient, model_name: str) -> None:
        """Use a registered model.

        Args:
            client: Client for the store that holds the model.
            model_name: Name of the model in the registry.
        """
        self._client = client
        self._model_name = model_name

    def get(self, alias: str) -> str | None:
        """Look up the version behind an alias.

        Args:
            alias: CHAMPION or CHALLENGER.

        Returns:
            The version number; None if the alias is not set.
        """
        version = self._client.get_registered_model(self._model_name).aliases.get(alias)
        return None if version is None else str(version)

    def require(self, alias: str) -> str:
        """Look up the version behind an alias that has to be set.

        Args:
            alias: CHAMPION or CHALLENGER.

        Returns:
            The version number.

        Raises:
            ModelRegistryError: If the alias is not set.
        """
        version = self.get(alias)
        if version is None:
            raise ModelRegistryError(f"{self._model_name} has no {alias}")
        return version

    def set_challenger(self, version: str) -> None:
        """Make a version the rollout candidate.

        Args:
            version: Number of an existing version.
        """
        self._client.set_registered_model_alias(self._model_name, CHALLENGER, version)

    def promote(self, version: str) -> None:
        """Make a version the live model. The challenger alias stays where it is.

        Args:
            version: Number of an existing version.
        """
        self._client.set_registered_model_alias(self._model_name, CHAMPION, version)

    def bootstrap(self) -> str:
        """Make the first registered version the champion if there is no champion yet.

        Returns:
            Number of the champion, whether it is new or not.

        Raises:
            ModelRegistryError: If there is neither a champion nor any version.
        """
        champion = self.get(CHAMPION)
        if champion is not None:
            return champion
        versions = self._client.search_model_versions(f"name='{self._model_name}'")
        if not versions:
            raise ModelRegistryError(f"{self._model_name} has no version to make champion")
        first = str(min(int(found.version) for found in versions))
        self.promote(first)
        return first
