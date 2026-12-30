"""Tests for the deployment to kind. No cluster is contacted."""

import json
from types import SimpleNamespace
from typing import Any

import pytest
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from fraudstream.registry.model_aliases import CHAMPION
from scripts import kind_up

pytestmark = pytest.mark.unit

ENVIRONMENT = {
    "POSTGRES_USER": "user",
    "POSTGRES_PASSWORD": "postgres-password",
    "GRAFANA_ADMIN_USER": "admin",
    "GRAFANA_ADMIN_PASSWORD": "grafana-password",
    "CARD_ID_SALT": "salt",
    "CONSOLE_USERNAME": "analyst",
    "CONSOLE_PASSWORD_HASH": "$2b$hash",
    "CONSOLE_JWT_SECRET": "key",
}


def test_build_secrets_gives_each_service_only_its_own_login() -> None:
    items = json.loads(kind_up.build_secrets(ENVIRONMENT))["items"]

    assert {item["metadata"]["name"]: item["stringData"] for item in items} == {
        "fraudstream-postgres": {"PGUSER": "user", "PGPASSWORD": "postgres-password"},
        "fraudstream-grafana": {
            "GF_SECURITY_ADMIN_USER": "admin",
            "GF_SECURITY_ADMIN_PASSWORD": "grafana-password",
        },
        "fraudstream-console": {
            "CONSOLE_USERNAME": "analyst",
            "CONSOLE_PASSWORD_HASH": "$2b$hash",
            "CONSOLE_JWT_SECRET": "key",
        },
    }


def test_build_secrets_missing_variable_raises_without_values() -> None:
    environment = ENVIRONMENT | {"POSTGRES_PASSWORD": ""}

    with pytest.raises(ValueError, match=r"^set POSTGRES_PASSWORD in \.env; see \.env\.example$"):
        kind_up.build_secrets(environment)


@pytest.mark.parametrize(
    ("conditions", "expected"),
    [
        ([], None),
        ([{"type": "SuccessCriteriaMet", "status": "True"}], None),
        ([{"type": "Complete", "status": "False"}], None),
        (
            [
                {"type": "SuccessCriteriaMet", "status": "True"},
                {"type": "Complete", "status": "True"},
            ],
            "Complete",
        ),
        ([{"type": "Failed", "status": "True"}], "Failed"),
    ],
)
def test_read_job_state_uses_only_final_conditions(
    conditions: list[dict[str, Any]], expected: str | None
) -> None:
    assert kind_up.read_job_state({"status": {"conditions": conditions}}) == expected


def test_has_champion_unknown_model_is_false(offline_client: MlflowClient) -> None:
    assert not kind_up.has_champion(offline_client, "not-registered")


@pytest.mark.parametrize(("aliases", "expected"), [({}, False), ({CHAMPION: "1"}, True)])
def test_has_champion_registered_model_depends_on_alias(
    aliases: dict[str, str], expected: bool
) -> None:
    client = SimpleNamespace(get_registered_model=lambda _name: SimpleNamespace(aliases=aliases))

    assert kind_up.has_champion(client, "model") is expected


def test_has_champion_other_error_raises() -> None:
    def fail(_name: str) -> None:
        raise MlflowException("server is down")

    with pytest.raises(MlflowException, match="server is down"):
        kind_up.has_champion(SimpleNamespace(get_registered_model=fail), "model")


@pytest.mark.parametrize("ports", [{}, {"80/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8088"}]}])
def test_create_cluster_existing_one_needs_the_console_port(
    ports: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    listing = SimpleNamespace(stdout=f"other\n{kind_up.CLUSTER}\n")
    monkeypatch.setattr(kind_up.subprocess, "run", lambda *_args, **_options: listing)
    monkeypatch.setattr(kind_up, "read_published_ports", lambda: ports)

    if ports:
        kind_up.create_cluster()
    else:
        with pytest.raises(RuntimeError, match=r"make kind-down deletes the old one"):
            kind_up.create_cluster()
