"""Define the bodies of the console's requests and responses.

Decisions keep the shape of DecisionEvent from data/event_models.py, in the queue as on the stream,
so the console needs one type for both.
"""

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, SecretStr

from fraudstream.data.event_models import TRANS_NUM_PATTERN, DecisionEvent


class LoginRequest(BaseModel):
    """Name and password of the analyst.

    Attributes:
        username: Name of the one account.
        password: Its password, at most 72 bytes.
    """

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"username": "analyst", "password": "<password>"}]},
    )

    username: str
    password: SecretStr


class AnalystLabel(BaseModel):
    """An analyst's verdict on one transaction, as sent and as stored.

    Attributes:
        trans_num: ID of the transaction.
        label: What the analyst found.
    """

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"trans_num": "example-1", "label": "fraud"}]},
    )

    trans_num: str = Field(pattern=TRANS_NUM_PATTERN)
    label: Literal["fraud", "legit"]


class QueuePage(BaseModel):
    """Part of the review queue.

    Attributes:
        items: Decisions, newest first.
        next_before: Value of ``before`` for the next page; None on the last page.
    """

    items: list[DecisionEvent]
    next_before: str | None


class OpenAlert(BaseModel):
    """An alert that fires now.

    Attributes:
        name: Name of the alert rule.
        severity: ``warning`` or ``critical``; None if the rule has none.
        summary: What is wrong, for a person to read.
        active_since: Real time, not event time, since which its condition holds.
    """

    name: str
    severity: str | None
    summary: str | None
    active_since: AwareDatetime


class ModelStatus(BaseModel):
    """Which models are live and how the traffic is divided.

    Attributes:
        champion_version: Version with the alias champion; None if there is none.
        challenger_version: Version with the alias challenger; None if there is none.
        canary_pct: Share of transactions that the challenger decides, 0 to 100.
        shadow: Whether the challenger also scores every transaction without deciding it.
        open_alerts: Alerts that fire now; None if Prometheus does not answer, so that "unknown"
            does not look like "no alerts".
    """

    champion_version: str | None
    challenger_version: str | None
    canary_pct: int
    shadow: bool
    open_alerts: list[OpenAlert] | None
