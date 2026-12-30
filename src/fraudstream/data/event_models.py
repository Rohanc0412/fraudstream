"""Define the messages on the Kafka topics: the only home of event shapes.

The replayer builds a TransactionEvent for every message it sends, and the scoring consumer parses
messages with the same model and answers with a DecisionEvent. It upholds two rules: the label never
reaches the stream, and neither does a raw card number. Whole tables are validated by schemas.py
instead.
"""

from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field

from fraudstream.data.schemas import (
    AMOUNT_RANGE,
    BIRTH_DATE_PATTERN,
    LATITUDE_RANGE,
    LONGITUDE_RANGE,
    load_categories,
)

# The form that ingest.compute_card_id gives; a card number is shorter and does not match.
CARD_ID_PATTERN = r"^[0-9a-f]{64}$"
# trans_num goes into a Redis key and a Postgres index, which fail on NUL characters and very long
# text. Such an event must be invalid here, or the scorer would stop at it on every retry.
TRANS_NUM_PATTERN = r"^[0-9A-Za-z_-]{1,64}$"
CATEGORIES = frozenset(load_categories())


def to_utc(ts: datetime) -> datetime:
    """Convert a time to UTC.

    Args:
        ts: Timezone-aware time.

    Returns:
        The same moment in UTC.

    Raises:
        ValueError: If that moment is outside the years 1 to 9999.
    """
    try:
        return ts.astimezone(UTC)
    except OverflowError as error:
        # Pydantic reports only ValueError as a validation error.
        raise ValueError("time is out of range in UTC") from error


def check_category(category: str) -> str:
    """Accept only the categories that models know.

    Args:
        category: Merchant category.

    Returns:
        The category, unchanged.

    Raises:
        ValueError: If config/categories.yaml does not list it.
    """
    if category not in CATEGORIES:
        raise ValueError("category is not listed in config/categories.yaml")
    return category


type Decision = Literal["approve", "review", "decline"]
type ModelRole = Literal["champion", "challenger"]

EventTime = Annotated[AwareDatetime, AfterValidator(to_utc)]
Latitude = Annotated[float, Field(ge=LATITUDE_RANGE["min_value"], le=LATITUDE_RANGE["max_value"])]
Longitude = Annotated[
    float, Field(ge=LONGITUDE_RANGE["min_value"], le=LONGITUDE_RANGE["max_value"])
]


class TransactionEvent(BaseModel):
    """One card transaction on the ``transactions`` topic.

    It has every column that ingestion writes, except the label. Unknown fields are rejected, so an
    event with is_fraud is invalid. Error messages leave out the values, because they can end up in
    logs.

    Attributes:
        trans_num: ID of the transaction.
        card_id: Pseudonym of the card, never its number.
        ts: Event time, with a timezone.
        amt: Amount in dollars.
        category: Merchant category from config/categories.yaml.
        merchant: Name of the merchant.
        merch_lat: Latitude of the merchant.
        merch_long: Longitude of the merchant.
        lat: Latitude of the card holder's home.
        long: Longitude of the card holder's home.
        city: City of the card holder.
        state: State of the card holder.
        zip: Postal code of the card holder.
        city_pop: Population of that city.
        gender: Gender of the card holder, as in the source data.
        dob: Birth date of the card holder, YYYY-MM-DD.
        job: Occupation of the card holder.
        unix_time: Time as given in the source data, which is years behind ts; not used.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    trans_num: str = Field(pattern=TRANS_NUM_PATTERN)
    card_id: str = Field(pattern=CARD_ID_PATTERN)
    ts: EventTime
    amt: float = Field(ge=AMOUNT_RANGE["min_value"], le=AMOUNT_RANGE["max_value"])
    category: Annotated[str, AfterValidator(check_category)]
    merchant: str
    merch_lat: Latitude
    merch_long: Longitude
    lat: Latitude
    long: Longitude
    city: str
    state: str
    zip: int
    city_pop: int = Field(ge=0)
    gender: str
    dob: str = Field(pattern=BIRTH_DATE_PATTERN)
    job: str
    unix_time: int


class Reason(BaseModel):
    """One feature that moved a score, as stored with the decision.

    Attributes:
        feature: Name of the feature.
        value: Its value for this transaction.
        shap: Its share of the score in log-odds; above 0 it raised the score, below 0 lowered it.
        text: The same for a person to read, worded by config/reason_text.yaml.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    feature: str
    value: float | str
    shap: float
    text: str


class DecisionEvent(BaseModel):
    """The scorer's answer to one transaction: a row of the decisions table and its message.

    Attributes:
        trans_num: ID of the transaction.
        ts: Event time of the transaction, not of the scoring.
        features: Output of compute_features that the model scored.
        score: Fraud probability.
        decision: What the thresholds of the model version make of the score.
        model_version: Number of the version in the registry.
        model_role: Alias through which the version was live, champion or challenger.
        reasons: Why the transaction was not approved, the strongest reason first; empty for an
            approval.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    trans_num: str
    ts: EventTime
    features: dict[str, float | str]
    score: float
    decision: Decision
    model_version: str
    model_role: ModelRole
    reasons: tuple[Reason, ...] = ()
