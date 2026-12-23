"""Define the messages on the Kafka topics: the only home of event shapes.

The replayer builds a TransactionEvent for every message it sends, and the scoring consumer parses
messages with the same model. It upholds two rules: the label never reaches the stream, and neither
does a raw card number. Whole tables are validated by schemas.py instead.
"""

from datetime import UTC, datetime
from typing import Annotated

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
CATEGORIES = frozenset(load_categories())


def to_utc(ts: datetime) -> datetime:
    """Convert a time to UTC.

    Args:
        ts: Timezone-aware time.

    Returns:
        The same moment in UTC.
    """
    return ts.astimezone(UTC)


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


Latitude = Annotated[float, Field(ge=LATITUDE_RANGE["min_value"], le=LATITUDE_RANGE["max_value"])]
Longitude = Annotated[
    float, Field(ge=LONGITUDE_RANGE["min_value"], le=LONGITUDE_RANGE["max_value"])
]


class TransactionEvent(BaseModel):
    """One card transaction on the ``transactions`` topic.

    It has every column that ingestion writes, except the label. Unknown fields are rejected, so an
    event with is_fraud is invalid. Error messages leave out the values, because they can end up in
    logs.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    trans_num: str = Field(min_length=1)
    card_id: str = Field(pattern=CARD_ID_PATTERN)
    ts: Annotated[AwareDatetime, AfterValidator(to_utc)]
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
