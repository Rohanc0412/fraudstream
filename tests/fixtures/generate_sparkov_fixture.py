"""Generate tests/fixtures/sparkov_small.csv, a small synthetic stand-in for the Sparkov data.

Unit tests read this file instead of data/raw. The same seed always gives the same bytes. Fraud
comes in bursts on one card and leans towards night hours, shopping_net and misc_net, and high
amounts, so a model can learn it. A share of fraud looks ordinary, so the classes still overlap.

Two properties of the real files are kept because ingestion has to handle them: every merchant
name starts with ``fraud_``, and unix_time is 2557 days behind trans_date_trans_time. Card numbers
start with 9999, a range no card network issues, so none can belong to a real card.

Usage: uv run python tests/fixtures/generate_sparkov_fixture.py [--seed N] [--output PATH]
"""

import argparse
import csv
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

FIXTURE_PATH = Path(__file__).with_name("sparkov_small.csv")
DEFAULT_SEED = 42
CARD_COUNT = 50
DAY_COUNT = 60
LEGITIMATE_COUNT = 19_800
FRAUD_BURST_COUNT = 20
FRAUD_BURST_SIZE = 10
START = datetime(2019, 1, 1, tzinfo=UTC)
UNIX_TIME_LAG = timedelta(days=2557)

# Relative number of legitimate transactions per hour, from midnight.
LEGITIMATE_HOUR_WEIGHTS = (
    *(3, 2, 2, 1, 1, 2, 3, 5, 6, 7, 8, 9),
    *(10, 10, 10, 10, 10, 10, 9, 9, 8, 7, 5, 4),
)
NIGHT_HOURS = (22, 23, 0, 1, 2, 3)
NIGHT_FRAUD_SHARE = 0.8
FRAUD_AMOUNT_VARIATION = 0.15

FIRST_NAMES = {
    "F": ("Amy", "Carla", "Diane", "Erin", "Gina", "Helen", "Joan", "Laura"),
    "M": ("Adam", "Brian", "Carl", "David", "Eric", "Frank", "Greg", "Henry"),
}
LAST_NAMES = (
    "Allen",
    "Baker",
    "Clark",
    "Davis",
    "Evans",
    "Garcia",
    "Hill",
    "Jones",
    "Lee",
    "Moore",
)
STREETS = ("Oak St", "Elm St", "Lake Rd", "Hill Ave", "Park Dr")
JOBS = ("Actor", "Chemist", "Engineer, civil", "Librarian", "Nurse", "Surveyor", "Teacher")


@dataclass(frozen=True)
class SpendingProfile:
    """How one category behaves.

    Attributes:
        merchants: Merchant names without the ``fraud_`` prefix.
        legitimate_weight: Relative share of legitimate transactions.
        median_amount: Median legitimate amount in dollars.
        spread: Sigma of the log-normal amount; larger means a longer tail.
        fraud_weight: Relative share of fraud.
        fraud_amount: Mean fraudulent amount in dollars.
    """

    merchants: tuple[str, ...]
    legitimate_weight: int
    median_amount: float
    spread: float
    fraud_weight: int = 0
    fraud_amount: float = 0.0


SPENDING_PROFILES = {
    "entertainment": SpendingProfile(("Abbott", "Bauch"), 7, 35, 0.9),
    "food_dining": SpendingProfile(("Bins", "Boyer"), 7, 35, 0.8),
    "gas_transport": SpendingProfile(("Conn", "Corwin"), 10, 60, 0.3, 10, 12),
    "grocery_net": SpendingProfile(("Daniel", "Dare"), 4, 50, 0.4),
    "grocery_pos": SpendingProfile(("Ernser", "Gibson"), 10, 95, 0.4, 15, 310),
    "health_fitness": SpendingProfile(("Goyette", "Haley"), 6, 35, 0.8),
    "home": SpendingProfile(("Hintz", "Hudson"), 9, 40, 0.8),
    "kids_pets": SpendingProfile(("Jast", "Kiehn"), 9, 38, 0.8),
    "misc_net": SpendingProfile(("Kuhn", "Kutch, Lind and Mertz"), 5, 25, 1.4, 30, 800),
    "misc_pos": SpendingProfile(("Lakin", "Lynch"), 6, 25, 1.2),
    "personal_care": SpendingProfile(("Mante", "Murray"), 7, 30, 0.8),
    "shopping_net": SpendingProfile(("Pouros", "Rau, Roob and Stark"), 8, 30, 1.5, 45, 1000),
    "shopping_pos": SpendingProfile(("Schaefer", "Schumm"), 9, 30, 1.4),
    "travel": SpendingProfile(("Terry", "Towne"), 3, 15, 1.4),
}


@dataclass(frozen=True)
class City:
    """Home city of a card holder."""

    name: str
    state: str
    zip_code: int
    latitude: float
    longitude: float
    population: int


CITIES = (
    City("Albany", "NY", 12207, 42.6526, -73.7562, 99224),
    City("Boise", "ID", 83702, 43.6150, -116.2023, 235684),
    City("Dayton", "OH", 45402, 39.7589, -84.1916, 137644),
    City("Fargo", "ND", 58102, 46.8772, -96.7898, 125990),
    City("Macon", "GA", 31201, 32.8407, -83.6324, 157346),
    City("Marfa", "TX", 79843, 30.3095, -104.0206, 1788),
    City("Moab", "UT", 84532, 38.5733, -109.5498, 5366),
    City("Salem", "OR", 97301, 44.9429, -123.0351, 175535),
    City("Tulsa", "OK", 74103, 36.1540, -95.9928, 413066),
    City("Waco", "TX", 76701, 31.5493, -97.1467, 138486),
)


@dataclass(frozen=True)
class Card:
    """One card and the person who holds it."""

    number: str
    first_name: str
    last_name: str
    gender: str
    street: str
    city: City
    job: str
    birth_date: date


def create_cards(rng: random.Random) -> list[Card]:
    """Create card holders with distinct card numbers.

    Args:
        rng: Seeded source of randomness.

    Returns:
        CARD_COUNT cards.
    """
    cards = []
    for account in rng.sample(range(10**12), CARD_COUNT):
        gender = rng.choice("FM")
        cards.append(
            Card(
                number=f"9999{account:012d}",
                first_name=rng.choice(FIRST_NAMES[gender]),
                last_name=rng.choice(LAST_NAMES),
                gender=gender,
                street=f"{rng.randint(1, 999)} {rng.choice(STREETS)}",
                city=rng.choice(CITIES),
                job=rng.choice(JOBS),
                birth_date=date(1940, 1, 1) + timedelta(days=rng.randrange(60 * 365)),
            )
        )
    return cards


def create_row(
    rng: random.Random,
    card: Card,
    day: int,
    hour: int,
    category: str,
    amount: float,
    is_fraud: bool,
) -> dict[str, str]:
    """Create one transaction at a random second within an hour.

    Args:
        rng: Seeded source of randomness.
        card: Card that pays.
        day: Days since START.
        hour: Hour of the day.
        category: Key of SPENDING_PROFILES.
        amount: Amount in dollars; raised to 1.00 if lower.
        is_fraud: Label.

    Returns:
        Text values keyed by column name, in the column order of the Sparkov files.
    """
    paid_at = START + timedelta(days=day, hours=hour, seconds=rng.randrange(3600))
    city = card.city
    return {
        "trans_date_trans_time": f"{paid_at:%Y-%m-%d %H:%M:%S}",
        "cc_num": card.number,
        "merchant": f"fraud_{rng.choice(SPENDING_PROFILES[category].merchants)}",
        "category": category,
        "amt": f"{max(amount, 1.0):.2f}",
        "first": card.first_name,
        "last": card.last_name,
        "gender": card.gender,
        "street": card.street,
        "city": city.name,
        "state": city.state,
        "zip": str(city.zip_code),
        "lat": f"{city.latitude:.4f}",
        "long": f"{city.longitude:.4f}",
        "city_pop": str(city.population),
        "job": card.job,
        "dob": card.birth_date.isoformat(),
        "trans_num": f"{rng.getrandbits(128):032x}",
        "unix_time": str(int((paid_at - UNIX_TIME_LAG).timestamp())),
        "merch_lat": f"{city.latitude + rng.uniform(-1, 1):.6f}",
        "merch_long": f"{city.longitude + rng.uniform(-1, 1):.6f}",
        "is_fraud": str(int(is_fraud)),
    }


def create_legitimate_rows(rng: random.Random, cards: list[Card]) -> list[dict[str, str]]:
    """Create everyday spending; some cards are much more active than others.

    Args:
        rng: Seeded source of randomness.
        cards: Cards to spread the transactions over.

    Returns:
        LEGITIMATE_COUNT rows in no particular order.
    """
    activity = [rng.uniform(1, 5) for _ in cards]
    categories = list(SPENDING_PROFILES)
    category_weights = [profile.legitimate_weight for profile in SPENDING_PROFILES.values()]
    rows = []
    for _ in range(LEGITIMATE_COUNT):
        card = rng.choices(cards, activity)[0]
        day = rng.randrange(DAY_COUNT)
        hour = rng.choices(range(24), LEGITIMATE_HOUR_WEIGHTS)[0]
        category = rng.choices(categories, category_weights)[0]
        profile = SPENDING_PROFILES[category]
        amount = profile.median_amount * rng.lognormvariate(0, profile.spread)
        rows.append(create_row(rng, card, day, hour, category, amount, is_fraud=False))
    return rows


def create_fraud_rows(rng: random.Random, cards: list[Card]) -> list[dict[str, str]]:
    """Create bursts of fraud, each on its own card and within two days.

    Bursts are spaced evenly over the period, so every part of it contains fraud.

    Args:
        rng: Seeded source of randomness.
        cards: Cards to pick victims from.

    Returns:
        FRAUD_BURST_COUNT * FRAUD_BURST_SIZE rows in no particular order.
    """
    burst_spacing = DAY_COUNT // FRAUD_BURST_COUNT
    categories = list(SPENDING_PROFILES)
    category_weights = [profile.fraud_weight for profile in SPENDING_PROFILES.values()]
    rows = []
    for burst, card in enumerate(rng.sample(cards, FRAUD_BURST_COUNT)):
        first_day = burst * burst_spacing + rng.randrange(burst_spacing - 1)
        for _ in range(FRAUD_BURST_SIZE):
            day = first_day + rng.randrange(2)
            is_at_night = rng.random() < NIGHT_FRAUD_SHARE
            hour = rng.choice(NIGHT_HOURS) if is_at_night else rng.randrange(24)
            category = rng.choices(categories, category_weights)[0]
            mean = SPENDING_PROFILES[category].fraud_amount
            amount = rng.normalvariate(mean, mean * FRAUD_AMOUNT_VARIATION)
            rows.append(create_row(rng, card, day, hour, category, amount, is_fraud=True))
    return rows


def write_fixture(output_path: Path, seed: int = DEFAULT_SEED) -> None:
    """Write the fixture as CSV in time order.

    Args:
        output_path: File to create or overwrite.
        seed: Seed for all randomness.
    """
    rng = random.Random(seed)  # noqa: S311 - test data, not cryptography
    cards = create_cards(rng)
    rows = create_legitimate_rows(rng, cards) + create_fraud_rows(rng, cards)
    rows.sort(key=lambda row: (row["trans_date_trans_time"], row["trans_num"]))
    # Fixed line endings keep the bytes the same on Windows and Linux.
    with output_path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    """Parse the command line and write the fixture."""
    parser = argparse.ArgumentParser(description="Generate the small Sparkov test fixture.")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--output", type=Path, default=FIXTURE_PATH)
    arguments = parser.parse_args()
    write_fixture(arguments.output, arguments.seed)


if __name__ == "__main__":
    main()
