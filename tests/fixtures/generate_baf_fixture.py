"""Generate tests/fixtures/baf_small.csv, a small synthetic stand-in for BAF's Base.csv.

Unit tests read this file instead of data/baf. The same seed always gives the same bytes. No row
comes from the real data: only the column names, their types, the category codes and rough value
ranges are the same. Every value is drawn from the simple distributions below.

Fraud leans towards high credit limits and risk scores, housing status BA, names that do not match
the email address, and sessions that are not kept alive, so a model can learn it. A share of fraud
looks ordinary, so the classes still overlap. The columns in SHIFTED_COLUMNS change a little more
each month after the first three, so there is drift to detect; all others stay as they are.

Usage: uv run python tests/fixtures/generate_baf_fixture.py [--seed N] [--output PATH]
"""

import argparse
import csv
import random
from pathlib import Path

FIXTURE_PATH = Path(__file__).with_name("baf_small.csv")
DEFAULT_SEED = 42
MONTH_COUNT = 8
ROWS_PER_MONTH = 2_500
FRAUD_PER_MONTH = 25
# Months 0 to 2 train the benchmark's champion, so they look alike.
LAST_STABLE_MONTH = 2
SHIFTED_COLUMNS = ("zip_count_4w", "velocity_24h", "velocity_4w", "device_os")
ORDINARY_FRAUD_SHARE = 0.2
# What BAF writes when a value is unknown.
MISSING = -1

# Relative number of applications per code.
PAYMENT_TYPES = {"AA": 26, "AB": 37, "AC": 25, "AD": 11, "AE": 1}
EMPLOYMENT_STATUSES = {"CA": 70, "CB": 14, "CC": 4, "CD": 3, "CE": 3, "CF": 5, "CG": 1}
HOUSING_STATUSES = {"BA": 15, "BB": 27, "BC": 37, "BD": 3, "BE": 16, "BF": 1, "BG": 1}
FRAUD_HOUSING_STATUSES = {"BA": 80, "BB": 5, "BC": 10, "BE": 5}
SOURCES = {"INTERNET": 99, "TELEAPP": 1}
DEVICE_SYSTEMS = {"other": 34, "linux": 33, "windows": 26, "macintosh": 5, "x11": 2}
CREDIT_LIMITS = {200: 60, 500: 20, 1000: 10, 1500: 8, 2000: 2}
FRAUD_CREDIT_LIMITS = {500: 10, 1000: 20, 1500: 40, 2000: 30}


def draw_code[Code: (str, int)](rng: random.Random, weights: dict[Code, int]) -> Code:
    """Pick a key with a probability in proportion to its value.

    Args:
        rng: Seeded source of randomness.
        weights: Relative weight of each key.

    Returns:
        One of the keys.
    """
    return rng.choices(list(weights), list(weights.values()))[0]


def draw_flag(rng: random.Random, share: float) -> int:
    """Draw a yes or no.

    Args:
        rng: Seeded source of randomness.
        share: Probability of yes, from 0 to 1.

    Returns:
        1 for yes and 0 for no.
    """
    return int(rng.random() < share)


def draw_months(rng: random.Random, longest: int, missing_share: float) -> int:
    """Draw a number of months that is unknown for some applications.

    Args:
        rng: Seeded source of randomness.
        longest: Highest value.
        missing_share: Probability of MISSING, from 0 to 1.

    Returns:
        A number from 0 to longest, or MISSING.
    """
    return MISSING if rng.random() < missing_share else rng.randint(0, longest)


def create_row(rng: random.Random, month: int, is_fraud: bool) -> dict[str, str | int]:
    """Create one application.

    Args:
        rng: Seeded source of randomness.
        month: Month of the application, from 0.
        is_fraud: Label.

    Returns:
        Values keyed by column name, in the column order of Base.csv.
    """
    shift = max(month - LAST_STABLE_MONTH, 0)
    is_typical_fraud = is_fraud and rng.random() >= ORDINARY_FRAUD_SHARE
    systems = {**DEVICE_SYSTEMS, "linux": DEVICE_SYSTEMS["linux"] + 15 * shift}
    similarity = rng.betavariate(1, 4) if is_typical_fraud else rng.random()
    risk_score = rng.normalvariate(220 if is_typical_fraud else 125, 50)
    credit_limits = FRAUD_CREDIT_LIMITS if is_typical_fraud else CREDIT_LIMITS
    housing_statuses = FRAUD_HOUSING_STATUSES if is_typical_fraud else HOUSING_STATUSES
    return {
        "fraud_bool": int(is_fraud),
        "income": f"{rng.randint(1, 9) / 10:.1f}",
        "name_email_similarity": f"{similarity:.6f}",
        "prev_address_months_count": draw_months(rng, 200, missing_share=0.7),
        "current_address_months_count": draw_months(rng, 300, missing_share=0.01),
        "customer_age": rng.choice(range(20, 71, 10)),
        "days_since_request": f"{rng.expovariate(1):.6f}",
        "intended_balcon_amount": f"{rng.normalvariate(8, 15):.6f}",
        "payment_type": draw_code(rng, PAYMENT_TYPES),
        "zip_count_4w": max(round(rng.normalvariate(1500 + 150 * shift, 600)), 1),
        "velocity_6h": f"{rng.normalvariate(5600, 1500):.6f}",
        "velocity_24h": f"{rng.normalvariate(4800 - 250 * shift, 900):.6f}",
        "velocity_4w": f"{rng.normalvariate(5200 - 300 * shift, 500):.6f}",
        "bank_branch_count_8w": rng.randint(0, 30),
        "date_of_birth_distinct_emails_4w": rng.randint(0, 20),
        "employment_status": draw_code(rng, EMPLOYMENT_STATUSES),
        "credit_risk_score": round(risk_score),
        "email_is_free": draw_flag(rng, 0.5),
        "housing_status": draw_code(rng, housing_statuses),
        "phone_home_valid": draw_flag(rng, 0.4),
        "phone_mobile_valid": draw_flag(rng, 0.9),
        "bank_months_count": draw_months(rng, 32, missing_share=0.25),
        "has_other_cards": draw_flag(rng, 0.2),
        "proposed_credit_limit": f"{draw_code(rng, credit_limits):.1f}",
        "foreign_request": draw_flag(rng, 0.03),
        "source": draw_code(rng, SOURCES),
        "session_length_in_minutes": f"{rng.expovariate(1 / 7):.6f}",
        "device_os": draw_code(rng, systems),
        "keep_alive_session": draw_flag(rng, 0.15 if is_typical_fraud else 0.6),
        "device_distinct_emails_8w": 1 + draw_flag(rng, 0.03),
        "device_fraud_count": 0,
        "month": month,
    }


def write_fixture(output_path: Path, seed: int = DEFAULT_SEED) -> None:
    """Write the fixture as CSV, ordered by month.

    Args:
        output_path: File to create or overwrite.
        seed: Seed for all randomness.
    """
    rng = random.Random(seed)  # noqa: S311 - test data, not cryptography
    rows = []
    for month in range(MONTH_COUNT):
        labels = [True] * FRAUD_PER_MONTH + [False] * (ROWS_PER_MONTH - FRAUD_PER_MONTH)
        rng.shuffle(labels)
        rows += [create_row(rng, month, is_fraud) for is_fraud in labels]
    # Fixed line endings keep the bytes the same on Windows and Linux.
    with output_path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    """Parse the command line and write the fixture."""
    parser = argparse.ArgumentParser(description="Generate the small synthetic BAF test fixture.")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--output", type=Path, default=FIXTURE_PATH)
    arguments = parser.parse_args()
    write_fixture(arguments.output, arguments.seed)


if __name__ == "__main__":
    main()
