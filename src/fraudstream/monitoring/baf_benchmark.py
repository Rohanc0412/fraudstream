"""Check drift detection and the promotion gate on a second dataset, month by month.

Runs offline on the Bank Account Fraud (BAF) data, which has real changes over time, and writes a
table to docs/results.md. Drift is measured by drift_detector and the decision is made by
promotion_gate, as in the live system; only the handling of BAF's columns is here. It upholds the
rule that splits are by time: a model is only ever judged on a month after its training months.

Usage: uv run python -m fraudstream.monitoring.baf_benchmark --measured-on YYYY-MM-DD
[--input PATH] [--output PATH]
"""

import argparse
import os
import platform
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import NamedTuple, cast

import lightgbm as lgb
import numpy as np
import numpy.typing as npt
import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

from fraudstream.data.schemas import summarize_failures
from fraudstream.exceptions import DataValidationError
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.drift_detector import create_reference, detect_drift, load_drift_config
from fraudstream.registry.model_loader import LoadedModel
from fraudstream.training.evaluation import compute_group_metrics, validate_scores
from fraudstream.training.promotion_gate import GateMetrics, compare, summarize
from fraudstream.training.thresholds import choose_thresholds, load_threshold_config
from fraudstream.training.train_baseline import fit_model, load_model_config

DEFAULT_INPUT_PATH = Path("data/baf/Base.csv")
DEFAULT_OUTPUT_PATH = Path("docs/results.md")

LABEL = "fraud_bool"
MONTH = "month"
# BAF holds account applications, not payments. The credit limit is what a fraudster can take, so
# it stands for the amount of a transaction in the gate's cost.
AMOUNT = "proposed_credit_limit"
# Takes the place of the merchant category in the gate's slices. BAF has no time of day.
SLICE = "payment_type"
CATEGORICAL_COLUMNS = ("payment_type", "employment_status", "housing_status", "source", "device_os")
NUMERICAL_COLUMNS = (
    "income",
    "name_email_similarity",
    "prev_address_months_count",
    "current_address_months_count",
    "customer_age",
    "days_since_request",
    "intended_balcon_amount",
    "zip_count_4w",
    "velocity_6h",
    "velocity_24h",
    "velocity_4w",
    "bank_branch_count_8w",
    "date_of_birth_distinct_emails_4w",
    "credit_risk_score",
    "email_is_free",
    "phone_home_valid",
    "phone_mobile_valid",
    "bank_months_count",
    "has_other_cards",
    "proposed_credit_limit",
    "foreign_request",
    "session_length_in_minutes",
    "keep_alive_session",
    "device_distinct_emails_8w",
)
# Without the month, which is time and not a feature, and device_fraud_count, which is always 0.
MODEL_COLUMNS = [*NUMERICAL_COLUMNS, *CATEGORICAL_COLUMNS]
BAF_SCHEMA = pa.DataFrameSchema(
    {
        LABEL: pa.Column(int, pa.Check.isin([0, 1])),
        MONTH: pa.Column(int, pa.Check.in_range(0, 7)),
        **{name: pa.Column(float, coerce=True) for name in NUMERICAL_COLUMNS},
        **{name: pa.Column(str) for name in CATEGORICAL_COLUMNS},
    }
)

TRAINING_MONTHS = 3
EVALUATED_MONTHS = range(TRAINING_MONTHS, 8)

SECTION_HEADING = "## BAF drift benchmark"
# Only the text between these lines is replaced, so comments written around it survive a new run.
START_MARKER = "<!-- baf-benchmark:start -->"
END_MARKER = "<!-- baf-benchmark:end -->"


class MonthResult(NamedTuple):
    """Outcome of one month; the field names are the columns of the table.

    Attributes:
        month: Month that both models were judged on.
        drift_flag: Whether the month has drifted from the champion's training months.
        champion_pr_auc: PR-AUC of the model trained on the first months.
        retrained_pr_auc: PR-AUC of the model trained on the months right before this one.
        gate: ``passed``, or ``rejected`` with the reasons.
    """

    month: int
    drift_flag: bool
    champion_pr_auc: float
    retrained_pr_auc: float
    gate: str


def load_applications(path: Path) -> pd.DataFrame:
    """Read and check a BAF file.

    Args:
        path: CSV file with the columns of Base.csv.

    Returns:
        The label, the month and MODEL_COLUMNS, with names as categorical columns.

    Raises:
        DataValidationError: If a column is missing or holds a wrong value, or a month has no rows.
    """
    try:
        table = BAF_SCHEMA.validate(pd.read_csv(path), lazy=True)
    except SchemaErrors as error:
        raise DataValidationError(f"{path}: {summarize_failures(error.failure_cases)}") from None
    missing = set(range(EVALUATED_MONTHS.stop)) - set(table[MONTH])
    if missing:
        raise DataValidationError(f"{path} has no rows for the months {sorted(missing)}")
    categories = dict.fromkeys(CATEGORICAL_COLUMNS, "category")
    return table[[LABEL, MONTH, *MODEL_COLUMNS]].astype(categories)


def score_applications(booster: lgb.Booster, rows: pd.DataFrame) -> npt.NDArray[np.float64]:
    """Compute fraud scores for BAF rows.

    Args:
        booster: Model from train_on_months.
        rows: Rows from load_applications.

    Returns:
        One probability per row.
    """
    return np.asarray(booster.predict(rows[MODEL_COLUMNS]), dtype=np.float64)


def train_on_months(applications: pd.DataFrame, months: range) -> LoadedModel:
    """Train a model on some months and choose its decline threshold without looking later.

    The threshold is chosen on the last of the months, with a first model that has not seen it. The
    returned model is then trained on all of them, so that it knows the latest fraud.

    Args:
        applications: Rows from load_applications.
        months: Training months, at least two.

    Returns:
        The model with its thresholds, named after its months.
    """
    params = load_model_config().params
    train = applications[applications[MONTH].isin(months)]
    is_last = train[MONTH] == months[-1]
    earlier, last = train[~is_last], train[is_last]

    first_model = fit_model(earlier[MODEL_COLUMNS], earlier[LABEL], params)
    thresholds = choose_thresholds(
        last[LABEL], last[AMOUNT], score_applications(first_model, last), load_threshold_config()
    )
    return LoadedModel(
        f"months {months[0]}-{months[-1]}",
        fit_model(train[MODEL_COLUMNS], train[LABEL], params),
        thresholds.decline_threshold,
        thresholds.review_threshold,
    )


def measure_month(model: LoadedModel, rows: pd.DataFrame) -> GateMetrics:
    """Compute what the promotion gate compares, from BAF's columns.

    Args:
        model: Model from train_on_months.
        rows: Rows of a later month.

    Returns:
        The metrics of the model.
    """
    labels, scores = validate_scores(rows[LABEL], score_applications(model.booster, rows))
    slices = compute_group_metrics(rows[SLICE].astype(str), labels, scores)
    return summarize(labels, rows[AMOUNT], scores, model.decline_threshold, slices)


def run_benchmark(applications: pd.DataFrame) -> list[MonthResult]:
    """Compare the first model with a retrained one in every later month.

    The champion stays the same in all months, whatever the gate decides. Each row then answers
    the same question: what is a retraining worth, compared with none since the start?

    Args:
        applications: Rows from load_applications.

    Returns:
        One result for each of EVALUATED_MONTHS.
    """
    drift_config = load_drift_config()
    first_months = range(TRAINING_MONTHS)
    champion = train_on_months(applications, first_months)
    reference = create_reference(
        applications[applications[MONTH].isin(first_months)],
        # The champion was trained on every earlier row, so it has no fair scores to compare with.
        np.empty(0),
        drift_config.reference_rows,
        int(load_model_config().params["seed"]),
        MODEL_COLUMNS,
    )

    results = []
    for month in EVALUATED_MONTHS:
        rows = applications[applications[MONTH] == month]
        drift = detect_drift(
            reference,
            rows[MODEL_COLUMNS],
            np.empty(0),
            drift_config.feature_threshold,
            CATEGORICAL_COLUMNS,
        )
        retrained = train_on_months(applications, range(month - TRAINING_MONTHS, month))
        old, new = measure_month(champion, rows), measure_month(retrained, rows)
        has_passed, reasons = compare(old, new)
        has_drifted = (
            drift.drift_share is not None and drift.drift_share > drift_config.share_alert_threshold
        )
        result = MonthResult(
            month=month,
            drift_flag=has_drifted,
            # compare has raised already if there is no PR-AUC.
            champion_pr_auc=cast(float, old.pr_auc),
            retrained_pr_auc=cast(float, new.pr_auc),
            gate="passed" if has_passed else f"rejected: {', '.join(reasons)}",
        )
        get_logger("baf_benchmark").info(
            "compared month",
            extra={
                **result._asdict(),
                "model_version": retrained.version,
                "drift_share": drift.drift_share,
                "drifted_features": [
                    name
                    for name, value in drift.feature_drift.items()
                    if value >= drift_config.feature_threshold
                ],
                "champion_cost": old.cost,
                "retrained_cost": new.cost,
                "champion_false_decline_rate": old.false_decline_rate,
                "retrained_false_decline_rate": new.false_decline_rate,
            },
        )
        results.append(result)
    return results


def format_table(results: Sequence[MonthResult]) -> str:
    """Write the results as a Markdown table.

    Args:
        results: One result per month.

    Returns:
        A header and one line per month, without a line break at the end.
    """
    lines = [
        f"| {' | '.join(MonthResult._fields)} |",
        f"|{' --- |' * len(MonthResult._fields)}",
    ]
    lines += [
        f"| {result.month} | {'yes' if result.drift_flag else 'no'} "
        f"| {result.champion_pr_auc:.4f} | {result.retrained_pr_auc:.4f} | {result.gate} |"
        for result in results
    ]
    return "\n".join(lines)


def describe_run(measured_on: date, input_path: Path, row_count: int) -> str:
    """Say when, where and on what data the table was measured.

    Args:
        measured_on: Day of the run.
        input_path: BAF file.
        row_count: Number of rows in it.

    Returns:
        One paragraph, short enough for the line length of the docs.
    """
    machine = f"{platform.system()} {platform.release()}, {platform.machine()}"
    return (
        f"Measured on {measured_on.isoformat()} with `{input_path.name}`, {row_count:,} rows,\n"
        f"on {machine}, {os.cpu_count()} threads."
    )


def write_section(path: Path, content: str) -> None:
    """Put the content between the markers of the benchmark's section.

    Args:
        path: Markdown file. The section is added at its end if it has none.
        content: Text that replaces the one of an earlier run.

    Raises:
        DataValidationError: If only one marker is there, or they are in the wrong order.
    """
    text = path.read_text(encoding="utf-8")
    block = f"{START_MARKER}\n\n{content}\n\n{END_MARKER}"
    start, end = text.find(START_MARKER), text.find(END_MARKER)
    if start == end == -1:
        text = f"{text.rstrip()}\n\n{SECTION_HEADING}\n\n{block}\n"
    elif 0 <= start < end:
        text = text[:start] + block + text[end + len(END_MARKER) :]
    else:
        raise DataValidationError(f"{path} needs {START_MARKER} before {END_MARKER}")
    path.write_text(text, encoding="utf-8", newline="\n")


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line, run the benchmark and write its table.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Run the drift benchmark on the BAF data.")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT_PATH)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH, help="Markdown file")
    parser.add_argument(
        "--measured-on", type=date.fromisoformat, required=True, help="day of the run, for the docs"
    )
    options = parser.parse_args(arguments)

    applications = load_applications(options.input)
    table = format_table(run_benchmark(applications))
    run = describe_run(options.measured_on, options.input, len(applications))
    write_section(options.output, f"{run}\n\n{table}")


if __name__ == "__main__":
    main()
