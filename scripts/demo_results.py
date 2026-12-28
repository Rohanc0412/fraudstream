"""Write what a demo has measured into docs/results.md.

One row per mode, which a later run of the same mode replaces.
"""

from datetime import date
from pathlib import Path
from typing import NamedTuple

from fraudstream.exceptions import DemoError

TABLE_HEADER = (
    "| Mode | Date | Alert to 100%, simulated | Alert to 100%, real | Trainings | Capture before "
    "| Lowest capture | Capture after | Rollback of the bad model | Whole demo | Machine |"
)


class DemoResult(NamedTuple):
    """Measured values of one demo.

    Attributes:
        days_to_full_traffic: Event time from the trigger to the canary share of 100%.
        minutes_to_full_traffic: Real time for the same, without the pauses of a presenter.
        trainings: Number of retrainings until one passed the gate.
        capture_before: Highest live capture rate before the drop.
        capture_lowest: Lowest live capture rate.
        capture_after: Capture rate of the new version on the fraud that it decided.
        rollback_reason: Why the bad model was rolled back.
    """

    days_to_full_traffic: float
    minutes_to_full_traffic: float
    trainings: int
    capture_before: float
    capture_lowest: float
    capture_after: float
    rollback_reason: str


def write_result(
    path: Path,
    mode_name: str,
    measured_on: date,
    result: DemoResult,
    demo_minutes: float,
    machine: str,
) -> None:
    """Add the row of a mode, or replace the one of an earlier run.

    Args:
        path: Markdown file with a table that starts with TABLE_HEADER.
        mode_name: Mode of the demo.
        measured_on: Day of the run.
        result: The measured values.
        demo_minutes: Real time of the whole demo.
        machine: Description of the hardware.

    Raises:
        DemoError: If the file has no such table.
    """
    lines = path.read_text(encoding="utf-8").splitlines()
    if TABLE_HEADER not in lines:
        raise DemoError(f"{path} has no table for the results of the demo")
    first = lines.index(TABLE_HEADER) + 2
    end = first
    while end < len(lines) and lines[end].startswith("|"):
        end += 1
    start_of_row = f"| `{mode_name}` |"
    rows = [line for line in lines[first:end] if not line.startswith(start_of_row)]
    cells = [
        measured_on.isoformat(),
        f"{result.days_to_full_traffic:.1f} days",
        f"{result.minutes_to_full_traffic:.1f} min",
        str(result.trainings),
        f"{result.capture_before:.2f}",
        f"{result.capture_lowest:.2f}",
        f"{result.capture_after:.2f}",
        f"`{result.rollback_reason}`",
        f"{demo_minutes:.1f} min",
        machine,
    ]
    lines[first:end] = sorted([*rows, f"{start_of_row} {' | '.join(cells)} |"])
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
