"""Read what the presenter says from the step table in docs/demo-guide.md.

The table is the only place with these texts. scripts/run_demo.py takes the titles of its banners
from here too, so the guide and the demo cannot differ.
"""

from pathlib import Path
from typing import NamedTuple

from fraudstream.exceptions import DemoError
from scripts.scorer_group import REPO_ROOT

GUIDE_PATH = REPO_ROOT / "docs" / "demo-guide.md"
TABLE_HEADER = "| Step | Title | What happens | Where to point | Talking point |"


class StepText(NamedTuple):
    """One row of the step table.

    Attributes:
        number: Position of the step, from 1.
        title: Name of the step.
        what_happens: What the demo is about to do.
        where_to_point: Grafana panel or page to show.
        talking_point: What to say.
    """

    number: int
    title: str
    what_happens: str
    where_to_point: str
    talking_point: str


def load_step_texts(path: Path = GUIDE_PATH) -> list[StepText]:
    """Read the step table.

    Args:
        path: Markdown file with a table that starts with TABLE_HEADER. No cell may contain a pipe.

    Returns:
        One entry per step, in order.

    Raises:
        DemoError: If the table is missing, a row does not have five filled cells, or the steps are
            not numbered from 1 without a gap.
    """
    lines = path.read_text(encoding="utf-8").splitlines()
    if TABLE_HEADER not in lines:
        raise DemoError(f"{path} has no table with the header {TABLE_HEADER}")
    texts = []
    # The line after the header only separates it from the rows.
    for line in lines[lines.index(TABLE_HEADER) + 2 :]:
        if not line.startswith("|"):
            break
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        number = len(texts) + 1
        if len(cells) != len(StepText._fields) or not all(cells) or cells[0] != str(number):
            raise DemoError(f"{path} needs five filled cells and the number {number} in: {line}")
        texts.append(StepText(number, *cells[1:]))
    return texts


def format_block(text: StepText, step_count: int) -> str:
    """Write what the presenter needs before a step.

    Args:
        text: Texts of the step.
        step_count: Number of steps in the demo.

    Returns:
        Several lines.
    """
    return "\n".join(
        [
            f"--- Next: step {text.number}/{step_count}, {text.title}",
            f"    What happens: {text.what_happens}",
            f"    Point at:     {text.where_to_point}",
            f"    Say:          {text.talking_point}",
        ]
    )
