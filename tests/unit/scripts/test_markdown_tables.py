"""Tests for reading tables and sections of Markdown."""

import pytest

from fraudstream.exceptions import DocumentationError
from scripts.markdown_tables import (
    find_tables,
    make_anchor,
    read_section,
    read_table,
    split_cells,
)

pytestmark = pytest.mark.unit

HEADER = "| Name | Value |"
PAGE = f"""# Page
## First
{HEADER}
| --- | --- |
| a | 1 |
| b | 2 |

```text
# not a heading
{HEADER}
| --- | --- |
| code | 9 |
```

### Part of first

Text

## Second one: `x`

{HEADER}
| --- | --- |
| c | 3 |
"""


def test_split_cells_escaped_bar_stays_in_its_cell() -> None:
    assert split_cells(r"| a \| b | c |") == [r"a \| b", "c"]


def test_find_tables_joins_equal_headers_and_skips_code() -> None:
    assert find_tables(PAGE) == {HEADER: ["| a | 1 |", "| b | 2 |", "| c | 3 |"]}


def test_find_tables_table_without_rows_is_empty() -> None:
    assert find_tables(f"{HEADER}\n| --- | --- |\n") == {HEADER: []}


def test_read_table_gives_cells_by_column() -> None:
    assert read_table(PAGE, HEADER)[0] == {"Name": "a", "Value": "1"}


def test_read_table_unknown_header_raises() -> None:
    with pytest.raises(DocumentationError, match="no table"):
        read_table(PAGE, "| Other |")


def test_read_table_row_with_other_number_of_cells_raises() -> None:
    with pytest.raises(DocumentationError, match="2 cells"):
        read_table(f"{HEADER}\n| --- | --- |\n| a |\n", HEADER)


@pytest.mark.parametrize(
    ("heading", "anchor"),
    [
        ("Load test", "load-test"),
        ("With `tactic_shift`", "with-tactic_shift"),
        ("POST /score", "post-score"),
        ("ADR-0047: Gate on cost", "adr-0047-gate-on-cost"),
    ],
)
def test_make_anchor_equals_the_one_of_mkdocs(heading: str, anchor: str) -> None:
    assert make_anchor(heading) == anchor


def test_read_section_ends_at_next_heading_of_same_level() -> None:
    heading, text = read_section(PAGE, "first")

    assert heading == "First"
    assert "### Part of first" in text
    assert "Second" not in text


def test_read_section_ignores_headings_in_code() -> None:
    with pytest.raises(DocumentationError, match="#not-a-heading"):
        read_section(PAGE, "not-a-heading")
