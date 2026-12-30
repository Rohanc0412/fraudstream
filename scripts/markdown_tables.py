"""Read tables and sections of the Markdown pages.

Some tables in the docs are the only home of their content: the demo steps, the measured results and
the code tour. The scripts that use or check them find a table by its header and a section by the
anchor that links use.
"""

import re

from fraudstream.exceptions import DocumentationError

CELL_SEPARATOR = re.compile(r"(?<!\\)\|")
HEADING = re.compile(r"(#+) (.+)")


def split_cells(line: str) -> list[str]:
    """Split a line of a Markdown table.

    Args:
        line: The line, with a bar at both ends. A bar inside a cell needs a backslash.

    Returns:
        The text of each cell.
    """
    return [cell.strip() for cell in CELL_SEPARATOR.split(line.strip().strip("|"))]


def find_tables(text: str) -> dict[str, list[str]]:
    """Find every table outside code blocks.

    Args:
        text: Markdown.

    Returns:
        From the header line to the lines of the rows. Tables with the same header are joined, in
        the order of the page.
    """
    tables: dict[str, list[str]] = {}
    lines = re.sub(r"^```.*?^```", "", text, flags=re.DOTALL | re.MULTILINE).splitlines()
    rows = None
    for line, next_line in zip(lines, [*lines[1:], ""], strict=True):
        if not line.startswith("|"):
            rows = None
        elif rows is not None and not line.startswith("| ---"):
            rows.append(line)
        elif next_line.startswith("| ---"):
            rows = tables.setdefault(line, [])
    return tables


def read_table(text: str, header: str) -> list[dict[str, str]]:
    """Read the rows of the table with a header.

    Args:
        text: Markdown.
        header: The whole header line.

    Returns:
        One dictionary per row, from column name to cell.

    Raises:
        DocumentationError: If there is no such table, or a row has another number of cells.
    """
    tables = find_tables(text)
    if header not in tables:
        raise DocumentationError(f"there is no table with the header {header}")
    columns, rows = split_cells(header), []
    for line in tables[header]:
        cells = split_cells(line)
        if len(cells) != len(columns):
            raise DocumentationError(f"the header has {len(columns)} cells, but not the row {line}")
        rows.append(dict(zip(columns, cells, strict=True)))
    return rows


def make_anchor(heading: str) -> str:
    """Compute the anchor of a heading, as MkDocs does.

    Args:
        heading: Text of the heading, without the number signs.

    Returns:
        The part of a link after the number sign.
    """
    return re.sub(r"[\s-]+", "-", re.sub(r"[^\w\s-]", "", heading).strip().lower())


def read_section(text: str, anchor: str) -> tuple[str, str]:
    """Find a section by its anchor.

    Args:
        text: Markdown.
        anchor: Output of make_anchor for its heading.

    Returns:
        The heading, and the text up to the next heading of the same or a higher level.

    Raises:
        DocumentationError: If no heading has this anchor.
    """
    heading, level, body, is_code = "", 0, [], False
    for line in text.splitlines():
        is_code ^= line.startswith("```")
        match = None if is_code else HEADING.fullmatch(line)
        if match and heading and len(match[1]) <= level:
            break
        if match and not heading and make_anchor(match[2]) == anchor:
            heading, level = match[2], len(match[1])
        elif heading:
            body.append(line)
    if not heading:
        raise DocumentationError(f"there is no section #{anchor}")
    return heading, "\n".join(body)
