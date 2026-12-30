"""Tests for the generated API page."""

from pathlib import Path
from typing import Any

import pytest

from fraudstream.data.event_models import TransactionEvent
from fraudstream.serving.api.scoring_routes import EXAMPLE_TRANSACTION
from scripts import generate_api_docs
from scripts.generate_api_docs import build_page, describe_type, main, split_docstring

pytestmark = pytest.mark.unit

MODELS: dict[str, Any] = {
    "Case": {
        "description": "A case.\n\nAttributes:\n    score: How likely it is,\n        or None.",
        "properties": {"score": {"type": "number"}},
        "required": ["score"],
    },
    "Role": {"type": "string", "enum": ["champion", "challenger"]},
}


def make_schema() -> dict[str, Any]:
    """Describe an API with one endpoint that needs a login."""
    reference = {"$ref": "#/components/schemas/Case"}
    return {
        "info": {"description": "An API."},
        "components": {
            "schemas": MODELS,
            "securitySchemes": {"cookie": {"description": "A cookie."}},
        },
        "paths": {
            "/cases": {
                "get": {
                    "description": "List cases. Newest first.\n\nArgs:\n    limit: Most cases.",
                    "security": [{"cookie": []}],
                    "parameters": [
                        {"name": "limit", "schema": {"type": "integer", "default": 5, "minimum": 1}}
                    ],
                    "responses": {
                        "200": {
                            "description": "The cases",
                            "content": {"application/json": {"schema": reference}},
                        },
                        "401": {"description": "Not logged in"},
                    },
                }
            }
        },
    }


def test_main_check_real_page_is_up_to_date() -> None:
    assert main(["--check"]) == 0


def test_main_check_outdated_page_fails_until_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    page = tmp_path / "api.md"
    page.write_text("old", encoding="utf-8")
    monkeypatch.setattr(generate_api_docs, "PAGE_PATH", page)

    assert main(["--check"]) == 1
    assert "make api-docs" in capsys.readouterr().err
    assert page.read_text(encoding="utf-8") == "old"
    assert main([]) == 0
    assert main(["--check"]) == 0


def test_example_transaction_is_valid() -> None:
    assert TransactionEvent.model_validate(EXAMPLE_TRANSACTION).amt == EXAMPLE_TRANSACTION["amt"]


def test_split_docstring_separates_description_and_names() -> None:
    arguments = "Args:\n    a: First,\n        or None.\n    b: Second."
    text = f"Do ``it``.\n\n{arguments}\n\nReturns:\n    c: No."

    assert split_docstring(text) == ("Do `it`.", {"a": "First, or null.", "b": "Second."})


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        ({"$ref": "#/components/schemas/Case"}, "[Case](#case)"),
        ({"$ref": "#/components/schemas/Role"}, "`champion` or `challenger`"),
        ({"anyOf": [{"type": "number"}, {"type": "null"}]}, "number or null"),
        ({"type": "string", "format": "date-time"}, "date-time"),
        ({"type": "array", "items": {"type": "string"}}, "list of string"),
        ({"type": "integer", "minimum": 1, "maximum": 200}, "integer, from 1 to 200"),
        ({"type": "string", "pattern": "a|b"}, r"string, matches `a\|b`"),
    ],
)
def test_describe_type(schema: dict[str, Any], expected: str) -> None:
    assert describe_type(schema, MODELS) == expected


def test_build_page_has_endpoint_parameters_answers_and_fields() -> None:
    page = build_page(make_schema())

    for line in (
        "| [`GET /cases`](#get-cases) | yes | List cases. |",
        "  --cookie session.txt",
        "| `limit` | integer, from 1 | `5` | Most cases. |",
        "| 200 | The cases | [Case](#case) |",
        "| 401 | Not logged in | |",
        "| `score` | number | yes | How likely it is, or null. |",
    ):
        assert line in page


def test_build_page_field_without_description_raises() -> None:
    schema = make_schema()
    case = schema["components"]["schemas"]["Case"] | {"description": "A case."}
    schema["components"]["schemas"] = {"Case": case}

    with pytest.raises(KeyError, match="score"):
        build_page(schema)
