"""Unit tests for ConfluentAdapter.validate_fixture_rows, which dbt-core's `validate_fixture_rows`
hook calls with a `dict` or `csv` fixture's rows (never a `format: sql` fixture's).

- A row supplying a value for a constructed-type column of the input relation is refused, naming
  the column, whatever the key's case.
- Omitting that column, giving it null, or supplying only scalar columns passes.
- Rows that supply nothing make no dry run.
"""

from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.statement import Schema

from dbt.adapters.confluent.column_types import UnsupportedColumnTypeError
from dbt.adapters.confluent.impl import ConfluentAdapter
from tests.unit._helpers import relation

INPUT = relation("src")
SCALAR_COLUMN = "id"
ARRAY_COLUMN = "tags"
INPUT_COLUMNS = Schema.from_response(
    {
        "columns": [
            {"name": SCALAR_COLUMN, "type": {"type": "BIGINT", "nullable": True}},
            {
                "name": ARRAY_COLUMN,
                "type": {
                    "type": "ARRAY",
                    "nullable": True,
                    "element_type": {"type": "BIGINT", "nullable": True},
                },
            },
        ]
    }
)


@pytest.fixture
def adapter() -> ConfluentAdapter:
    adapter = ConfluentAdapter.__new__(ConfluentAdapter)  # bypass __init__
    adapter.connections = MagicMock()
    adapter.connections.dry_run_schema.return_value = INPUT_COLUMNS
    return adapter


@pytest.mark.parametrize("key", [ARRAY_COLUMN, ARRAY_COLUMN.upper()])
def test_a_row_supplying_a_constructed_column_is_refused_naming_it(
    adapter: ConfluentAdapter, key: str
) -> None:
    rows = [{SCALAR_COLUMN: 1}, {SCALAR_COLUMN: 2, key: [1, 2]}]

    with pytest.raises(UnsupportedColumnTypeError, match=f"'{ARRAY_COLUMN}'.*ARRAY"):
        adapter.validate_fixture_rows(INPUT, rows)

    # No execution_mode: the profile's, as for the INSERT that loads the fixture.
    adapter.connections.dry_run_schema.assert_called_once_with(f"select * from {INPUT}")


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param([{SCALAR_COLUMN: 1}], id="omitted"),
        pytest.param([{SCALAR_COLUMN: 1, ARRAY_COLUMN: None}], id="explicit-null"),
    ],
)
def test_rows_not_supplying_the_constructed_column_pass(
    adapter: ConfluentAdapter, rows: list[dict[str, Any]]
) -> None:
    adapter.validate_fixture_rows(INPUT, rows)


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param([], id="no-rows"),
        pytest.param([{SCALAR_COLUMN: None, ARRAY_COLUMN: None}], id="all-null"),
    ],
)
def test_rows_supplying_nothing_make_no_dry_run(
    adapter: ConfluentAdapter, rows: list[dict[str, Any]]
) -> None:
    adapter.validate_fixture_rows(INPUT, rows)

    adapter.connections.dry_run_schema.assert_not_called()
