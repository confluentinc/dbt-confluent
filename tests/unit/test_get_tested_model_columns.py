"""Unit tests for ConfluentAdapter.get_tested_model_columns.

Contract the implementation follows:

    adapter.get_tested_model_columns(main_sql: str, expect_columns: list[str]) -> list[ConfluentColumn]

- Does exactly ONE `connections.dry_run_schema(main_sql, ...)` call, with `main_sql` as the first
  argument, and reads nothing else: no relation lookup, no tested node, no contract.
- Returns one `ConfluentColumn` per column the dry run reports, in the dry run's order, built
  with `ConfluentColumn.create(name, castable_type(name, type))`. So `.name` is the column name,
  `.quoted` its backtick-quoted name, and `.data_type` the strictly castable type (a valid
  `CAST` target: `column_types.render_type` with NOT NULL stripped, e.g. `TIMESTAMP(3)`).
  The macro builds its name -> type and name -> quoted maps from `.name`, `.data_type`, `.quoted`.
- In this item every column gets the strict check: a constructed type raises
  UnsupportedColumnTypeError, whatever `expect_columns` says (narrowing to `expect` columns
  is a later item, so it isn't tested here).
"""

import inspect
from unittest.mock import MagicMock

import pytest
from confluent_sql.statement import Schema

from dbt.adapters.confluent.column import ConfluentColumn
from dbt.adapters.confluent.column_types import UnsupportedColumnTypeError
from dbt.adapters.confluent.impl import ConfluentAdapter

MAIN_SQL = "select id, ts from `__dbt__cte__src`"
NO_EXPECT_COLUMNS: list[str] = []


def column(name: str, type_: dict) -> dict:
    return {"name": name, "type": type_}


@pytest.fixture
def adapter() -> ConfluentAdapter:
    adapter = ConfluentAdapter.__new__(ConfluentAdapter)  # bypass __init__
    adapter.connections = MagicMock()
    return adapter


def dry_run_reports(adapter: ConfluentAdapter, columns: list[dict]) -> MagicMock:
    """Make the adapter's dry run report `columns`; returns the `dry_run_schema` mock."""
    adapter.connections.dry_run_schema.return_value = Schema.from_response({"columns": columns})
    return adapter.connections.dry_run_schema


def test_dry_runs_main_sql_exactly_once(adapter: ConfluentAdapter) -> None:
    dry_run = dry_run_reports(adapter, [column("id", {"type": "BIGINT", "nullable": True})])

    adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS)

    dry_run.assert_called_once()
    assert dry_run.call_args.args[0] == MAIN_SQL


def test_returns_every_column_in_order_with_quoted_name_and_castable_type(
    adapter: ConfluentAdapter,
) -> None:
    dry_run_reports(
        adapter,
        [
            column("id", {"type": "BIGINT", "nullable": False}),  # NOT NULL is stripped
            column(
                "ts", {"type": "TIMESTAMP_WITHOUT_TIME_ZONE", "nullable": True, "precision": 3}
            ),
            column(
                "ltz", {"type": "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "nullable": True, "precision": 3}
            ),
            column("price", {"type": "DECIMAL", "nullable": True, "precision": 10, "scale": 2}),
        ],
    )

    columns = adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS)

    assert all(isinstance(c, ConfluentColumn) for c in columns)
    assert [(c.name, c.quoted, c.data_type) for c in columns] == [
        ("id", "`id`", "BIGINT"),
        ("ts", "`ts`", "TIMESTAMP(3)"),
        ("ltz", "`ltz`", "TIMESTAMP_LTZ(3)"),
        ("price", "`price`", "DECIMAL(10, 2)"),
    ]


def test_takes_no_tested_node_or_contract(adapter: ConfluentAdapter) -> None:
    parameters = list(inspect.signature(adapter.get_tested_model_columns).parameters)

    assert parameters == ["main_sql", "expect_columns"]


def test_never_reads_a_relation(adapter: ConfluentAdapter) -> None:
    """The tested model's deployed table (and its contract) are not consulted."""
    dry_run_reports(adapter, [column("id", {"type": "BIGINT", "nullable": True})])
    adapter.get_relation = MagicMock()
    adapter.get_columns_in_relation = MagicMock()

    adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS)

    adapter.get_relation.assert_not_called()
    adapter.get_columns_in_relation.assert_not_called()


def test_constructed_type_is_rejected_with_the_column_named(adapter: ConfluentAdapter) -> None:
    dry_run_reports(
        adapter,
        [column("tags", {"type": "ARRAY", "nullable": True, "elementType": {"type": "INTEGER"}})],
    )

    with pytest.raises(UnsupportedColumnTypeError, match="tags"):
        adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS)
