"""Unit tests for ConfluentAdapter.get_tested_model_columns.

Contract the implementation follows:

    adapter.get_tested_model_columns(main_sql: str, expect_columns: list[str]) -> list[ConfluentColumn]

- Does exactly ONE `connections.dry_run_schema(main_sql)` call, passing no execution_mode so the
  profile's is used, as for the main query, and reads nothing else: no relation lookup, no tested
  node, no contract.
- Returns one `ConfluentColumn` per column the dry run reports, in the dry run's order, built
  with `ConfluentColumn.create(name, castable_type(name, type))`. So `.name` is the column name,
  `.quoted` its backtick-quoted name, and `.data_type` the strictly castable type (a valid
  `CAST` target: `column_types.get_ddl_type` with NOT NULL stripped, e.g. `TIMESTAMP(3)`).
  The macro builds its name -> type and name -> quoted maps from `.name`, `.data_type`, `.quoted`.
- Narrowing to `expect_columns` (matched case-insensitively, since unit.sql lowercases the
  `expect` keys and the dry run may spell a name differently):
  * a column named in `expect_columns` is STRICT: `data_type` is its castable type (NOT NULL
    stripped), and a constructed type (ARRAY, MAP, ROW, MULTISET, interval) raises
    UnsupportedColumnTypeError naming the column.
  * a column NOT named is DISPLAY-ONLY: it is still returned, as a `ConfluentColumn` whose
    `data_type` is the `dry_run_types.display_type` label of its dry-run type (e.g.
    `ARRAY<INT>`, `TIMESTAMP(3) WITH LOCAL TIME ZONE`, no top-level NOT NULL). No castability
    check runs, so ARRAY/MAP/ROW/MULTISET/interval/RAW columns never raise. The label is NOT a
    valid CAST target in general, so unit.sql must only ever cast `expect` columns.
- With empty `expect_columns` (the `expect` has no rows), nothing is cast, so NO column is checked:
  every column is display-only, exactly like an unnamed column above, and never raises.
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


def test_dry_runs_main_sql_exactly_once_in_the_profiles_mode_by_default(
    adapter: ConfluentAdapter,
) -> None:
    """No execution_mode is passed, so dry_run_schema uses the profile's."""
    dry_run = dry_run_reports(adapter, [column("id", {"type": "BIGINT", "nullable": True})])

    adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS)

    dry_run.assert_called_once_with(MAIN_SQL, execution_mode=None)


def test_dry_runs_main_sql_in_the_given_mode(adapter: ConfluentAdapter) -> None:
    """The unit test passes the mode its main query runs in, so the dry run plans it the same."""
    dry_run = dry_run_reports(adapter, [column("id", {"type": "BIGINT", "nullable": True})])

    adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS, "streaming_query")

    dry_run.assert_called_once_with(MAIN_SQL, execution_mode="streaming_query")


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

    columns = adapter.get_tested_model_columns(MAIN_SQL, ["id", "ts", "ltz", "price"])

    assert all(isinstance(c, ConfluentColumn) for c in columns)
    assert [(c.name, c.quoted, c.data_type) for c in columns] == [
        ("id", "`id`", "BIGINT"),
        ("ts", "`ts`", "TIMESTAMP(3)"),
        ("ltz", "`ltz`", "TIMESTAMP_LTZ(3)"),
        ("price", "`price`", "DECIMAL(10, 2)"),
    ]


def test_takes_no_tested_node_or_contract(adapter: ConfluentAdapter) -> None:
    parameters = list(inspect.signature(adapter.get_tested_model_columns).parameters)

    assert parameters == ["main_sql", "expect_columns", "execution_mode"]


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
        [
            column(
                "tags",
                {
                    "type": "ARRAY",
                    "nullable": True,
                    "element_type": {"type": "INTEGER", "nullable": True},
                },
            )
        ],
    )

    with pytest.raises(UnsupportedColumnTypeError, match="tags"):
        adapter.get_tested_model_columns(MAIN_SQL, ["tags"])


# --- Narrowing to `expect` columns ---

ARRAY_COLUMN = column(
    "tags",
    {"type": "ARRAY", "nullable": True, "element_type": {"type": "INTEGER", "nullable": True}},
)
MAP_COLUMN = column(
    "attrs",
    {
        "type": "MAP",
        "nullable": True,
        "key_type": {"type": "VARCHAR", "nullable": False, "length": 2147483647},
        "value_type": {"type": "INTEGER", "nullable": True},
    },
)
RAW_COLUMN = column("blob", {"type": "RAW", "nullable": True})
ID_COLUMN = column("id", {"type": "BIGINT", "nullable": True})
LTZ_COLUMN = column(
    "ltz", {"type": "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "nullable": True, "precision": 3}
)


def data_types(columns: list[ConfluentColumn]) -> dict[str, str]:
    return {c.name: c.data_type for c in columns}


def test_narrowing_still_dry_runs_exactly_once(adapter: ConfluentAdapter) -> None:
    dry_run = dry_run_reports(adapter, [ID_COLUMN, ARRAY_COLUMN])

    adapter.get_tested_model_columns(MAIN_SQL, ["id"])

    dry_run.assert_called_once()
    assert dry_run.call_args.args[0] == MAIN_SQL


def test_unnamed_constructed_and_raw_columns_do_not_raise_and_get_a_display_label(
    adapter: ConfluentAdapter,
) -> None:
    dry_run_reports(adapter, [ID_COLUMN, ARRAY_COLUMN, MAP_COLUMN, RAW_COLUMN])

    columns = adapter.get_tested_model_columns(MAIN_SQL, ["id"])

    assert all(isinstance(c, ConfluentColumn) for c in columns)
    assert [c.name for c in columns] == ["id", "tags", "attrs", "blob"]  # all kept, in order
    assert data_types(columns) == {
        "id": "BIGINT",
        "tags": "ARRAY<INT>",
        "attrs": "MAP<VARCHAR(2147483647) NOT NULL, INT>",
        "blob": "RAW",
    }


def test_unnamed_column_gets_a_display_label_not_a_castable_type(
    adapter: ConfluentAdapter,
) -> None:
    dry_run_reports(adapter, [ID_COLUMN, LTZ_COLUMN])

    unnamed = data_types(adapter.get_tested_model_columns(MAIN_SQL, ["id"]))
    named = data_types(adapter.get_tested_model_columns(MAIN_SQL, ["id", "ltz"]))

    assert unnamed["ltz"] == "TIMESTAMP(3) WITH LOCAL TIME ZONE"  # a label, not a CAST target
    assert named["ltz"] == "TIMESTAMP_LTZ(3)"  # castable


def test_named_constructed_column_raises_with_the_column_named(adapter: ConfluentAdapter) -> None:
    dry_run_reports(adapter, [ID_COLUMN, ARRAY_COLUMN])

    with pytest.raises(UnsupportedColumnTypeError, match="tags"):
        adapter.get_tested_model_columns(MAIN_SQL, ["id", "tags"])


def test_expect_names_match_case_insensitively(adapter: ConfluentAdapter) -> None:
    dry_run_reports(adapter, [ID_COLUMN, LTZ_COLUMN, ARRAY_COLUMN])

    columns = adapter.get_tested_model_columns(MAIN_SQL, ["ID", "LTZ"])

    assert data_types(columns)["ltz"] == "TIMESTAMP_LTZ(3)"  # strict although spelled `LTZ`
    with pytest.raises(UnsupportedColumnTypeError, match="tags"):
        adapter.get_tested_model_columns(MAIN_SQL, ["TAGS"])


def test_without_expect_columns_every_column_is_display_only_and_none_raises(
    adapter: ConfluentAdapter,
) -> None:
    """With no expect rows nothing is cast, so there is nothing to check a type against."""
    dry_run = dry_run_reports(adapter, [ID_COLUMN, LTZ_COLUMN, ARRAY_COLUMN, MAP_COLUMN])

    columns = adapter.get_tested_model_columns(MAIN_SQL, NO_EXPECT_COLUMNS)

    assert data_types(columns) == {
        "id": "BIGINT",
        "ltz": "TIMESTAMP(3) WITH LOCAL TIME ZONE",  # a display label, not the castable type
        "tags": "ARRAY<INT>",
        "attrs": "MAP<VARCHAR(2147483647) NOT NULL, INT>",
    }
    dry_run.assert_called_once()


def test_not_null_is_stripped_from_the_castable_type_of_an_expect_column(
    adapter: ConfluentAdapter,
) -> None:
    dry_run_reports(
        adapter,
        [
            column("pk", {"type": "BIGINT", "nullable": False}),
            column("name", {"type": "VARCHAR", "nullable": False, "length": 20}),
            column("price", {"type": "DECIMAL", "nullable": False, "precision": 10, "scale": 2}),
        ],
    )

    columns = adapter.get_tested_model_columns(MAIN_SQL, ["pk", "name", "price"])

    assert data_types(columns) == {
        "pk": "BIGINT",
        "name": "VARCHAR(20)",
        "price": "DECIMAL(10, 2)",
    }
    assert not any("NOT NULL" in c.data_type for c in columns)
