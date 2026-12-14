"""Unit tests for ConfluentAdapter.insert_fixture.

A `given` fixture is only examined after Flink rejects its INSERT, so a valid fixture is never
refused (a `format: sql` fixture may supply an ARRAY value that a YAML row cannot):

- The INSERT succeeds: nothing else runs, in particular no dry run, whatever the body supplies.
- The INSERT fails and the body supplies a value for a constructed-type column: that column is
  named in an UnsupportedColumnTypeError, chained to the INSERT's own error.
- The INSERT fails for another reason (nothing supplied, or a scalar supplied): the INSERT's
  own error propagates unchanged.
- The INSERT fails and the diagnosis itself fails: the INSERT's own error propagates.
"""

from unittest.mock import MagicMock, patch

import pytest
from confluent_sql.statement import Schema
from dbt_common.exceptions import DbtDatabaseError

from dbt.adapters.confluent.column_types import UnsupportedColumnTypeError
from dbt.adapters.confluent.impl import ConfluentAdapter
from tests.unit._helpers import relation

FIXTURE = relation("__dbt__cte__src")
INSERT_SQL = f"INSERT INTO {FIXTURE} <body>"
SUPPLIES_TAGS = "select cast(1 as bigint) as `id`, cast(array[1] as array<bigint>) as `tags`"
SUPPLIES_ONLY_ID = "select cast(1 as bigint) as `id`, cast(null as array<bigint>) as `tags`"
ARRAY_COLUMNS = Schema.from_response(
    {
        "columns": [
            {"name": "id", "type": {"type": "BIGINT", "nullable": True}},
            {
                "name": "tags",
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
    adapter.connections.dry_run_schema.return_value = ARRAY_COLUMNS
    return adapter


def test_a_successful_insert_runs_no_dry_run(adapter: ConfluentAdapter) -> None:
    with patch.object(ConfluentAdapter, "execute") as execute:
        adapter.insert_fixture(FIXTURE, INSERT_SQL, SUPPLIES_TAGS)

    execute.assert_called_once_with(INSERT_SQL, auto_begin=True)
    adapter.connections.dry_run_schema.assert_not_called()


def test_a_failed_insert_supplying_a_constructed_column_names_it(
    adapter: ConfluentAdapter,
) -> None:
    insert_error = DbtDatabaseError("parse error")
    with patch.object(ConfluentAdapter, "execute", side_effect=insert_error):
        with pytest.raises(UnsupportedColumnTypeError, match="'tags'.*ARRAY") as raised:
            adapter.insert_fixture(FIXTURE, INSERT_SQL, SUPPLIES_TAGS)

    assert raised.value.__cause__ is insert_error


def test_a_failed_insert_supplying_nothing_constructed_propagates_its_own_error(
    adapter: ConfluentAdapter,
) -> None:
    insert_error = DbtDatabaseError("some other failure")
    with patch.object(ConfluentAdapter, "execute", side_effect=insert_error):
        with pytest.raises(DbtDatabaseError) as raised:
            adapter.insert_fixture(FIXTURE, INSERT_SQL, SUPPLIES_ONLY_ID)

    assert raised.value is insert_error


def test_a_failing_diagnosis_leaves_the_inserts_own_error(adapter: ConfluentAdapter) -> None:
    insert_error = DbtDatabaseError("the insert failed")
    adapter.connections.dry_run_schema.side_effect = DbtDatabaseError("the dry run failed")
    with patch.object(ConfluentAdapter, "execute", side_effect=insert_error):
        with pytest.raises(DbtDatabaseError) as raised:
            adapter.insert_fixture(FIXTURE, INSERT_SQL, SUPPLIES_TAGS)

    assert raised.value is insert_error
