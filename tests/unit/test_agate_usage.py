"""Unit tests for the places the adapter hands data to agate, with real agate tables rather than
mocks, so a change in agate's behavior (or dbt-common's agate helpers) fails here."""

from unittest.mock import MagicMock

import agate
import pytest

from dbt.adapters.confluent.connections import ConfluentConnectionManager
from dbt.adapters.confluent.impl import ConfluentAdapter

DATABASE = "env-1"
SCHEMA = "cluster-a"
TABLE_NAME = "orders"


class TestConvertNumberType:
    """convert_number_type asks a real agate table for the column's decimal precision."""

    def test_whole_numbers_are_int(self):
        table = agate.Table([[1], [2]], column_names=["n"], column_types=[agate.Number()])
        assert ConfluentAdapter.convert_number_type(table, 0) == "INT"

    def test_decimals_are_float(self):
        table = agate.Table([[1.5], [2]], column_names=["n"], column_types=[agate.Number()])
        assert ConfluentAdapter.convert_number_type(table, 0) == "FLOAT"


class TestGetResultFromCursor:
    """The cursor's rows come back as a real agate table, typed by dbt-common's helper."""

    COLUMNS = ["id", "name"]
    ROWS = [(1, "a"), (2, "b")]

    @pytest.fixture
    def cursor(self):
        cursor = MagicMock()
        cursor.description = [(name,) for name in self.COLUMNS]
        return cursor

    def test_builds_a_table_from_the_fetched_rows(self, mocker, cursor):
        mocker.patch(
            "dbt.adapters.confluent.connections.fetch_from_cursor", return_value=self.ROWS
        )

        table = ConfluentConnectionManager.get_result_from_cursor(cursor, limit=None)

        assert list(table.column_names) == self.COLUMNS
        assert [tuple(row.values()) for row in table.rows] == self.ROWS

    def test_no_description_gives_an_empty_table(self):
        cursor = MagicMock()
        cursor.description = None

        table = ConfluentConnectionManager.get_result_from_cursor(cursor, limit=None)

        assert len(table.rows) == 0


class TestAssembleCatalog:
    """_assemble_catalog folds table rows and column rows into an agate catalog table."""

    @staticmethod
    def _row(*, table_type, column_index, column_name=None, table_name=TABLE_NAME, schema=SCHEMA):
        return {
            "table_database": DATABASE,
            "table_schema": schema,
            "table_name": table_name,
            "table_type": table_type,
            "column_index": column_index,
            "column_name": column_name,
            "column_type": None if column_name is None else "STRING",
            "table_comment": None,
            "table_owner": None,
            "column_comment": None,
        }

    def _assemble(self, rows, used_schemas):
        adapter = ConfluentAdapter.__new__(ConfluentAdapter)
        return adapter._assemble_catalog(rows, frozenset(used_schemas))

    def test_columns_take_their_tables_type_and_stay_in_order(self):
        rows = [
            self._row(table_type=None, column_index=2, column_name="b"),
            self._row(table_type=None, column_index=1, column_name="a"),
            self._row(table_type="BASE TABLE", column_index=0),
        ]

        table = self._assemble(rows, {(DATABASE, SCHEMA)})

        assert [r["column_name"] for r in table.rows] == ["a", "b"]
        assert {r["table_type"] for r in table.rows} == {"BASE TABLE"}

    def test_schemas_outside_the_used_schemas_are_filtered_out(self):
        rows = [
            self._row(table_type="BASE TABLE", column_index=0),
            self._row(table_type=None, column_index=1, column_name="a"),
            self._row(table_type="BASE TABLE", column_index=0, schema="other"),
            self._row(table_type=None, column_index=1, column_name="x", schema="other"),
        ]

        table = self._assemble(rows, {(DATABASE, SCHEMA)})

        assert {r["table_schema"] for r in table.rows} == {SCHEMA}
