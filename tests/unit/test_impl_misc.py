"""Unit tests for miscellaneous impl.py code paths that don't need a live
connection — helper functions, class methods, and pure logic.
"""

from unittest.mock import MagicMock

import agate
import pytest
from dbt_common.contracts.constraints import ConstraintType, ModelLevelConstraint
from dbt_common.exceptions import CompilationError, DbtDatabaseError

from dbt.adapters.confluent.impl import (
    ConfluentAdapter,
    ConfluentRelation,
    _CleanupRegistry,
)
from tests.unit._helpers import relation

# ---------------------------------------------------------------------------
# ConfluentRelation
# ---------------------------------------------------------------------------


class TestConfluentRelation:
    def test_quoted_wraps_identifier_in_backticks(self):
        rel = relation("my_table")
        assert rel.quoted("my_table") == "`my_table`"

    def test_quoted_raises_on_backtick_in_identifier(self):
        rel = relation("my_table")
        with pytest.raises(CompilationError, match="can't be used in identifiers"):
            rel.quoted("bad`name")

    def test_make_confluent_fqn_all_parts(self):
        rel = ConfluentRelation.create(
            database="env-1", schema="cluster-a", identifier="my_table", type="table"
        )
        assert rel.make_confluent_fqn() == "`env-1`.`cluster-a`.`my_table`"

    def test_make_confluent_fqn_skips_none_parts(self):
        rel = ConfluentRelation.create(
            database=None, schema="cluster-a", identifier="my_table", type="table"
        )
        assert rel.make_confluent_fqn() == "`cluster-a`.`my_table`"

    def test_render_limited_zero_has_no_subquery_alias(self):
        """`--empty` limits refs to 0 rows; a trailing alias would clash with a user alias (#282)."""
        rel = ConfluentRelation.create(
            database="env-1", schema="cluster-a", identifier="my_table", type="table"
        ).incorporate(limit=0)
        assert rel.render_limited() == (
            "(select * from `env-1`.`cluster-a`.`my_table` where false limit 0)"
        )

    def test_render_limited_n_has_no_subquery_alias(self):
        rel = ConfluentRelation.create(
            database="env-1", schema="cluster-a", identifier="my_table", type="table"
        ).incorporate(limit=5)
        assert "_dbt_limit_subq" not in rel.render_limited()


# ---------------------------------------------------------------------------
# ConfluentAdapter — class-level methods (no connection needed)
# ---------------------------------------------------------------------------


def _adapter():
    """Bypass __init__ for classmethod/staticmethod tests."""
    adapter = ConfluentAdapter.__new__(ConfluentAdapter)
    adapter._deferred_cleanups = _CleanupRegistry()
    return adapter


class TestConfluentAdapterClassMethods:
    def test_quote_wraps_in_backticks(self):
        assert ConfluentAdapter.quote("my_table") == "`my_table`"

    def test_date_function(self):
        assert ConfluentAdapter.date_function() == "CURRENT_TIMESTAMP"

    def test_convert_text_type(self, mocker):
        table = mocker.MagicMock()
        assert ConfluentAdapter.convert_text_type(table, 0) == "STRING"

    def test_convert_integer_type(self, mocker):
        table = mocker.MagicMock()
        assert ConfluentAdapter.convert_integer_type(table, 0) == "INT"

    def test_convert_datetime_type(self, mocker):
        table = mocker.MagicMock()
        assert ConfluentAdapter.convert_datetime_type(table, 0) == "TIMESTAMP"

    def test_convert_number_type_with_decimals(self, mocker):
        import agate

        table = mocker.MagicMock(spec=agate.Table)
        table.aggregate.return_value = 2  # non-zero → FLOAT
        assert ConfluentAdapter.convert_number_type(table, 0) == "FLOAT"

    def test_convert_number_type_no_decimals(self, mocker):
        import agate

        table = mocker.MagicMock(spec=agate.Table)
        table.aggregate.return_value = 0  # zero → INT
        assert ConfluentAdapter.convert_number_type(table, 0) == "INT"


# ---------------------------------------------------------------------------
# drop_schema (always raises)
# ---------------------------------------------------------------------------


class TestDropSchema:
    def test_drop_schema_raises(self):
        adapter = _adapter()
        rel = relation("my_table")
        with pytest.raises(DbtDatabaseError, match="Cannot drop schema"):
            adapter.drop_schema(rel)


# ---------------------------------------------------------------------------
# render_model_constraint
# ---------------------------------------------------------------------------


class TestRenderModelConstraint:
    def test_primary_key_no_name(self):
        constraint = ModelLevelConstraint(
            type=ConstraintType.primary_key,
            name=None,
            columns=["id", "ts"],
            expression=None,
        )
        result = ConfluentAdapter.render_model_constraint(constraint)
        assert result == "primary key (id, ts)"

    def test_primary_key_with_name(self):
        constraint = ModelLevelConstraint(
            type=ConstraintType.primary_key,
            name="pk_orders",
            columns=["order_id"],
            expression=None,
        )
        result = ConfluentAdapter.render_model_constraint(constraint)
        assert result == "constraint pk_orders primary key (order_id)"

    def test_primary_key_with_expression(self):
        constraint = ModelLevelConstraint(
            type=ConstraintType.primary_key,
            name=None,
            columns=["id"],
            expression="NOT ENFORCED",
        )
        result = ConfluentAdapter.render_model_constraint(constraint)
        assert result == "primary key (id) NOT ENFORCED"

    def test_non_primary_key_delegates_to_super(self):
        # unique/check/foreign_key are handled by the base class; just check
        # that we don't crash and that we don't intercept them.
        constraint = ModelLevelConstraint(
            type=ConstraintType.unique,
            name=None,
            columns=["col"],
            expression=None,
        )
        # Base class may return None for types it doesn't recognize — we only
        # care that ConfluentAdapter did NOT apply the primary key override.
        result = ConfluentAdapter.render_model_constraint(constraint)
        # The result must not look like a primary key clause.
        assert result is None or "primary key" not in str(result)


# ---------------------------------------------------------------------------
# generate_schema_check_temp_name
# ---------------------------------------------------------------------------


class TestGenerateSchemaCheckTempName:
    def test_prefix_applied(self):
        adapter = _adapter()
        assert adapter.generate_schema_check_temp_name("orders") == (
            "__dbt_tmp_schema_check_orders"
        )

    def test_different_identifiers_give_different_names(self):
        adapter = _adapter()
        a = adapter.generate_schema_check_temp_name("orders")
        b = adapter.generate_schema_check_temp_name("users")
        assert a != b


# ---------------------------------------------------------------------------
# parse_unit_test_ctes
# ---------------------------------------------------------------------------


class TestParseUnitTestCtes:
    def _adapter(self) -> ConfluentAdapter:
        return _adapter()

    def test_single_cte_parsed(self) -> None:
        adapter = self._adapter()
        extra_ctes = [{"sql": "__dbt__cte__my_fixture as (\nSELECT 1 AS id\n)"}]
        compiled_sql = "with __dbt__cte__my_fixture as (\nSELECT 1 AS id\n) SELECT * FROM my_model"
        result = adapter.parse_unit_test_ctes(extra_ctes, compiled_sql)

        assert len(result.ctes) == 1
        cte = result.ctes[0]
        assert cte.cte_name == "__dbt__cte__my_fixture"
        assert cte.original_identifier == "my_fixture"
        assert "SELECT 1 AS id" in cte.body

    def test_no_ctes_returns_compiled_sql_unchanged(self) -> None:
        adapter = self._adapter()
        sql = "SELECT * FROM t"
        result = adapter.parse_unit_test_ctes([], sql)
        assert result.ctes == []
        assert result.main_sql == sql

    def test_malformed_cte_raises(self) -> None:
        adapter = self._adapter()
        extra_ctes = [{"sql": "no_as_keyword_here"}]
        with pytest.raises(ValueError, match="Fixture CTE has no `as \\(`"):
            adapter.parse_unit_test_ctes(extra_ctes, "SELECT 1")


# ---------------------------------------------------------------------------
# rename_relation (clones a view, since Flink can't rename one)
# ---------------------------------------------------------------------------


class TestRenameRelation:
    FROM_NAME = "old_view"
    TO_NAME = "new_view"

    def _adapter_showing(self, ddl: str):
        adapter = _adapter()
        adapter.cache_renamed = MagicMock()
        show_create = agate.Table([[ddl]], column_names=["ddl"], column_types=[agate.Text()])
        adapter.execute = MagicMock(side_effect=[(None, show_create), (None, None), (None, None)])
        return adapter

    def test_recreates_the_view_under_the_new_name_then_drops_the_old_one(self):
        from_rel = ConfluentRelation.create(
            database="env-1", schema="cluster-a", identifier=self.FROM_NAME, type="view"
        )
        to_rel = ConfluentRelation.create(
            database="env-1", schema="cluster-a", identifier=self.TO_NAME, type="view"
        )
        adapter = self._adapter_showing(f"CREATE VIEW {from_rel.make_confluent_fqn()} AS SELECT 1")

        adapter.rename_relation(from_rel, to_rel)

        sqls = [c.args[0] for c in adapter.execute.call_args_list]
        assert sqls[1] == f"CREATE VIEW {to_rel.make_confluent_fqn()} AS SELECT 1"
        assert sqls[2] == f"DROP VIEW {from_rel.make_confluent_fqn()}"
        adapter.cache_renamed.assert_called_once_with(from_rel, to_rel)

    def test_refuses_anything_but_a_view(self):
        table = relation(self.FROM_NAME)
        with pytest.raises(DbtDatabaseError, match="only supported in views"):
            _adapter().rename_relation(table, relation(self.TO_NAME))
