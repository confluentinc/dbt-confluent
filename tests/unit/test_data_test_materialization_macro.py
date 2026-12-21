"""Unit tests for the SQL `confluent__get_test_sql` renders and the statements `test.sql` (the
`test` materialization) submits.

The materialization is rendered as a plain macro, with the real `statement` macro and a mocked
adapter, and the calls to `adapter.execute` are inspected.
"""

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import jinja2
import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.confluent.impl import ConfluentAdapter

MACROS = Path(__file__).parents[2] / "dbt/include/confluent/macros"
TEST_SQL = MACROS / "materializations/tests/test.sql"
HELPERS_SQL = MACROS / "materializations/tests/helpers.sql"
STATEMENT_SQL = MACROS / "etc/statement.sql"

TEST_TIME_LIMIT_SECS = 90


def environment() -> jinja2.Environment:
    return jinja2.Environment(extensions=["jinja2.ext.do"])


def render_test_sql(**overrides: Any) -> str:
    args: dict[str, Any] = {
        "main_sql": "select id from t where id is null",
        "fail_calc": "count(*)",
        "warn_if": "!=0",
        "error_if": "!=0",
        "limit": None,
    }
    args.update(overrides)
    source = HELPERS_SQL.read_text() + "{{ confluent__get_test_sql(main_sql, fail_calc, "
    source += "warn_if, error_if, limit) }}"
    return " ".join(environment().from_string(source).render(**args).split())


class TestGetTestSql:
    def test_has_no_zero_fallback_row_and_no_outer_reaggregation(self) -> None:
        sql = render_test_sql().lower()

        assert "union all" not in sql
        assert "sum(" not in sql
        assert "from ( select id from t where id is null ) dbt_internal_test" in sql

    def test_computes_all_three_columns_from_the_fail_calc(self) -> None:
        sql = render_test_sql(fail_calc="sum(x)", warn_if=">5", error_if=">10")

        assert "coalesce(sum(x), 0) as failures" in sql
        assert "coalesce(sum(x), 0) >5 as should_warn" in sql
        assert "coalesce(sum(x), 0) >10 as should_error" in sql

    def test_not_equals_becomes_the_flink_operator(self) -> None:
        sql = render_test_sql(warn_if="!=0", error_if="!= 3")

        assert "<>0 as should_warn" in sql
        assert "<> 3 as should_error" in sql
        assert "!=" not in sql

    def test_a_limit_is_applied_inside(self) -> None:
        assert "limit 7 ) dbt_internal_test" in render_test_sql(limit=7)


def mock_adapter() -> MagicMock:
    """An adapter whose statements and catalog are mocked, but whose time-limit check is real."""
    adapter = MagicMock()
    adapter.get_data_test_execution_mode.return_value = "snapshot"
    adapter.get_data_test_time_limit_secs.side_effect = lambda value: (
        ConfluentAdapter.get_data_test_time_limit_secs(adapter, value)
    )
    adapter.get_relation.return_value = None
    adapter.execute.return_value = (MagicMock(), MagicMock())
    return adapter


def render_test_materialization(
    configs: dict[str, Any] | None = None,
    store_failures: bool = False,
    adapter: MagicMock | None = None,
) -> MagicMock:
    """Render the `test` materialization and return the mocked adapter."""
    adapter = adapter or mock_adapter()
    all_configs = {"fail_calc": "count(*)", "warn_if": "!=0", "error_if": "!=0"}
    all_configs.update(configs or {})

    env = environment()
    env.globals.update(
        adapter=adapter,
        model={"alias": "my_test", "unique_id": "test.proj.my_test"},
        config=SimpleNamespace(get=lambda key, default=None: all_configs.get(key, default)),
        api=SimpleNamespace(Relation=SimpleNamespace(create=lambda **kw: kw["identifier"])),
        execute=True,
        database="env-1",
        schema="cluster-a",
        sql="select * from bad",
        should_store_failures=lambda: store_failures,
        get_limit_subquery_sql=lambda sql, limit: sql,
        get_create_sql=lambda relation, sql: f"CREATE TABLE {relation} AS {sql}",
        get_test_sql=lambda *args, **kwargs: "select failures",
        exceptions=SimpleNamespace(raise_compiler_error=MagicMock()),
        log=lambda message: "",
        write=lambda code: "",
        store_result=lambda *args, **kwargs: "",
        **{"return": lambda value: ""},
    )
    source = (
        STATEMENT_SQL.read_text()
        + TEST_SQL.read_text()
        .replace("{%- materialization test, adapter='confluent' -%}", "{% macro data_test() %}")
        .replace("{%- endmaterialization -%}", "{% endmacro %}")
        + "{{ data_test() }}"
    )
    env.from_string(source).render()
    return adapter


class TestTestMaterialization:
    def test_the_main_statement_runs_in_snapshot_and_is_read_to_completion(self) -> None:
        adapter = render_test_materialization()

        [main] = adapter.execute.call_args_list
        assert main.kwargs["execution_mode"] == "snapshot"
        assert main.kwargs["read_to_completion"] is True
        assert main.kwargs["fetch"] is True
        assert main.kwargs["limit"] is None

    def test_the_mode_comes_from_the_tests_own_config_not_the_profile(self) -> None:
        adapter = render_test_materialization({"execution_mode": "streaming_query"})

        adapter.get_data_test_execution_mode.assert_called_once_with("streaming_query")

    def test_storing_failures_builds_the_table_in_snapshot_under_the_time_limit(self) -> None:
        adapter = render_test_materialization(
            {"test_statement_timeout_secs": TEST_TIME_LIMIT_SECS}, store_failures=True
        )

        ctas, main = adapter.execute.call_args_list
        assert ctas.args[0].strip().startswith("CREATE TABLE")
        assert ctas.kwargs["execution_mode"] == "snapshot_ddl"
        assert ctas.kwargs["time_limited"] is True
        assert ctas.kwargs["time_limit_secs"] == TEST_TIME_LIMIT_SECS
        assert main.kwargs["execution_mode"] == "snapshot"

    def test_a_stored_failures_view_is_left_as_it_was(self) -> None:
        adapter = render_test_materialization({"store_failures_as": "view"}, store_failures=True)

        view = adapter.execute.call_args_list[0]
        assert view.kwargs["execution_mode"] is None
        assert view.kwargs["time_limited"] is False

    @pytest.mark.parametrize("store_failures", [False, True])
    def test_the_tests_time_limit_reaches_every_time_limited_statement(
        self, store_failures: bool
    ) -> None:
        adapter = render_test_materialization(
            {"test_statement_timeout_secs": TEST_TIME_LIMIT_SECS}, store_failures=store_failures
        )

        limits = [c.kwargs["time_limit_secs"] for c in adapter.execute.call_args_list]
        assert limits == [TEST_TIME_LIMIT_SECS] * (2 if store_failures else 1)

    @pytest.mark.parametrize("store_failures", [False, True])
    def test_without_a_test_limit_none_is_passed_so_the_profiles_applies(
        self, store_failures: bool
    ) -> None:
        adapter = render_test_materialization(store_failures=store_failures)

        assert all(c.kwargs["time_limit_secs"] is None for c in adapter.execute.call_args_list)

    @pytest.mark.parametrize("invalid_limit", [0, -5, float("inf"), "90", True])
    def test_an_invalid_test_limit_is_refused_before_stored_failures_are_dropped(
        self, invalid_limit: object
    ) -> None:
        adapter = mock_adapter()
        adapter.get_relation.return_value = "my_test"  # failures stored by an earlier run

        with pytest.raises(DbtRuntimeError, match="test_statement_timeout_secs"):
            render_test_materialization(
                {"test_statement_timeout_secs": invalid_limit},
                store_failures=True,
                adapter=adapter,
            )

        adapter.drop_relation.assert_not_called()
        adapter.execute.assert_not_called()
