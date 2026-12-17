"""Unit tests for the statements `unit.sql` (the `unit` materialization) submits, and for the
`statement` macro's pass-through of the time limit and read-to-completion kwargs.

The materialization is rendered as a plain macro, with the real `statement` macro and a mocked
adapter, and the calls to `adapter.execute` and the dry run are inspected.
"""

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import jinja2

MACROS = Path(__file__).parents[2] / "dbt/include/confluent/macros"
UNIT_SQL = MACROS / "materializations/tests/unit.sql"
STATEMENT_SQL = MACROS / "etc/statement.sql"

TESTED_NODE_ID = "model.proj.my_model"
UNIT_TEST_MODE = "streaming_query"
BOUND_PROPERTY = {"sql.tables.scan.bounded.mode": "latest-offset"}


def render_unit_materialization(profile_mode: str = "snapshot") -> MagicMock:
    """Render the `unit` materialization with one fixture and return the mocked adapter."""
    adapter = MagicMock()
    adapter.parse_unit_test_ctes.return_value = SimpleNamespace(
        main_sql="select * from fixture",
        ctes=[SimpleNamespace(original_identifier="src", cte_name="fixture", body="select 1")],
    )
    adapter.get_unit_test_execution_mode.return_value = UNIT_TEST_MODE
    adapter.get_tested_model_columns.return_value = [
        SimpleNamespace(name="n", data_type="BIGINT", quoted="`n`")
    ]
    adapter.execute.return_value = (MagicMock(), MagicMock())
    this = SimpleNamespace(database="env-1", schema="cluster-a")
    configs = {"expected_rows": [{"n": 1}], "expected_sql": None, "execution_mode": profile_mode}

    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    environment.globals.update(
        adapter=adapter,
        model={"extra_ctes": [], "tested_node_unique_id": TESTED_NODE_ID, "unique_id": "unit.x"},
        this=this,
        config=SimpleNamespace(get=lambda key, default=None: configs.get(key, default)),
        api=SimpleNamespace(Relation=SimpleNamespace(create=lambda **kw: kw["identifier"])),
        execute=True,
        drop_relation_if_exists=lambda relation: "",
        get_expected_sql=lambda *args: "select 1",
        get_unit_test_sql=lambda *args: "select actual union all select expected",
        insert_unit_test_fixture=lambda relation, body: f"INSERT INTO {relation} {body}",
        exceptions=SimpleNamespace(raise_compiler_error=MagicMock()),
        log=lambda message: "",
        write=lambda code: "",
        store_result=lambda *args, **kwargs: "",
        **{"return": lambda value: ""},
    )
    adapter.get_relation.return_value = "original"
    source = (
        STATEMENT_SQL.read_text()
        + UNIT_SQL.read_text()
        .replace("{%- materialization unit, adapter='confluent' -%}", "{% macro unit() %}")
        .replace("{%- endmaterialization -%}", "{% endmacro %}")
        + "{{ unit() }}"
    )
    environment.from_string(source).render()
    return adapter


def execute_calls(adapter: MagicMock) -> list[Any]:
    return adapter.execute.call_args_list


class TestUnitMaterialization:
    def test_fixture_insert_runs_in_snapshot_under_the_time_limit(self) -> None:
        insert = execute_calls(render_unit_materialization(profile_mode="streaming_query"))[1]

        assert insert.args[0].strip().startswith("INSERT INTO fixture")
        assert insert.kwargs["execution_mode"] == "snapshot"
        assert insert.kwargs["time_limited"] is True

    def test_fixture_table_is_bounded_and_keeps_the_exclude_options(self) -> None:
        create = execute_calls(render_unit_materialization())[0]

        sql = " ".join(create.args[0].split())
        assert "WITH ('scan.bounded.mode' = 'latest-offset') LIKE original" in sql
        assert "( EXCLUDING OPTIONS )" in sql
        assert create.kwargs["execution_mode"] == "streaming_ddl"

    def test_main_statement_runs_bounded_in_the_tested_models_mode_and_is_read_to_completion(
        self,
    ) -> None:
        main = execute_calls(render_unit_materialization(profile_mode="snapshot"))[-1]

        assert main.kwargs["execution_mode"] == UNIT_TEST_MODE
        assert main.kwargs["statement_properties"] == BOUND_PROPERTY
        assert main.kwargs["read_to_completion"] is True
        assert main.kwargs["fetch"] is True
        assert main.kwargs["limit"] is None

    def test_the_mode_comes_from_the_tested_node_and_goes_to_the_columns_dry_run(self) -> None:
        adapter = render_unit_materialization()

        adapter.get_unit_test_execution_mode.assert_called_once_with(TESTED_NODE_ID)
        adapter.get_tested_model_columns.assert_called_once_with(
            "select * from fixture", ["n"], UNIT_TEST_MODE
        )


class TestStatementMacroPassThrough:
    def render(self, call_args: str) -> MagicMock:
        adapter = MagicMock()
        adapter.execute.return_value = (MagicMock(), MagicMock())
        environment = jinja2.Environment(extensions=["jinja2.ext.do"])
        environment.globals.update(
            adapter=adapter,
            execute=True,
            model={"unique_id": "model.x"},
            config=SimpleNamespace(get=lambda key, default=None: default),
            log=lambda message: "",
            write=lambda code: "",
            store_result=lambda *args, **kwargs: "",
        )
        source = (
            STATEMENT_SQL.read_text()
            + f"{{% call statement({call_args}) %}}select 1{{% endcall %}}"
        )
        environment.from_string(source).render()
        return adapter

    def test_defaults_to_no_limit_and_no_read_to_completion(self) -> None:
        kwargs = self.render("'main'").execute.call_args.kwargs

        assert kwargs["time_limited"] is False
        assert kwargs["read_to_completion"] is False

    def test_passes_both_through(self) -> None:
        kwargs = self.render(
            "'main', fetch_result=True, read_to_completion=True, time_limited=True"
        ).execute.call_args.kwargs

        assert kwargs["time_limited"] is True
        assert kwargs["read_to_completion"] is True
