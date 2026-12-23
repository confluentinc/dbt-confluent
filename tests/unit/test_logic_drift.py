"""Unit tests for the SQL logic check, and for which checks a materialization runs.

`check_logic_drift`'s error is tested directly. The rest render the real helpers.sql with plain
jinja2 and stand-ins for the dbt context the macros touch (as test_schema_drift_macros.py does),
and run `plan_action`, `enforce_checks` and `prepare_action` in the order a materialization does.
Driven through those public macros, since `make_module` doesn't export the underscore macros.
"""

from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import jinja2
import pytest

from dbt.adapters.confluent.impl import ConfluentAdapter, ConfluentRelation, StatementInspection
from dbt.exceptions import CompilationError
from tests.unit._helpers import relation

MACRO_FILE = (
    Path(__file__).resolve().parents[2]
    / "dbt/include/confluent/macros/materializations/models/helpers.sql"
)
MODEL_SQL = "select id, price from orders where region = 'US'"
# The INSERT the streaming_table materialization renders on this run (enforce_checks' current_sql).
CURRENT_SQL = (
    "INSERT INTO `env-1`.`cluster-a`.`my_model` (id, price)\n    select id, price\n    from (\n"
    f"        {MODEL_SQL}\n    ) as model_subq"
)
# What Confluent stores for the running statement: dbt's query comment, then the INSERT.
STORED_SQL = '/* {"app": "dbt", "node_id": "model.p.my_model"} */\n' + CURRENT_SQL
STATEMENT_NAME = "dbt-p-my_model"


class TestCheckLogicDrift:
    def _check(self, statement_sql, current_sql=CURRENT_SQL):
        adapter = ConfluentAdapter.__new__(ConfluentAdapter)
        adapter.check_logic_drift(relation("my_model"), STATEMENT_NAME, statement_sql, current_sql)

    def test_comments_and_whitespace_do_not_raise(self):
        self._check(STORED_SQL, " ".join(CURRENT_SQL.split()).replace("where", "-- note\nwhere"))

    def test_no_stored_sql_does_not_raise(self):
        self._check(None)

    @pytest.mark.parametrize(
        "change",
        [
            pytest.param(("'US'", "'EU'"), id="changed-literal"),
            pytest.param(("where", "WHERE"), id="keyword-case"),
        ],
    )
    def test_mismatch_raises_with_both_sql_texts_and_full_refresh(self, change):
        current = CURRENT_SQL.replace(*change)
        with pytest.raises(CompilationError) as error:
            self._check(STORED_SQL, current)
        message = str(error.value)
        assert "SQL logic drift detected for `env-1`.`cluster-a`.`my_model`" in message
        assert f"statement '{STATEMENT_NAME}'" in message
        assert "Only comments and whitespace are ignored" in message
        # Both full INSERTs, the running one and the one dbt would submit.
        assert message.count("model_subq") == 2
        assert STORED_SQL.strip().splitlines()[-1].strip() in message
        assert current.splitlines()[-2].strip() in message
        assert "--full-refresh" in message
        # Deliberately not offered: stopping and re-running (not supported as a way out), and
        # on_schema_drift='ignore' (it would switch off every drift check).
        assert "stop or delete" not in message
        assert "on_schema_drift" not in message

    def test_long_sql_is_cut(self):
        long_sql = "select " + ", ".join(f"c{i}" for i in range(5_000)) + " from t"
        with pytest.raises(CompilationError) as error:
            self._check(STORED_SQL, long_sql)
        message = str(error.value)
        assert f"... ({len(long_sql) - 10_000} more characters)" in message
        assert long_sql not in message


class _MacroReturn(Exception):
    """dbt's return(): raised by the `return` stand-in, caught at the macro-call boundary."""

    def __init__(self, value):
        super().__init__()
        self.value = value


def _raise_return(value):
    raise _MacroReturn(value)


@pytest.fixture(autouse=True)
def dbt_return(monkeypatch):
    """Make every jinja2 macro call catch _MacroReturn and return its value, as dbt's macro
    wrapper does, so `{{ return(x) }}` exits only the current macro."""
    invoke = jinja2.runtime.Macro._invoke

    def _invoke(self, arguments, autoescape):
        try:
            return invoke(self, arguments, autoescape)
        except _MacroReturn as returned:
            return returned.value

    monkeypatch.setattr(jinja2.runtime.Macro, "_invoke", _invoke)


def _raise_compiler_error(message):
    raise CompilationError(message)


class _Config:
    """Stand-in for dbt's `config`, backed by a dict of model config."""

    def __init__(self, values):
        self._values = values

    def get(self, key, default=None):
        return self._values.get(key, default)


def _run_checks(
    *,
    config,
    existing,
    inspected,
    current_sql=CURRENT_SQL,
    recoverable=True,
    has_select_query=True,
    full_refresh=False,
    empty=False,
    invocation_args=None,
    contract_checks=None,
):
    """Render helpers.sql and run plan_action, enforce_checks and prepare_action, as a
    materialization does. Returns (action, adapter mock).

    contract_checks, if given, collects a call per run of dbt's contract check.
    """
    adapter = MagicMock()
    adapter.Relation = ConfluentRelation
    adapter.inspect_statement.return_value = inspected
    adapter.generate_schema_check_temp_name.return_value = "__dbt_tmp_schema_check_my_model"
    # Opaque stand-in: the dry-run path, so check_for_schema_drift creates no temp table.
    adapter.get_columns_from_dry_run.return_value = object()
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    env.globals.update(
        adapter=adapter,
        config=_Config(config),
        this=relation("my_model"),
        sql=MODEL_SQL,
        should_full_refresh=lambda: full_refresh,
        get_statement_name=lambda suffix="": STATEMENT_NAME + suffix,
        log=lambda message, info=False: "",
        statement=lambda name, fetch_result=False, hidden=False, caller=None: "",
        load_result=lambda name: SimpleNamespace(table=object()),
        exceptions=SimpleNamespace(raise_compiler_error=_raise_compiler_error),
        flags=SimpleNamespace(EMPTY=empty),
        invocation_args_dict=invocation_args or {},
        execute=True,
        # The yml-built path's drift check dry-runs the yml's columns.
        model={"columns": {}},
        get_empty_schema_sql=lambda columns: "select cast(null as bigint) as id",
        get_assert_columns_equivalent=lambda sql: (
            (contract_checks.append(sql) if contract_checks is not None else None) or ""
        ),
    )
    env.globals["return"] = _raise_return
    # Macros from other files that the 'create' action calls.
    stubs = (
        "{% macro disable_old_enablements_before_drop(relation) %}{% endmacro %}\n"
        "{% macro drop_relation_if_exists(relation) %}{% endmacro %}\n"
    )
    module = env.from_string(stubs + MACRO_FILE.read_text()).make_module(vars=env.globals)
    plan = module.plan_action(existing, recoverable=recoverable)
    module.enforce_checks(
        plan, existing, has_select_query=has_select_query, current_sql=current_sql
    )
    module.prepare_action(plan["action"], existing)
    return plan["action"], adapter


HEALTHY = StatementInspection(needs_restart=False, sql=STORED_SQL)
TERMINAL = StatementInspection(needs_restart=True, sql=STORED_SQL)
MISSING = StatementInspection(needs_restart=True, sql=None)


@pytest.mark.parametrize(
    "kwargs,expected_action,looked_up,logic_checked",
    [
        pytest.param({}, "skip", True, True, id="healthy-fail-checks"),
        pytest.param(
            {"config": {"on_schema_drift": "ignore"}}, "skip", True, False, id="healthy-ignore"
        ),
        pytest.param({"empty": True}, "skip", True, False, id="healthy-empty-run"),
        pytest.param(
            {"invocation_args": {"sample": "3 days"}}, "skip", True, False, id="healthy-sample-run"
        ),
        pytest.param({"inspected": TERMINAL}, "restart", True, False, id="terminal-restarts"),
        pytest.param({"inspected": MISSING}, "restart", True, False, id="missing-restarts"),
        pytest.param({"existing": None}, "create", False, False, id="no-relation"),
        pytest.param({"full_refresh": True}, "create", False, False, id="full-refresh"),
        pytest.param({"recoverable": False}, "skip", False, False, id="not-recoverable"),
        pytest.param({"current_sql": None}, "skip", True, False, id="no-current-sql"),
    ],
)
def test_plan_and_logic_check_wiring(kwargs, expected_action, looked_up, logic_checked):
    arguments = {
        "config": {"on_schema_drift": "fail"},
        "existing": relation("my_model"),
        "inspected": HEALTHY,
        **kwargs,
    }

    action, adapter = _run_checks(**arguments)

    assert action == expected_action
    calls = [name for name, _, _ in adapter.method_calls]
    # One lookup at most: the logic check reuses the restart check's get_statement.
    assert calls.count("inspect_statement") == (1 if looked_up else 0)
    if looked_up:
        adapter.inspect_statement.assert_called_once_with(STATEMENT_NAME)
    if logic_checked:
        adapter.check_logic_drift.assert_called_once_with(
            arguments["existing"], STATEMENT_NAME, STORED_SQL, CURRENT_SQL
        )
        # Schema first, so a column change keeps its more specific error.
        assert calls.index("check_schema_drift") < calls.index("check_logic_drift")
    else:
        adapter.check_logic_drift.assert_not_called()
    assert "statement_needs_restart" not in calls


FAIL = "fail"
IGNORE = "ignore"
ALL = "all"
COLUMNS = "columns"

# The three situations an existing-relation model can be in, as the arguments that produce them.
CREATE = {"existing": None, "inspected": None}
SKIP = {"inspected": HEALTHY}
RESTART = {"inspected": TERMINAL}


@dataclass(frozen=True)
class CheckCase:
    """A model's setup, and which checks enforce_checks should run for it."""

    config: dict
    situation: dict
    has_select_query: bool
    recoverable: bool
    # The `enforce` of the schema drift check, or None for no check.
    expect_drift: str | None
    expect_contract: bool
    expect_logic: bool


def _streaming_table(situation, on_schema_drift, **expected):
    # A streaming_table is built from its yml columns whether or not a contract is enforced.
    return CheckCase(
        config={
            "materialized": "streaming_table",
            "on_schema_drift": on_schema_drift,
            "contract": SimpleNamespace(enforced=False),
        },
        situation=situation,
        has_select_query=True,
        recoverable=True,
        **expected,
    )


def _table(situation, on_schema_drift, contract_enforced, **expected):
    return CheckCase(
        config={
            "materialized": "table",
            "on_schema_drift": on_schema_drift,
            "contract": SimpleNamespace(enforced=contract_enforced),
        },
        situation=situation,
        has_select_query=True,
        recoverable=False,
        **expected,
    )


def _streaming_source(situation, on_schema_drift, **expected):
    # Column definitions, not a SELECT, so there is nothing for a contract to check, even if one
    # is enforced.
    return CheckCase(
        config={
            "materialized": "streaming_source",
            "on_schema_drift": on_schema_drift,
            "contract": SimpleNamespace(enforced=True),
        },
        situation=situation,
        has_select_query=False,
        recoverable=False,
        **expected,
    )


# Every row of enforce_checks' table, for each materialization that uses it.
CHECK_CASES = {
    # A streaming_table: every check, and the contract check on every action but a skip under
    # 'ignore'. A restart is checked under both settings.
    "st-create-fail": _streaming_table(
        CREATE, FAIL, expect_drift=None, expect_contract=True, expect_logic=False
    ),
    "st-create-ignore": _streaming_table(
        CREATE, IGNORE, expect_drift=None, expect_contract=True, expect_logic=False
    ),
    "st-restart-fail": _streaming_table(
        RESTART, FAIL, expect_drift=ALL, expect_contract=True, expect_logic=False
    ),
    "st-restart-ignore": _streaming_table(
        RESTART, IGNORE, expect_drift=COLUMNS, expect_contract=True, expect_logic=False
    ),
    "st-skip-fail": _streaming_table(
        SKIP, FAIL, expect_drift=ALL, expect_contract=True, expect_logic=True
    ),
    # The one intentional gap: a skip under 'ignore' enforces nothing.
    "st-skip-ignore": _streaming_table(
        SKIP, IGNORE, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    # A table with an enforced contract. Its CTAS runs the contract check when it builds, so
    # enforce_checks runs it only for a skip.
    "table-contract-create-fail": _table(
        CREATE, FAIL, True, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    "table-contract-create-ignore": _table(
        CREATE, IGNORE, True, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    "table-contract-skip-fail": _table(
        SKIP, FAIL, True, expect_drift=ALL, expect_contract=True, expect_logic=False
    ),
    "table-contract-skip-ignore": _table(
        SKIP, IGNORE, True, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    # A table without a contract has none to check.
    "table-no-contract-create": _table(
        CREATE, FAIL, False, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    "table-no-contract-skip-fail": _table(
        SKIP, FAIL, False, expect_drift=ALL, expect_contract=False, expect_logic=False
    ),
    "table-no-contract-skip-ignore": _table(
        SKIP, IGNORE, False, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    # A streaming_source has a drift check and no contract check.
    "source-create": _streaming_source(
        CREATE, FAIL, expect_drift=None, expect_contract=False, expect_logic=False
    ),
    "source-skip-fail": _streaming_source(
        SKIP, FAIL, expect_drift=ALL, expect_contract=False, expect_logic=False
    ),
    "source-skip-ignore": _streaming_source(
        SKIP, IGNORE, expect_drift=None, expect_contract=False, expect_logic=False
    ),
}


@pytest.mark.parametrize("case", CHECK_CASES.values(), ids=CHECK_CASES.keys())
def test_enforce_checks_runs_the_checks_in_its_table(case: CheckCase):
    contract_checks = []

    _, adapter = _run_checks(
        config=case.config,
        recoverable=case.recoverable,
        has_select_query=case.has_select_query,
        contract_checks=contract_checks,
        **{"existing": relation("my_model"), **case.situation},
    )

    drift_check = adapter.check_schema_drift.call_args
    # check_schema_drift(existing, temp, metadata, with, distributed_by, enforce, connector, ...)
    assert (drift_check.args[5] if drift_check else None) == case.expect_drift
    assert bool(contract_checks) is case.expect_contract
    assert adapter.check_logic_drift.called is case.expect_logic


def test_invalid_on_schema_drift_raises_only_when_an_existing_table_is_checked():
    config = {"materialized": "streaming_table", "on_schema_drift": "warn"}
    with pytest.raises(CompilationError, match="Invalid value for on_schema_drift"):
        _run_checks(config=config, existing=relation("my_model"), **SKIP)
    # A create checks nothing against an existing table, so the setting isn't consulted.
    _run_checks(config=config, existing=None, inspected=None)
