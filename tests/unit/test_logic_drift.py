"""Unit tests for the SQL logic check: `check_logic_drift`'s error, and its `decide_action` wiring.

The wiring tests render the real helpers.sql with plain jinja2 and stand-ins for the dbt context
the macros touch (as test_schema_drift_macros.py does), then check which adapter methods
`decide_action` calls. Driven through the public `decide_action`, since `make_module` doesn't
export the underscore macros.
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
# The INSERT the streaming_table materialization renders on this run (decide_action's current_sql).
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


class _Config:
    """Stand-in for dbt's `config`, backed by a dict of model config."""

    def __init__(self, values):
        self._values = values

    def get(self, key, default=None):
        return self._values.get(key, default)


def _render_decide_action(
    *,
    config,
    existing,
    inspected,
    current_sql=CURRENT_SQL,
    recoverable=True,
    full_refresh=False,
    empty=False,
    invocation_args=None,
    contract_checks=None,
):
    """Render helpers.sql and run decide_action. Returns (action, adapter mock).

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
        exceptions=SimpleNamespace(raise_compiler_error=CompilationError),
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
    # Macros from other files that the _prepare_create path calls.
    stubs = (
        "{% macro disable_old_enablements_before_drop(relation) %}{% endmacro %}\n"
        "{% macro drop_relation_if_exists(relation) %}{% endmacro %}\n"
    )
    module = env.from_string(stubs + MACRO_FILE.read_text()).make_module(vars=env.globals)
    action = module.decide_action(
        existing, has_select_query=True, recoverable=recoverable, current_sql=current_sql
    )
    return action, adapter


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
def test_decide_action_wiring(kwargs, expected_action, looked_up, logic_checked):
    arguments = {
        "config": {"on_schema_drift": "fail"},
        "existing": relation("my_model"),
        "inspected": HEALTHY,
        **kwargs,
    }

    action, adapter = _render_decide_action(**arguments)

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


@dataclass(frozen=True)
class CheckCase:
    """A model's setup, and which checks `decide_action` should run for it."""

    materialized: str
    on_schema_drift: str
    contract_enforced: bool
    # What inspect_statement finds; None for a materialization with no statement to inspect.
    inspected: StatementInspection | None
    expect_drift_check: bool
    expect_contract_check: bool


CHECK_CASES = {
    # Skip under 'fail': both checks run, for a model built from yml columns.
    "st-skip-fail": CheckCase(
        materialized="streaming_table",
        on_schema_drift=FAIL,
        contract_enforced=False,
        inspected=HEALTHY,
        expect_drift_check=True,
        expect_contract_check=True,
    ),
    "table-skip-fail": CheckCase(
        materialized="table",
        on_schema_drift=FAIL,
        contract_enforced=True,
        inspected=None,
        expect_drift_check=True,
        expect_contract_check=True,
    ),
    # A table without a contract has none to check.
    "table-no-contract": CheckCase(
        materialized="table",
        on_schema_drift=FAIL,
        contract_enforced=False,
        inspected=None,
        expect_drift_check=True,
        expect_contract_check=False,
    ),
    # The one intentional gap: a skip under 'ignore' enforces nothing.
    "st-skip-ignore": CheckCase(
        materialized="streaming_table",
        on_schema_drift=IGNORE,
        contract_enforced=False,
        inspected=HEALTHY,
        expect_drift_check=False,
        expect_contract_check=False,
    ),
    "table-skip-ignore": CheckCase(
        materialized="table",
        on_schema_drift=IGNORE,
        contract_enforced=True,
        inspected=None,
        expect_drift_check=False,
        expect_contract_check=False,
    ),
    # A restart runs the drift check under both settings. It doesn't run the contract check here:
    # streaming_table.sql runs it on every action, restart included, so a restart is still checked.
    # If this starts failing, a contract check was added to decide_action's restart path. Confirm
    # it isn't a duplicate of the one in streaming_table.sql before updating the expectation.
    "st-restart-fail": CheckCase(
        materialized="streaming_table",
        on_schema_drift=FAIL,
        contract_enforced=False,
        inspected=TERMINAL,
        expect_drift_check=True,
        expect_contract_check=False,
    ),
    "st-restart-ignore": CheckCase(
        materialized="streaming_table",
        on_schema_drift=IGNORE,
        contract_enforced=False,
        inspected=TERMINAL,
        expect_drift_check=True,
        expect_contract_check=False,
    ),
}


@pytest.mark.parametrize("case", CHECK_CASES.values(), ids=CHECK_CASES.keys())
def test_contract_check_accompanies_drift_check(case: CheckCase):
    # A model built from yml columns is checked against its contract whenever it is checked for
    # drift. The exception is a skip under 'ignore', which enforces nothing.
    checks = []

    _, adapter = _render_decide_action(
        config={
            "materialized": case.materialized,
            "on_schema_drift": case.on_schema_drift,
            "contract": SimpleNamespace(enforced=case.contract_enforced),
        },
        existing=relation("my_model"),
        inspected=case.inspected,
        recoverable=case.materialized == "streaming_table",
        contract_checks=checks,
    )

    calls = [name for name, _, _ in adapter.method_calls]
    assert ("check_schema_drift" in calls) is case.expect_drift_check
    assert bool(checks) is case.expect_contract_check
