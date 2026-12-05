"""Unit tests for the `table` materialization's control flow.

Renders the real table.sql with plain jinja2 (the `{% materialization %}` block rewritten as a
macro) and stand-ins for the dbt context it touches, then checks the ordered calls it makes. The
adapter stand-in is strict: any method a case doesn't expect fails the test, so a drift check,
dry-run or restart probe sneaking back in is caught.
"""

from pathlib import Path

import jinja2
import pytest

from dbt.adapters.confluent.impl import ConfluentRelation

MACRO_FILE = (
    Path(__file__).resolve().parents[2]
    / "dbt/include/confluent/macros/materializations/models/table.sql"
)
MODEL_SQL = "select 1 as id"
STATEMENT_NAME = "dbt-proj-my-model"


def _relation(kind="table"):
    return ConfluentRelation.create(
        database="env-1", schema="cluster-a", identifier="my_model", type=kind
    )


class _CompilerError(Exception):
    """Raised by the `exceptions.raise_compiler_error` stand-in."""


class _Return(Exception):
    """Raised by the `return` stand-in, carrying the materialization's result."""

    def __init__(self, value):
        self.value = value


class _Adapter:
    """Records the calls table.sql makes; fails on anything else."""

    ALLOWED = {
        "validate_distributed_by_config",
        "get_relation_kind",
        "drop_materialized_table",
        "cache_dropped",
        "commit",
    }

    def __init__(self, events, kind):
        self._events = events
        self._kind = kind

    def __getattr__(self, name):
        if name not in self.ALLOWED:
            raise AssertionError(f"unexpected adapter call: {name}")

        def record(*args, **kwargs):
            self._events.append((f"adapter.{name}", *args))
            return self._kind if name == "get_relation_kind" else None

        return record


class _Config:
    """Stand-in for dbt's `config`, backed by a dict of model config."""

    def __init__(self, values):
        self._values = values

    def get(self, key, default=None):
        return self._values.get(key, default)


class _Harness:
    """Renders the table materialization and records what it did, in order."""

    def __init__(self, existing=None, kind=None, config=None, full_refresh_flag=False):
        self.events = []
        self.config = _Config({"contract": {"enforced": False}, **(config or {})})
        self.full_refresh_flag = full_refresh_flag
        self.this = _relation()
        self.existing = existing
        self.adapter = _Adapter(self.events, kind)
        env = jinja2.Environment(extensions=["jinja2.ext.do"])
        env.globals.update(
            adapter=self.adapter,
            config=self.config,
            this=self.this,
            sql=MODEL_SQL,
            model={},
            pre_hooks=["pre"],
            post_hooks=["post"],
            exceptions=type("E", (), {"raise_compiler_error": staticmethod(self._raise)}),
            validate_materialization_config=lambda: self._log("validate_materialization_config"),
            load_cached_relation=lambda rel: self.existing,
            should_full_refresh=self._should_full_refresh,
            flags=type("F", (), {"FULL_REFRESH": full_refresh_flag}),
            run_hooks=lambda hooks, inside_transaction: self._log("run_hooks", inside_transaction),
            get_statement_name=lambda suffix="": STATEMENT_NAME + suffix,
            delete_statement_if_exists=lambda name, expect_exists=True: self._log(
                "delete_statement", name, expect_exists
            ),
            disable_old_tableflow_before_drop=lambda rel: self._log("disable_tableflow", rel),
            drop_relation=lambda rel: self._log("drop_relation", rel),
            get_create_table_as_sql=lambda temporary, rel, sql: f"CREATE TABLE {rel} AS ({sql})",
            statement=self._statement,
            ensure_tableflow_config=lambda rel: self._log("ensure_tableflow", rel),
            persist_docs=lambda rel, model: self._log("persist_docs", rel),
            noop_statement=self._unexpected("noop_statement"),
            decide_action=self._unexpected("decide_action"),
            check_for_schema_drift=self._unexpected("check_for_schema_drift"),
        )
        env.globals["return"] = self._return
        text = MACRO_FILE.read_text()
        text = text.replace(
            "{% materialization table, adapter='confluent' %}", "{% macro materialize() %}"
        )
        text = text.replace("{% endmaterialization %}", "{% endmacro %}")
        self.module = env.from_string(text).make_module(vars=env.globals)

    def _log(self, *event):
        self.events.append(event)
        return ""

    def _unexpected(self, name):
        def fail(*args, **kwargs):
            raise AssertionError(f"unexpected macro call: {name}")

        return fail

    def _raise(self, msg):
        self.events.append(("raise",))
        raise _CompilerError(msg)

    def _return(self, value):
        raise _Return(value)

    def _should_full_refresh(self):
        configured = self.config.get("full_refresh")
        return self.full_refresh_flag if configured is None else configured

    def _statement(self, name, execution_mode=None, statement_name=None, caller=None):
        self.events.append(
            ("statement", name, execution_mode, statement_name, " ".join(caller().split()))
        )
        return ""

    def run(self):
        with pytest.raises(_Return) as returned:
            self.module.materialize()
        return returned.value.value

    def names(self):
        return [event[0] for event in self.events]


HEAD = [
    ("validate_materialization_config",),
    ("adapter.validate_distributed_by_config", None),
    ("run_hooks", False),
]
CTAS = ("statement", "main", "snapshot_ddl", STATEMENT_NAME)
DELETES = [
    ("delete_statement", STATEMENT_NAME, False),
    ("delete_statement", STATEMENT_NAME + "-ddl", False),
]
TAIL_NAMES = [
    "run_hooks",
    "statement",
    "ensure_tableflow",
    "persist_docs",
    "run_hooks",
    "adapter.commit",
    "run_hooks",
]


def test_fresh_build():
    """U-T1: no relation yet: no lookup, no drop; the deletes are quiet; the CTAS runs in
    snapshot_ddl under the model's statement name."""
    harness = _Harness(existing=None)
    result = harness.run()
    assert harness.events[:3] == HEAD
    assert harness.events[3:5] == DELETES
    assert harness.names()[5:] == TAIL_NAMES
    assert harness.events[6][:4] == CTAS
    assert harness.events[6][4] == f"CREATE TABLE {harness.this} AS ({MODEL_SQL})"
    assert result == {"relations": [harness.this]}


def test_regular_table_rebuilds():
    """U-T2: an existing regular table: one lookup, the deletes, Tableflow disable, cache_dropped
    and the drop macro, then the CTAS."""
    existing = _relation()
    harness = _Harness(existing=existing, kind="regular")
    harness.run()
    assert harness.events[3:9] == [
        ("adapter.get_relation_kind", existing),
        *DELETES,
        ("disable_tableflow", existing),
        ("adapter.cache_dropped", existing),
        ("drop_relation", existing),
    ]
    assert harness.names()[9:] == TAIL_NAMES
    assert harness.names().count("adapter.get_relation_kind") == 1


def test_view_is_dropped_without_lookup():
    """U-T3: an existing view (a switch from `view`): no lookup; dropped and rebuilt."""
    existing = _relation("view")
    harness = _Harness(existing=existing, kind="regular")
    harness.run()
    assert "adapter.get_relation_kind" not in harness.names()
    assert harness.events[3:8] == [
        *DELETES,
        ("disable_tableflow", existing),
        ("adapter.cache_dropped", existing),
        ("drop_relation", existing),
    ]


def test_materialized_table_plain_run_raises():
    """U-T4: an existing materialized table on a plain run: the guard raises before any delete,
    drop or CTAS."""
    harness = _Harness(existing=_relation(), kind="materialized_table")
    with pytest.raises(_CompilerError) as err:
        harness.module.materialize()
    assert "materialized table" in str(err.value)
    assert "--full-refresh" in str(err.value)
    assert harness.names()[3:] == ["adapter.get_relation_kind", "raise"]


@pytest.mark.parametrize(
    "config,flag",
    [({}, True), ({"full_refresh": True}, False)],
    ids=["flag", "config-true"],
)
def test_materialized_table_full_refresh_replaces(config, flag):
    """U-T5: an existing materialized table with --full-refresh or `full_refresh: true`: dropped
    with the materialized table drop, not the generic one."""
    existing = _relation()
    harness = _Harness(
        existing=existing, kind="materialized_table", config=config, full_refresh_flag=flag
    )
    harness.run()
    assert harness.events[3:8] == [
        ("adapter.get_relation_kind", existing),
        *DELETES,
        ("disable_tableflow", existing),
        ("adapter.drop_materialized_table", existing),
    ]
    assert "drop_relation" not in harness.names()
    assert "adapter.cache_dropped" not in harness.names()
    assert harness.names()[8:] == TAIL_NAMES


def test_materialized_table_full_refresh_false_config_wins():
    """U-T6: `full_refresh: false` wins over --full-refresh for the materialized table guard, as in
    should_full_refresh."""
    harness = _Harness(
        existing=_relation(),
        kind="materialized_table",
        config={"full_refresh": False},
        full_refresh_flag=True,
    )
    with pytest.raises(_CompilerError):
        harness.module.materialize()


def test_absent_skips_drop():
    """U-T7: the cached relation is already gone from the catalog: nothing to drop; CTAS."""
    harness = _Harness(existing=_relation(), kind="absent")
    harness.run()
    assert harness.names()[3:6] == [
        "adapter.get_relation_kind",
        "delete_statement",
        "delete_statement",
    ]
    assert "drop_relation" not in harness.names()
    assert "disable_tableflow" not in harness.names()
    assert harness.names()[6:] == TAIL_NAMES


@pytest.mark.parametrize("flag", [False, True])
def test_full_refresh_false_still_rebuilds(flag):
    """U-T8: `full_refresh: false` doesn't stop a regular table's rebuild, with or without
    --full-refresh."""
    existing = _relation()
    harness = _Harness(
        existing=existing, kind="regular", config={"full_refresh": False}, full_refresh_flag=flag
    )
    harness.run()
    assert ("drop_relation", existing) in harness.events
    assert harness.names()[-7:] == TAIL_NAMES


@pytest.mark.parametrize("value", ["fail", "ignore", "append_new_columns"])
def test_on_schema_drift_ignored(value):
    """U-T9: on_schema_drift is ignored, even a value `table` used to reject: no drift check, still
    rebuilds."""
    existing = _relation()
    harness = _Harness(existing=existing, kind="regular", config={"on_schema_drift": value})
    harness.run()
    assert ("drop_relation", existing) in harness.events


def test_plain_rerun_does_not_skip():
    """U-T10: no plain-run skip any more: a regular table is rebuilt without --full-refresh."""
    harness = _Harness(existing=_relation(), kind="regular", full_refresh_flag=False)
    harness.run()
    assert "statement" in harness.names()
