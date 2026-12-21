"""The `tableflow` / `lightning_table` gates in helpers.sql, rendered for real.

dbt can only turn these features on, so a model's config for each is either absent or a positive
block; `false` is reserved for turning it off in a future release, and `{}` means nothing.
Renders the real macros against the real `ConfluentAdapter` methods and a recording driver
handle, with the profile-dependent checks stubbed so we can see whether they were reached.
"""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import jinja2
import pytest
from dbt_common.exceptions import CompilationError

from dbt.adapters.confluent.impl import ConfluentAdapter

HELPERS = (
    Path(__file__).resolve().parents[2]
    / "dbt/include/confluent/macros/materializations/models/helpers.sql"
)

KAFKA_BACKED = ["table", "streaming_table", "streaming_source", "materialized_table"]
PROFILE_CHECKS = (
    "require_tableflow_credentials",
    "require_lightning_table_credentials",
    "require_lightning_table_scope",
    "require_profile_relation",
)


class _Config:
    def __init__(self, **values):
        self._values = values

    def get(self, key, default=None):
        return self._values.get(key, default)


def _render_all(materialized, *, only_validate=False, **config):
    """Run validate, both ensures and the pre-drop disable. Returns
    (driver calls made, profile checks run, the CompilationError raised or None)."""
    handle = MagicMock()
    adapter = ConfluentAdapter.__new__(ConfluentAdapter)
    adapter.connections = MagicMock()
    adapter.connections.get_thread_handle.return_value = handle
    for name in PROFILE_CHECKS:
        setattr(adapter, name, MagicMock(name=name))
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    env.globals.update(
        execute=True,
        adapter=adapter,
        config=_Config(materialized=materialized, **config),
        this=SimpleNamespace(database="db", schema="sch", identifier="t"),
        model=SimpleNamespace(description="a description"),
    )
    steps = "{% do validate_materialization_config() %}"
    if not only_validate:
        steps += (
            "{% do ensure_tableflow_config(rel) %}"
            "{% do ensure_lightning_table_config(rel) %}"
            "{% do disable_old_enablements_before_drop(rel) %}"
        )
    template = env.from_string(
        HELPERS.read_text() + "{% macro run_all(rel) %}" + steps + "{% endmacro %}"
    )
    relation = SimpleNamespace(identifier="t", database="db", schema="sch")
    error = None
    try:
        template.module.run_all(relation)
    except CompilationError as e:
        error = e
    checks_run = [n for n in PROFILE_CHECKS if getattr(adapter, n).called]
    return handle.mock_calls, checks_run, error


@pytest.mark.parametrize("materialized", KAFKA_BACKED)
def test_absent_config_touches_nothing(materialized):
    assert _render_all(materialized) == ([], [], None)


@pytest.mark.parametrize("materialized", KAFKA_BACKED)
@pytest.mark.parametrize("feature", ["tableflow", "lightning_table"])
@pytest.mark.parametrize(
    ("value", "match"),
    [(False, "not supported yet"), ({}, "empty mapping")],
)
def test_off_sounding_config_is_rejected_before_any_check_or_api_call(
    materialized, feature, value, match
):
    calls, checks_run, error = _render_all(materialized, **{feature: value})
    assert error is not None and match in str(error)
    # Rejected first: no driver call, and nothing profile-dependent (credentials, scope) ran
    # ahead of it, which would have masked the real problem on a profile that fails those.
    assert calls == []
    assert checks_run == []


@pytest.mark.parametrize("materialized", KAFKA_BACKED)
def test_lightning_true_still_reaches_the_checks(materialized):
    """Control: the harness sees the checks when the feature is genuinely requested."""
    _, checks_run, error = _render_all(materialized, lightning_table=True)
    assert error is None
    assert "require_lightning_table_credentials" in checks_run


VALID_TABLEFLOW = {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}


@pytest.mark.parametrize("materialized", KAFKA_BACKED)
@pytest.mark.parametrize(
    ("value", "match"),
    [
        (True, "must be a mapping"),
        ("ICEBERG", "must be a mapping"),
        ({"bogus": 1, **VALID_TABLEFLOW}, "unknown key"),
        ({"storage": {"kind": "Managed"}}, "table_formats"),
    ],
)
def test_bad_tableflow_config_fails_in_the_pre_ddl_validation(materialized, value, match):
    """Not in `ensure_tableflow_config`, which runs after the table exists: the validation macro
    alone, which every materialization runs before any DDL, must already refuse it."""
    calls, _, error = _render_all(materialized, only_validate=True, tableflow=value)
    assert error is not None and match in str(error)
    assert calls == []


@pytest.mark.parametrize("materialized", KAFKA_BACKED)
def test_valid_tableflow_config_passes_the_pre_ddl_validation(materialized):
    calls, checks_run, error = _render_all(
        materialized, only_validate=True, tableflow=VALID_TABLEFLOW
    )
    assert error is None
    assert calls == []
    assert "require_tableflow_credentials" in checks_run
