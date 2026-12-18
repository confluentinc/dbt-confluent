"""Functional tests for the `lightning_table` config.

Unit tests (tests/unit/test_lightning_table.py) mock the driver entirely and never exercise the
Jinja macro wiring, so they can't prove that a lightning table (RTCE) actually gets enabled
against Confluent Cloud, that the description is reconciled, or that the disable-before-drop
macro call site fires correctly end-to-end.

- TestTableLightningTable: enable on create (description from the model's `description`), a
  changed description via an explicit `lightning_table={'description': ...}` is applied with one
  `update`, an unchanged second run issues none, and --full-refresh disables, drops, recreates
  and re-enables.

Requires a Global API key, like test_tableflow.py (a Cloud key or `auth: oauth` also reach these
routes; the scoped-credential variant is in test_scoped_credentials.py). Skipped entirely when
CONFLUENT_GLOBAL_API_KEY/CONFLUENT_GLOBAL_API_SECRET aren't both set.

Notes:
- `RtceApi.enable`/`update`/`disable` block (by default) until the lightning table is ACTIVE (or
  DEGRADED, for update) or confirmed gone, so these tests wait on real control-plane calls.
- A lightning table's name must match `[a-zA-Z][a-zA-Z0-9_]*`; isolation's relation prefix
  (`dbt_test_<session>_<class>_`) already does.
"""

import os
from unittest.mock import patch

import pytest
from confluent_sql import RtceApi
from confluent_sql.exceptions import RtceTopicNotFoundError

from dbt.tests.util import run_dbt, write_file
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

pytestmark = pytest.mark.skipif(
    not (os.getenv("CONFLUENT_GLOBAL_API_KEY") and os.getenv("CONFLUENT_GLOBAL_API_SECRET")),
    reason=(
        "These tests need a Global API key -- set CONFLUENT_GLOBAL_API_KEY/"
        "CONFLUENT_GLOBAL_API_SECRET to run them"
    ),
)

HEALTHY_PHASES = {"ACTIVE", "DEGRADED"}


def get_lightning_table(project, name):
    """Live lightning table state for `name`'s backing topic, or None if not enabled."""
    with project.adapter.connection_named("lightning_table_check"):
        conn = project.adapter.connections.get_thread_connection()
        try:
            return conn.handle.get_rtce_api().get(physical_name(name))
        except RtceTopicNotFoundError:
            return None


def disable_lightning_table_best_effort(project, name):
    with project.adapter.connection_named("lightning_table_teardown"):
        conn = project.adapter.connections.get_thread_connection()
        try:
            conn.handle.get_rtce_api().disable(physical_name(name))
        except RtceTopicNotFoundError:
            pass


class LightningTableFixtures(ConfluentFixtures):
    # Model names with a lightning table, which must be disabled before their relation drops.
    LIGHTNING_TABLE_MODELS: list[str] = []

    @pytest.fixture(autouse=True, scope="class")
    def disable_lightning_table(self, project, class_clean_up):
        # Disable before class_clean_up drops the relations (requesting it makes this tear down
        # first), so the drop doesn't race an active lightning table.
        yield
        for name in self.LIGHTNING_TABLE_MODELS:
            disable_lightning_table_best_effort(project, name)


def table_sql(lightning_table: str) -> str:
    return f"""
{{{{ config(materialized='table', lightning_table={lightning_table}) }}}}
select 1 as id, 'a' as name
"""


SCHEMA_YML = """
version: 2
models:
  - name: lt_table
    description: Orders, from the model description
"""


class TestTableLightningTable(LightningTableFixtures):
    NAME = "lttable"
    TABLE = "lt_table"
    LIGHTNING_TABLE_MODELS = [TABLE]

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        # Drop the base fixtures' forced +full_refresh: with it every run drops and recreates
        # the table, so the "unchanged" and "update" paths below would never be reached. The
        # --full-refresh step at the end passes the flag explicitly.
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {f"{self.TABLE}.sql": table_sql("true"), "schema.yml": SCHEMA_YML}

    def run_ok(self, *args):
        results = run_dbt(["run", *args])
        assert all(r.status.name == "Success" for r in results)

    def test_create_update_noop_and_full_refresh(self, project):
        # Created with the model's description.
        self.run_ok()
        lt = get_lightning_table(project, self.TABLE)
        assert lt is not None, "lightning table was not enabled on create"
        assert lt.phase.name in HEALTHY_PHASES
        assert lt.spec.description == "Orders, from the model description"

        calls = []
        original_update = RtceApi.update

        def spy_update(self, *args, **kwargs):
            calls.append((args, kwargs))
            return original_update(self, *args, **kwargs)

        with patch.object(RtceApi, "update", spy_update):
            # Unchanged config: no update call.
            self.run_ok()
            assert calls == [], f"Expected no update on an unchanged config, got: {calls}"

            # An explicit description overrides the model's, applied with exactly one update.
            write_file(
                table_sql("{'description': 'Orders, for lookups'}"),
                project.project_root,
                "models",
                f"{self.TABLE}.sql",
            )
            self.run_ok()
            assert len(calls) == 1
            lt = get_lightning_table(project, self.TABLE)
            assert lt is not None
            assert lt.spec.description == "Orders, for lookups"

        # --full-refresh: disable_old_enablements_before_drop disables it before the drop, and
        # ensure_lightning_table_config enables a fresh one on the recreated table.
        self.run_ok("--full-refresh")
        lt = get_lightning_table(project, self.TABLE)
        assert lt is not None, "lightning table was not re-enabled after --full-refresh"
        assert lt.phase.name in HEALTHY_PHASES
        assert lt.spec.description == "Orders, for lookups"
