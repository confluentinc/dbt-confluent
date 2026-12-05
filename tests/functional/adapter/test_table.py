"""Tests for the `table` materialization."""

import pytest

from dbt.tests.util import relation_from_name, run_dbt, set_model_file
from tests.functional.adapter._helpers import (
    get_result_by_name,
    relation,
    snapshot_query,
    wait_for_snapshot_rows,
)
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

SIMPLE_TABLE = """
{{ config(materialized='table') }}
select 1 as id, 'a' as name
"""

SIMPLE_TABLE_MODELS_YML = """
models:
  - name: simple_table
    columns:
      - name: id
        data_type: int
      - name: name
        data_type: string
"""


class TestTableMaterialization(ConfluentFixtures):
    NAME = "table_basic"

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "simple_table.sql": SIMPLE_TABLE,
            "models.yml": SIMPLE_TABLE_MODELS_YML,
        }

    def test_ctas_completes_in_snapshot_mode(self, project):
        """Regression for #77: the CTAS statement must run in snapshot mode,
        not streaming. A streaming-mode CTAS never reaches a terminal phase
        on its own; get_response() reports the statement's terminal phase as
        the result message, so this is checked directly from the run result
        rather than a post-run statement lookup (which would race the
        adapter's own post-execute cleanup of completed statements)."""
        results = run_dbt(["run"])
        result = get_result_by_name(results, "simple_table")
        assert result is not None, "simple_table not found in run results"
        assert result.message == "Phase.COMPLETED", (
            "simple_table's CTAS did not complete on its own "
            f"(message: {result.message}) -- likely submitted as a streaming query"
        )


REBUILD_TABLE = """
{{ config(materialized='table', full_refresh=false, on_schema_drift='append_new_columns') }}
select 1 as id
"""

REBUILD_TABLE_CHANGED = """
{{ config(materialized='table', full_refresh=false, on_schema_drift='append_new_columns') }}
select 2 as id, 'b' as name
"""


class TestTableRebuildsEveryRun(ConfluentFixtures):
    """A plain rerun rebuilds the table with the model's new SQL: no skip and no drift error. The
    model sets full_refresh=false and on_schema_drift='append_new_columns' to pin that neither
    stops the rebuild; a `table` ignores both."""

    NAME = "table_rebuild"

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        # Drop the forced +full_refresh so the second run is a plain run.
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {"rebuild_table.sql": REBUILD_TABLE}

    def test_plain_rerun_rebuilds_with_new_sql(self, project):
        run_dbt(["run"])
        set_model_file(project, relation(project, "rebuild_table"), REBUILD_TABLE_CHANGED)
        (result,) = run_dbt(["run"])
        assert result.message == "Phase.COMPLETED"  # rebuilt, not SKIP
        rebuilt = relation_from_name(project.adapter, physical_name("rebuild_table"))
        # Wait for the new row specifically: right after a recreate the old row can still be
        # briefly visible (see TestMaterializedTableFullRefreshWipesOldData).
        wait_for_snapshot_rows(project, f"select id from {rebuilt} where id = 2")
        rows = snapshot_query(project, f"select id, name from {rebuilt}", fetch="all")
        assert [tuple(row) for row in rows] == [(2, "b")]
