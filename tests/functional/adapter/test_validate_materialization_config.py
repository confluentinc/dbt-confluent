"""Functional test for validate_materialization_config (config validation).

Scope note: the validation logic itself (which key is supported on which
materialization, error aggregation, the ignore_unsupported_config override)
is exhaustively unit-tested in tests/unit/test_validate_materialization_config.py.
This test exists only to prove the end-to-end wiring: that a real
materialization actually calls the validator before doing anything else, that
the resulting CompilationError surfaces through a real `dbt run`, and that
the override lets the run through. One representative case is enough --
kind-by-kind coverage is the unit tests' job.

The override case uses `materialized='view'` rather than `table`: a view is
pure metadata registration (no query execution), so it's the cheapest real
materialization that still proves the override works end to end, without
waiting on a CTAS statement to reach a terminal phase.
"""

import pytest

from dbt.tests.util import run_dbt
from tests.functional.adapter._helpers import (
    assert_tables_absent,
    get_result_by_name,
)
from tests.functional.adapter.fixtures import ConfluentFixtures

BAD_CONFIG_TABLE = """
{{ config(
    materialized='table',
    statement_properties={'sql.tables.scan.idle-timeout': '30 s'},
) }}
select 1 as id
"""

OVERRIDDEN_CONFIG_VIEW = """
{{ config(
    materialized='view',
    statement_properties={'sql.tables.scan.idle-timeout': '30 s'},
    ignore_unsupported_config=['statement_properties'],
) }}
select 1 as id
"""

# A `lightning_table` value meant for the user's own macro, opted out on a view (which doesn't
# consume it): dbt-confluent must not validate it as its own. Its unknown key would fail
# `lightning_table` validation, as would a Flink-only profile's credentials check.
IGNORED_FEATURE_CONFIG_VIEW = """
{{ config(
    materialized='view',
    lightning_table={'my_own_key': 'x'},
    ignore_unsupported_config=['lightning_table'],
) }}
select 1 as id
"""

# dbt can only turn Tableflow / lightning tables on, so the config is either absent or a positive
# block. `false` is reserved for turning them off in a future release; `{}` means nothing. Both
# are refused before any DDL, so no table is created and no feature-capable credentials needed.
OFF_SOUNDING_FEATURE_CONFIGS = {
    "lightning_false": "lightning_table=false",
    "lightning_empty": "lightning_table={}",
    "tableflow_false": "tableflow=false",
    "tableflow_empty": "tableflow={}",
}

# A `tableflow` that can never be valid: validated in full before any DDL (like `lightning_table`),
# so each fails with no table created. `true` is valid for `lightning_table` but not here.
INVALID_TABLEFLOW_CONFIGS = {
    "tf_true": ("tableflow=true", "must be a mapping"),
    "tf_unknown_key": (
        "tableflow={'table_formats': 'ICEBERG', 'storage': {'kind': 'Managed'}, 'bogus': 1}",
        "unknown key",
    ),
    "tf_no_storage": ("tableflow={'table_formats': 'ICEBERG'}", "storage"),
}

MODELS_YML = """
models:
  - name: bad_config_table
    columns:
      - name: id
        data_type: int
"""


class TestValidateMaterializationConfig(ConfluentFixtures):
    """Both models build in a single `dbt run` -- one is expected to fail,
    one to succeed -- rather than two separate runs for no extra coverage
    (same reasoning as TestSchemaDriftDetection in test_schema_drift.py)."""

    NAME = "validateconfig"

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "bad_config_table.sql": BAD_CONFIG_TABLE,
            "overridden_config_view.sql": OVERRIDDEN_CONFIG_VIEW,
            "ignored_feature_config_view.sql": IGNORED_FEATURE_CONFIG_VIEW,
            **{
                f"off_{name}.sql": f"{{{{ config(materialized='table', {config}) }}}}\nselect 1 as id\n"
                for name, config in OFF_SOUNDING_FEATURE_CONFIGS.items()
            },
            **{
                f"{name}.sql": f"{{{{ config(materialized='table', {config}) }}}}\nselect 1 as id\n"
                for name, (config, _) in INVALID_TABLEFLOW_CONFIGS.items()
            },
            "models.yml": MODELS_YML,
        }

    @pytest.fixture(scope="class")
    def run_dbt_results(self, project):
        return run_dbt(["run"], expect_pass=False)

    def test_unsupported_config_fails_the_run(self, project, run_dbt_results):
        result = get_result_by_name(run_dbt_results, "bad_config_table")
        assert result is not None, "bad_config_table not found in results"
        assert result.status.name == "Error", (
            f"Expected status 'Error' but got '{result.status.name}'"
        )
        assert "statement_properties" in result.message
        assert "table" in result.message

    def test_ignore_unsupported_config_lets_the_run_through(self, project, run_dbt_results):
        result = get_result_by_name(run_dbt_results, "overridden_config_view")
        assert result is not None, "overridden_config_view not found in results"
        assert result.status.name == "Success", (
            f"Expected a successful run but got status '{result.status.name}': {result.message}"
        )

    def test_ignored_feature_config_is_not_validated(self, project, run_dbt_results):
        result = get_result_by_name(run_dbt_results, "ignored_feature_config_view")
        assert result is not None, "ignored_feature_config_view not found in results"
        assert result.status.name == "Success", (
            f"Expected a successful run but got status '{result.status.name}': {result.message}"
        )

    @pytest.mark.parametrize("name", sorted(OFF_SOUNDING_FEATURE_CONFIGS))
    def test_off_sounding_feature_config_is_refused_before_any_ddl(
        self, project, run_dbt_results, name
    ):
        result = get_result_by_name(run_dbt_results, f"off_{name}")
        assert result is not None, f"off_{name} not found in results"
        assert result.status.name == "Error", (
            f"Expected status 'Error' but got '{result.status.name}'"
        )
        assert "not supported yet" in result.message or "empty mapping" in result.message
        # The real reason, not a credentials error that a Flink-only profile would hit first.
        assert "API key" not in result.message

    @pytest.mark.parametrize("name", sorted(INVALID_TABLEFLOW_CONFIGS))
    def test_invalid_tableflow_config_is_refused_before_any_ddl(
        self, project, run_dbt_results, name
    ):
        _, expected = INVALID_TABLEFLOW_CONFIGS[name]
        result = get_result_by_name(run_dbt_results, name)
        assert result is not None, f"{name} not found in results"
        assert result.status.name == "Error", (
            f"Expected status 'Error' but got '{result.status.name}'"
        )
        assert expected in result.message
        # Refused before the table was created, not after (which would leave one behind).
        assert_tables_absent(project, name)
