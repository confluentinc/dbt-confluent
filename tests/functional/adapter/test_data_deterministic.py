"""A data test completes deterministically: it runs in snapshot whatever the profile's mode, is
judged only once its statement has COMPLETED and been read, and errors at its time limit.

Every class uses the functional tests' default profile, whose `execution_mode` is
`streaming_query`: a passing verdict here also shows that the profile no longer decides the mode.
"""

from typing import Any

import pytest

from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import run_dbt
from tests.functional.adapter._helpers import relation, snapshot_query
from tests.functional.adapter.fixtures import ConfluentFixtures

# Rows of `det_data` whose `id` is NULL. Used to build the table and to check the failure count.
NULL_ID_ROWS = 3
# Rows whose `id` is set. Only there so the table isn't all failures.
SET_ID_ROWS = 2

NULL_IDS = ", ".join(["(cast(null as bigint), 1)"] * NULL_ID_ROWS)
SET_IDS = ", ".join(f"(cast({i} as bigint), 1)" for i in range(1, SET_ID_ROWS + 1))
# `ok` is never NULL; `id` is NULL in NULL_ID_ROWS rows.
DATA_MODEL = (
    "{{ config(materialized='table') }}\n"
    f"select id, ok from (values {NULL_IDS}, {SET_IDS}) as t(id, ok)"
)
EMPTY_MODEL = (
    "{{ config(materialized='table') }}\n"
    "select id from (values (cast(1 as bigint))) as t(id) where id < 0"
)

# Well under the 600 s default so a broken test errors in minutes, but longer than a snapshot
# statement ever takes (seconds).
PROFILE_TIME_LIMIT_SECS = 120
# A snapshot statement takes at least about 3 s, so this limit always runs out.
TEST_TIME_LIMIT_SECS = 1

SCHEMA_YML = f"""
models:
  - name: det_data
    columns:
      - name: id
        data_tests:
          - not_null:
              name: fails_on_null_ids
          - not_null:
              name: refuses_another_mode
              config:
                execution_mode: streaming_query
          - not_null:
              name: times_out_on_its_own_limit
              config:
                test_statement_timeout_secs: {TEST_TIME_LIMIT_SECS}
          - not_null:
              name: stores_every_failure
              config:
                store_failures: true
          - not_null:
              name: stores_every_failure_in_a_view
              config:
                store_failures: true
                store_failures_as: view
      - name: ok
        data_tests:
          - not_null:
              name: passes_on_clean_data
  - name: det_empty
    columns:
      - name: id
        data_tests:
          - not_null:
              name: passes_on_an_empty_table
"""


def run_test(name: str, expect_pass: bool) -> Any:
    (result,) = run_dbt(["test", "--select", name], expect_pass=expect_pass)
    return result


class TestDataTestsAreDeterministic(ConfluentFixtures):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target: dict[str, Any]) -> dict[str, Any]:
        return {**dbt_profile_target, "test_statement_timeout_secs": PROFILE_TIME_LIMIT_SECS}

    @pytest.fixture(scope="class")
    def models(self) -> dict[str, str]:
        return {
            "det_data.sql": DATA_MODEL,
            "det_empty.sql": EMPTY_MODEL,
            "schema.yml": SCHEMA_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def built_tables(self, project: TestProjInfo) -> None:
        """The tables are built by snapshot CTAS, so all their rows are there once this returns."""
        run_dbt(["run"])

    def test_bad_data_fails_with_the_exact_count(self, project: TestProjInfo) -> None:
        result = run_test("fails_on_null_ids", expect_pass=False)

        assert result.status == "fail"
        assert result.failures == NULL_ID_ROWS

    def test_clean_data_passes(self, project: TestProjInfo) -> None:
        result = run_test("passes_on_clean_data", expect_pass=True)

        assert result.status == "pass"
        assert result.failures == 0

    def test_an_empty_table_passes(self, project: TestProjInfo) -> None:
        result = run_test("passes_on_an_empty_table", expect_pass=True)

        assert result.status == "pass"
        assert result.failures == 0

    def test_another_execution_mode_errors(self, project: TestProjInfo) -> None:
        result = run_test("refuses_another_mode", expect_pass=False)

        assert result.status == "error"
        assert "snapshot only" in (result.message or "")

    def test_the_tests_own_time_limit_wins_over_the_profiles(self, project: TestProjInfo) -> None:
        result = run_test("times_out_on_its_own_limit", expect_pass=False)

        assert result.status == "error"
        message = result.message or ""
        assert "test_statement_timeout_secs" in message
        assert f"time limit of {TEST_TIME_LIMIT_SECS} s" in message
        assert f"{PROFILE_TIME_LIMIT_SECS} s" not in message

    # A table is filled by a snapshot CTAS; a view stores the failing-rows query itself.
    @pytest.mark.parametrize(
        "test_name", ["stores_every_failure", "stores_every_failure_in_a_view"]
    )
    def test_store_failures_stores_every_failing_row(
        self, project: TestProjInfo, relation_namespace: str, test_name: str
    ) -> None:
        result = run_test(test_name, expect_pass=False)

        assert result.status == "fail"
        assert result.failures == NULL_ID_ROWS
        # The failures relation is named after the test, under this class's relation prefix.
        failures = relation(project, f"{relation_namespace}{test_name}")
        stored = snapshot_query(project, f"select * from {failures}", fetch="all")
        assert len(stored) == NULL_ID_ROWS
