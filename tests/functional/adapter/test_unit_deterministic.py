"""A unit test completes deterministically: it runs in the mode its model's materialization uses,
over bounded fixtures, is read to the end, and errors at the profile's time limit.

Only the sources are built (`dbt run --select <source>`): a unit test doesn't need the model it
tests to exist, and so these tests also prove that the mode is found from the manifest, not
from a built relation.
"""

import re
from typing import Any

import pytest

from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import run_dbt
from tests.functional.adapter._helpers import wait_for_terminal
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.test_function import (
    EXAMPLE_UDF_CLASS,
    FUNCTION_FILE,
    PACKAGE_FILE,
    FunctionFixtures,
    function_sql,
    requires_global_key,
    write_package,
)

# A faker source is a table the fixtures copy their schema from; its own rows never matter.
SOURCE = "det_source"
SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
id BIGINT,
grp STRING,
val BIGINT,
ts TIMESTAMP(3),
WATERMARK FOR ts AS ts
"""

NO_GIVEN_ROWS = "[]"

# Well under the 600 s default, so a test whose bound has broken errors in minutes rather than
# hanging for ten. Still room for a UDF's start-up (about 45 s) on a cold compute pool.
FAIL_FAST_TIME_LIMIT_SECS = 120


@pytest.fixture(scope="class")
def dbt_profile_target(dbt_profile_target: dict[str, Any]) -> dict[str, Any]:
    return {**dbt_profile_target, "test_statement_timeout_secs": FAIL_FAST_TIME_LIMIT_SECS}


def unit_test_yml(name: str, model: str, given_rows: str, expect_rows: str, source: str = SOURCE):
    """One unit test of `model`, over `source` holding `given_rows`, expecting `expect_rows`."""
    return f"""
  - name: {name}
    model: {model}
    given:
      - input: ref('{source}')
        rows: {given_rows}
    expect:
      rows: {expect_rows}
"""


def run_unit_tests(expect_pass: bool = True) -> list[Any]:
    return run_dbt(["test", "--select", "test_type:unit"], expect_pass=expect_pass)


class ModeFollowsMaterialization(ConfluentFixtures):
    """The same SQL, `count(*)` over an empty input, answers differently in the two modes: one row
    of 0 in snapshot, no row in streaming. So the `table` model's unit test expects the row, and
    the `streaming_table` model's expects none. Neither is decided by the profile's mode."""

    COUNT_SQL = "select count(*) as n from {{ ref('det_source') }}"
    # Set by the subclasses: the profile's `execution_mode`, or None for its default.
    PROFILE_EXECUTION_MODE: str | None = None

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target: dict[str, Any]) -> dict[str, Any]:
        if self.PROFILE_EXECUTION_MODE is None:
            return dbt_profile_target
        return {**dbt_profile_target, "execution_mode": self.PROFILE_EXECUTION_MODE}

    @pytest.fixture(scope="class")
    def models(self) -> dict[str, str]:
        return {
            f"{SOURCE}.sql": SOURCE_SQL,
            "det_count_table.sql": "{{ config(materialized='table') }}\n" + self.COUNT_SQL,
            "det_count_stream.sql": "{{ config(materialized='streaming_table') }}\n"
            + self.COUNT_SQL,
            "schema.yml": "unit_tests:"
            + unit_test_yml("count_table", "det_count_table", NO_GIVEN_ROWS, "[{n: 0}]")
            + unit_test_yml("count_stream", "det_count_stream", NO_GIVEN_ROWS, "[]"),
        }

    def test_each_model_is_tested_in_its_own_mode(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", SOURCE])

        results = run_unit_tests()

        assert {r.node.name: r.status for r in results} == {
            "count_table": "pass",
            "count_stream": "pass",
        }


class TestModeUnderASnapshotProfile(ModeFollowsMaterialization):
    PROFILE_EXECUTION_MODE = "snapshot"


class TestModeUnderTheDefaultProfile(ModeFollowsMaterialization):
    PROFILE_EXECUTION_MODE = None


WINDOW_MODEL = """
{{ config(materialized='streaming_table') }}
select window_start, count(*) as n
from table(tumble(table {{ ref('det_source') }}, descriptor(ts), interval '10' minutes))
group by window_start, window_end
"""

WINDOW_GIVEN = """
          - {id: 1, ts: '2024-01-01 10:00:00'}
          - {id: 2, ts: '2024-01-01 10:05:00'}
          - {id: 3, ts: '2024-01-01 10:10:00'}
          - {id: 4, ts: '2024-01-01 10:25:00'}
"""
# The last window (10:20) only closes at the end of the bounded input.
WINDOW_EXPECT = """
          - {window_start: '2024-01-01 10:00:00', n: 2}
          - {window_start: '2024-01-01 10:10:00', n: 1}
          - {window_start: '2024-01-01 10:20:00', n: 1}
"""

AGGREGATE_MODEL = """
{{ config(materialized='streaming_table') }}
select grp, count(*) as n, sum(val) as total from {{ ref('det_source') }} group by grp
"""
AGGREGATE_GIVEN = """
          - {id: 1, grp: a, val: 1}
          - {id: 2, grp: a, val: 2}
          - {id: 3, grp: b, val: 5}
          - {id: 4, grp: a, val: 4}
"""
AGGREGATE_EXPECT = """
          - {grp: a, n: 3, total: 7}
          - {grp: b, n: 1, total: 5}
"""


class TestStreamingResultsAreRead(ConfluentFixtures):
    """A windowed model emits every window, including the last, and an aggregating model yields
    its final aggregates, not a partial changelog snapshot."""

    @pytest.fixture(scope="class")
    def models(self) -> dict[str, str]:
        return {
            f"{SOURCE}.sql": SOURCE_SQL,
            "det_window.sql": WINDOW_MODEL,
            "det_aggregate.sql": AGGREGATE_MODEL,
            "schema.yml": "unit_tests:"
            + unit_test_yml("windows", "det_window", WINDOW_GIVEN, WINDOW_EXPECT)
            + unit_test_yml("aggregates", "det_aggregate", AGGREGATE_GIVEN, AGGREGATE_EXPECT),
        }

    def test_windows_and_aggregates_are_complete(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", SOURCE])

        results = run_unit_tests()

        assert {r.node.name: r.status for r in results} == {
            "windows": "pass",
            "aggregates": "pass",
        }


UDF_NAME = "udf"
UDF_SOURCE = "det_udf_source"
UDF_SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
size STRING
"""
UDF_MODEL = f"""
{{{{ config(materialized='streaming_table') }}}}
select size, {{{{ function('{UDF_NAME}') }}}}(size, 'L') as is_smaller from {{{{ ref('{UDF_SOURCE}') }}}}
"""


@requires_global_key
class TestUnitTestOfAModelCallingAUdf(FunctionFixtures):
    """A UDF runs in the bounded streaming query a `streaming_table` unit test uses, which
    snapshot rejects. A UDF's start-up makes this test slow (about 45 s)."""

    NAME = "detudf"

    @pytest.fixture(scope="class")
    def functions(self) -> dict[str, str]:
        return {
            FUNCTION_FILE: function_sql(
                artifact_id=None, class_name=EXAMPLE_UDF_CLASS, language="python"
            ).replace("artifact_id=None", f"artifact_path={PACKAGE_FILE!r}")
        }

    @pytest.fixture(scope="class")
    def models(self) -> dict[str, str]:
        return {
            f"{UDF_SOURCE}.sql": UDF_SOURCE_SQL,
            "det_udf_model.sql": UDF_MODEL,
            "schema.yml": "unit_tests:"
            + unit_test_yml(
                "udf",
                "det_udf_model",
                "[{size: S}, {size: XL}]",
                "[{size: S, is_smaller: true}, {size: XL, is_smaller: false}]",
                source=UDF_SOURCE,
            ),
        }

    def test_udf_model_is_tested_in_streaming(self, project: TestProjInfo) -> None:
        write_package(project, "unit-test")
        # `build`, not `run`: `run` selects only models, so it would skip the function.
        run_dbt(["build", "--select", f"resource_type:function {UDF_SOURCE}"])

        results = run_unit_tests()

        assert [r.status for r in results] == ["pass"]


LITERAL_TABLE = "det_literal_table"
# The literal table's one real row, which is not LITERAL_GIVEN_ID.
LITERAL_TABLE_ID = 100
LITERAL_TABLE_SQL = f"""
{{{{ config(materialized='table') }}}}
select cast({LITERAL_TABLE_ID} as bigint) as id
"""
# The given row is the only one the test expects, but the model also reads the literal table's
# row, which isn't given: the test fails on it, rather than hanging on an unbounded read.
LITERAL_GIVEN_ID = 1
# The colour codes dbt's unit test diff is rendered with.
ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")


def reads_a_literal_table(relation_namespace: str) -> str:
    literal = f"`{{{{ target.database }}}}`.`{{{{ target.schema }}}}`.`{relation_namespace}{LITERAL_TABLE}`"
    return (
        "{{ config(materialized='streaming_table') }}\n"
        f"select id from {{{{ ref('{SOURCE}') }}}} union all select id from {literal}"
    )


class TestLiterallyNamedTableIsBounded(ConfluentFixtures):
    """A model that names a real table literally, not through `ref`, reads it for real. The
    statement property bounds it, so the test completes and fails on the real row."""

    @pytest.fixture(scope="class")
    def models(self, relation_namespace: str) -> dict[str, str]:
        return {
            f"{SOURCE}.sql": SOURCE_SQL,
            f"{LITERAL_TABLE}.sql": LITERAL_TABLE_SQL,
            "det_literal_model.sql": reads_a_literal_table(relation_namespace),
            "schema.yml": "unit_tests:"
            + unit_test_yml(
                "literal",
                "det_literal_model",
                f"[{{id: {LITERAL_GIVEN_ID}}}]",
                f"[{{id: {LITERAL_GIVEN_ID}}}]",
            ),
        }

    def test_fails_on_the_real_rows_instead_of_hanging(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", f"{SOURCE} {LITERAL_TABLE}"])

        (result,) = run_unit_tests(expect_pass=False)

        assert result.status == "fail"
        # The diff's only difference is the literal table's row, as an extra actual row.
        diff = ANSI_ESCAPE.sub("", result.message or "")
        assert f"+++,{LITERAL_TABLE_ID}" in diff, diff


UNBOUNDABLE_SOURCE = "det_unboundable"
# Unbounded: faker has no end, and the bound only covers Confluent-native tables.
UNBOUNDABLE_SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '1'}
) }}
id BIGINT
"""
TIME_LIMIT_SECS = 30


class TestTimeLimitErrors(ConfluentFixtures):
    """A model reading a table the bound doesn't cover (a faker table named literally) never
    completes: at the profile's time limit the statement is stopped and the test errors."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target: dict[str, Any]) -> dict[str, Any]:
        return {**dbt_profile_target, "test_statement_timeout_secs": TIME_LIMIT_SECS}

    @pytest.fixture(scope="class")
    def models(self, relation_namespace: str) -> dict[str, str]:
        literal = (
            f"`{{{{ target.database }}}}`.`{{{{ target.schema }}}}`."
            f"`{relation_namespace}{UNBOUNDABLE_SOURCE}`"
        )
        return {
            f"{SOURCE}.sql": SOURCE_SQL,
            f"{UNBOUNDABLE_SOURCE}.sql": UNBOUNDABLE_SOURCE_SQL,
            "det_unbounded_model.sql": (
                "{{ config(materialized='streaming_table') }}\n"
                f"select id from {{{{ ref('{SOURCE}') }}}} union all select id from {literal}"
            ),
            "schema.yml": "unit_tests:"
            + unit_test_yml("unbounded", "det_unbounded_model", "[{id: 1}]", "[{id: 1}]"),
        }

    def test_errors_naming_the_statement_and_the_setting_and_stops_it(
        self, project: TestProjInfo, relation_namespace: str
    ) -> None:
        run_dbt(["run", "--select", f"{SOURCE} {UNBOUNDABLE_SOURCE}"])

        (result,) = run_unit_tests(expect_pass=False)

        assert result.status == "error"
        message = result.message or ""
        assert "test_statement_timeout_secs" in message
        assert f"{TIME_LIMIT_SECS} s" in message
        statement_name = re.search(r"Test statement '([^']+)'", message)
        assert statement_name, message
        stopped = wait_for_terminal(project.adapter, statement_name.group(1))
        assert stopped.phase.name == "STOPPED"
        # The test query timed out, not a fixture INSERT: only it reads the unbounded table.
        assert f"{relation_namespace}{UNBOUNDABLE_SOURCE}" in stopped.spec["statement"]
