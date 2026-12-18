"""Tests for schema drift detection.

When a table already exists and --full-refresh is not set, the adapter should:
- Skip re-creation if the table matches the model definition
- Raise an error if there's column drift (name changes, additions, removals)
- Raise an error if there's WITH options drift
- Raise an error if there's distributed_by drift (added, removed, columns or
  bucket count changed)
- Allow skipping drift detection with on_schema_drift='ignore'

Scope note: the drift *detection logic* (columns added/removed/renamed/type,
WITH options, distribution columns/buckets, partitioning, collect-and-raise)
is exhaustively unit-tested in tests/unit/test_check_schema_drift.py, which
runs in milliseconds against hand-built query results. The functional tests
here exist only to prove the end-to-end wiring against a live Confluent
backend: that each materialization fires the drift check, that the drift
queries read real INFORMATION_SCHEMA output, and that the skip / error /
full-refresh / ignore behaviors hold. We therefore keep ONE representative
drift case per materialization rather than re-verifying every drift kind
through a (slow) live run — the kind-by-kind discrimination is the unit
tests' job.
"""

import re
import time
from collections import defaultdict

import pytest

from dbt.adapters.confluent.impl import ConfluentAdapter
from dbt.tests.util import run_dbt, set_model_file, write_file
from tests.flink_option_values import FLINK_REPORTED_VALUES
from tests.functional.adapter._helpers import (
    SubmittedStatement,
    assert_distribution_drift_error,
    assert_drift_error,
    assert_tables_absent,
    capture_submitted_statement_properties,
    get_result_by_name,
    relation,
    snapshot_query,
)
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

# -- Reading the drift check's statements from capture_submitted_statement_properties --

# The target of a CREATE TABLE, after dbt's optional leading query comment. The target is
# optional, so a CREATE TABLE whose target can't be read still matches and fails loudly in
# created_table_identifiers instead of being skipped. Known limits, none of which the adapter
# emits today: CREATE OR REPLACE TABLE, CREATE MATERIALIZED TABLE and a leading `--` comment
# don't match (so they're skipped), and CREATE TABLE AS SELECT reads as target `AS`.
_CREATE_TABLE_TARGET = re.compile(
    r"\s*(?:/\*.*?\*/\s*)?create\s+table\s+(?:if\s+not\s+exists\s+)?(?P<target>[^\s(]+)?",
    re.IGNORECASE | re.DOTALL,
)
# The model name in dbt's default query comment, e.g. "node_id": "model.proj.my_table".
_QUERY_COMMENT_MODEL = re.compile(r'"node_id":\s*"model\.[^".]+\.(?P<model>[^"]+)"')
# An INFORMATION_SCHEMA view a statement reads, e.g. INFORMATION_SCHEMA.`TABLES`.
_INFORMATION_SCHEMA_VIEW = re.compile(r"INFORMATION_SCHEMA\.`(?P<view>\w+)`")


def created_table_identifiers(submitted: list[SubmittedStatement]) -> set[str]:
    """The identifiers of the tables CREATEd by `submitted` (from
    capture_submitted_statement_properties), parsed from each statement's
    CREATE TABLE target rather than matched as a substring. Statements that
    aren't a CREATE TABLE are skipped.

    Raises:
        AssertionError: if a CREATE TABLE's target can't be parsed, so an
            assertion on the result can't pass by missing a table.
    """
    identifiers = set()
    for statement in submitted:
        match = _CREATE_TABLE_TARGET.match(statement["sql"])
        if not match:
            continue
        target = match.group("target")
        if target is None:
            raise AssertionError(f"Can't parse the CREATE TABLE target of: {statement['sql']}")
        identifiers.add(target.split(".")[-1].strip("`"))
    return identifiers


def drift_temp_tables_created(
    submitted: list[SubmittedStatement], adapter: ConfluentAdapter, *model_names: str
) -> set[str]:
    """The subset of `model_names` whose drift-check temp table was CREATEd."""
    created = created_table_identifiers(submitted)
    return {
        name
        for name in model_names
        if adapter.generate_schema_check_temp_name(physical_name(name)) in created
    }


def dry_run_models(submitted: list[SubmittedStatement]) -> set[str]:
    """The models whose drift check submitted a `sql.dry-run`, read from the
    node_id in dbt's query comment (the dry-run's own statement name is a
    UUID). A dry-run without a node_id is reported as "<no node_id>", so an
    assertion on the set fails loudly."""
    models = set()
    for statement in submitted:
        if not statement["is_dry_run"]:
            continue
        match = _QUERY_COMMENT_MODEL.search(statement["sql"])
        models.add(match.group("model") if match else "<no node_id>")
    return models


def information_schema_statements(submitted: list[SubmittedStatement], model: str) -> list[str]:
    """The SQL of every statement `model` submitted that reads an INFORMATION_SCHEMA view written
    as INFORMATION_SCHEMA.`VIEW` (uppercase, the form the adapter's own queries use), in submission
    order. A read written another way isn't counted. The model is read from the node_id in dbt's
    query comment. Counting them pins how many INFORMATION_SCHEMA round-trips each model costs."""
    statements = []
    for statement in submitted:
        sql = statement["sql"]
        match = _QUERY_COMMENT_MODEL.search(sql)
        if match and match.group("model") == model and _INFORMATION_SCHEMA_VIEW.search(sql):
            statements.append(sql)
    return statements


def drift_queries(submitted: list[SubmittedStatement], model: str) -> list[str]:
    """The SQL of `model`'s drift-check INFORMATION_SCHEMA queries (_get_drift_metadata and
    _get_drift_columns), in submission order. They're told apart from the model's other
    INFORMATION_SCHEMA reads by their `col_name` column, which no other adapter query uses."""
    return [
        sql for sql in information_schema_statements(submitted, model) if " AS col_name" in sql
    ]


def views_read(sql: str) -> list[str]:
    """The INFORMATION_SCHEMA views `sql` reads, sorted, each once."""
    return sorted(set(_INFORMATION_SCHEMA_VIEW.findall(sql)))


def _submitted(sql: str) -> SubmittedStatement:
    return {"name": "dbt-1", "sql": sql, "properties": {}, "is_dry_run": False}


def test_created_table_identifiers_reads_targets_and_skips_the_rest():
    """Offline: no Confluent connection."""
    submitted = [
        _submitted('/* {"node_id": "model.proj.a"} */\nCREATE TABLE `env`.`cluster`.`t1` AS ...'),
        _submitted("create table if not exists t2 (id INT)"),
        _submitted("DROP TABLE IF EXISTS `env`.`cluster`.`t3`"),
        _submitted("SELECT * FROM t4"),
    ]
    assert created_table_identifiers(submitted) == {"t1", "t2"}


def test_created_table_identifiers_rejects_an_unparseable_target():
    """Offline: a CREATE TABLE the regex can't read must fail, not be skipped."""
    with pytest.raises(AssertionError, match="Can't parse the CREATE TABLE target"):
        created_table_identifiers([_submitted("CREATE TABLE (id INT)")])


def test_drift_queries_picks_the_models_drift_queries():
    """Offline: no Confluent connection."""
    model_a = '/* {"node_id": "model.proj.a"} */\n'
    model_b = '/* {"node_id": "model.proj.b"} */\n'
    submitted = [
        _submitted(
            model_a + "SELECT 'TABLES' AS section, CAST(NULL AS STRING) AS col_name "
            "FROM INFORMATION_SCHEMA.`TABLES` UNION ALL SELECT 'TABLE_OPTIONS' AS section, "
            "CAST(NULL AS STRING) AS col_name FROM INFORMATION_SCHEMA.`TABLE_OPTIONS`"
        ),
        # Another model's drift query.
        _submitted(model_b + "SELECT COLUMN_NAME AS col_name FROM INFORMATION_SCHEMA.`COLUMNS`"),
        # Not INFORMATION_SCHEMA at all.
        _submitted(model_a + "DROP TABLE IF EXISTS `env`.`cluster`.`t`"),
        # get_relation_kind's read: INFORMATION_SCHEMA, but not a drift query.
        _submitted(model_a + "SELECT IS_MATERIALIZED FROM INFORMATION_SCHEMA.`TABLES`"),
        _submitted(
            model_a + "SELECT TABLE_NAME AS table_name, COLUMN_NAME AS col_name "
            "FROM INFORMATION_SCHEMA.`COLUMNS` UNION ALL SELECT TABLE_NAME AS table_name, "
            "COLUMN_NAME AS col_name FROM INFORMATION_SCHEMA.`COLUMNS`"
        ),
    ]
    assert len(information_schema_statements(submitted, "a")) == 3
    assert [views_read(sql) for sql in drift_queries(submitted, "a")] == [
        ["TABLES", "TABLE_OPTIONS"],
        ["COLUMNS"],
    ]


# -- Shared faker source feeding the table / streaming_table models --
#
# Intentionally UNBOUNDED (no `number-of-rows`). The streaming_table that reads
# from this source is recoverable: on a re-run, decide_action classifies its
# long-running INSERT and restarts it if the statement is missing or terminal.
# A bounded faker source makes that INSERT *complete* (reach a terminal phase),
# which would turn a no-change second run into a restart and break
# TestSchemaDriftDetection.test_second_run_skips. Keeping the source unbounded
# keeps the INSERT RUNNING/healthy across re-runs, matching production, so the
# second run skips. ConfluentFixtures' class_clean_up deletes every
# statement by label, so an unbounded source leaks no compute.
SOURCE_FOR_DRIFT = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={
        'rows-per-second': '1',
    }
) }}
`order_id` BIGINT,
`price` DECIMAL(10, 2),
`order_time` TIMESTAMP(3),
WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND,
PRIMARY KEY(`order_id`) NOT ENFORCED
"""

# -- Table (CTAS) models --

TABLE_MODEL = """
{{ config(materialized='table') }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

TABLE_MODEL_EXTRA_COLUMN = """
{{ config(materialized='table') }}
select order_id, price, order_time, order_id as duplicate_col from {{ ref('source_for_drift') }}
"""

# The column the *_REMOVED / *_DROPPED fixtures below leave out, and that the drift error names.
DROPPED_COLUMN = "order_time"
COLUMN_REMOVED_MESSAGE = f"column removed: '{DROPPED_COLUMN}'"


def without(text: str, fragment: str) -> str:
    """text with fragment removed, which must be there."""
    assert fragment in text, f"{fragment!r} not found"
    return text.replace(fragment, "")


TABLE_MODEL_COLUMN_REMOVED = without(TABLE_MODEL, f", {DROPPED_COLUMN}")

# -- Streaming table models --

STREAMING_TABLE_MODEL = """
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert'},
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

STREAMING_TABLE_MODELS_YML = """
models:
  - name: my_streaming_table
    columns:
      - name: order_id
        data_type: bigint
        constraints:
          - type: not_null
          - type: primary_key
            expression: "not enforced"
      - name: price
        data_type: decimal(10,2)
      - name: order_time
        data_type: timestamp(3)
"""

# The yml no longer declares the dropped column, though the SELECT still returns it and the table
# has it.
STREAMING_TABLE_MODELS_YML_COLUMN_DROPPED = without(
    STREAMING_TABLE_MODELS_YML,
    f"      - name: {DROPPED_COLUMN}\n        data_type: timestamp(3)\n",
)

# -- Streaming source models --

STREAMING_SOURCE_MODEL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={
        'rows-per-second': '1',
        'number-of-rows': '100',
    }
) }}
`id` BIGINT,
`value` STRING
"""

STREAMING_SOURCE_MODEL_EXTRA_COLUMN = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={
        'rows-per-second': '1',
        'number-of-rows': '100',
    }
) }}
`id` BIGINT,
`value` STRING,
`extra_column` STRING
"""


# ---------------------------------------------------------------------------
# Drift detection wiring — one shared setup across all three materializations
# ---------------------------------------------------------------------------


class TestSchemaDriftDetection(ConfluentFixtures):
    """End-to-end drift wiring for table, streaming_table and streaming_source.

    All three materializations are created once in a single class-scoped
    full-refresh, then each drift-error test mutates one model file and runs
    again. A drift error does not recreate the table, so the backend stays at
    its baseline and the tests are independent of one another (each also resets
    its model file in a finally for clean failure output).

    Per-kind discrimination (renamed/removed/type/options) is covered by the
    unit tests; here a single added-column drift per materialization proves the
    check is wired and reaches check_schema_drift through the live
    INFORMATION_SCHEMA queries.
    """

    # Every model in this project runs a drift check on a non-full-refresh run.
    # Only the streaming_source models create a temp table (the SELECT models
    # dry-run instead); any temp table must be gone afterward (dropped by
    # post_model_hook).
    DRIFT_CHECKED_MODELS = ("source_for_drift", "my_table", "my_streaming_table", "my_source")

    def _drift_temp_tables(self, project):
        return [
            project.adapter.generate_schema_check_temp_name(physical_name(name))
            for name in self.DRIFT_CHECKED_MODELS
        ]

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
            "seeds": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "my_table.sql": TABLE_MODEL,
            "my_streaming_table.sql": STREAMING_TABLE_MODEL,
            "my_source.sql": STREAMING_SOURCE_MODEL,
            "models.yml": STREAMING_TABLE_MODELS_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_second_run_skips(self, project, monkeypatch):
        """A second run with no changes must skip every model, not drift.

        This is the shared no-drift path for all three materializations. It
        also pins that the SELECT models resolve their expected columns by
        dry-run and create no temp table.
        """
        submitted = capture_submitted_statement_properties(monkeypatch)
        results = run_dbt(["run"])
        assert len(results) == 4
        for r in results:
            assert r.message == "SKIP", f"{r.node.name} was not skipped (message: {r.message})"
        assert dry_run_models(submitted) == {"my_table", "my_streaming_table"}
        assert drift_temp_tables_created(
            submitted, project.adapter, *self.DRIFT_CHECKED_MODELS
        ) == {"source_for_drift", "my_source"}
        # The SELECT models read only the metadata; the streaming_source models read it, then
        # read full COLUMNS after creating their temp table.
        for model in ("my_table", "my_streaming_table"):
            assert [views_read(sql) for sql in drift_queries(submitted, model)] == [
                ["TABLES", "TABLE_OPTIONS"]
            ], model
        for model in ("source_for_drift", "my_source"):
            assert [views_read(sql) for sql in drift_queries(submitted, model)] == [
                ["TABLES", "TABLE_OPTIONS"],
                ["COLUMNS"],
            ], model
        # INFORMATION_SCHEMA round-trips per model: the drift queries, plus, for a temp table,
        # drop_relation's IS_MATERIALIZED lookup when post_model_hook drops it.
        expected_reads = {
            "my_table": 1,
            "my_streaming_table": 1,
            "source_for_drift": 3,
            "my_source": 3,
        }
        assert {
            model: len(information_schema_statements(submitted, model)) for model in expected_reads
        } == expected_reads
        # The streaming_source temp tables are dropped by post_model_hook, not
        # inline — prove the happy-path cleanup wiring.
        assert_tables_absent(project, *self._drift_temp_tables(project))

    def test_empty_run_skips_existing_streaming_table(self, project, monkeypatch):
        """`dbt run --empty` wraps each ref in a `where false limit 0` subquery;
        the dry-run's columns, and so the SKIP, must not change."""
        submitted = capture_submitted_statement_properties(monkeypatch)
        results = run_dbt(["run", "--empty", "--select", "my_streaming_table"])
        assert [r.message for r in results] == ["SKIP"]
        assert dry_run_models(submitted) == {"my_streaming_table"}
        assert not drift_temp_tables_created(submitted, project.adapter, "my_streaming_table")

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    # (Added column: table and streaming_source SELECTs. Yml-built streaming_table: a column
    # dropped from the yml. Removed SELECT column: test_removed_select_column_drift_detected.)
    def test_column_drift_detected(self, project):
        """Every materialization drifted at once, asserted in a single run.

        A `dbt run` drift-checks *every* model in the project (each pays two dry-runs or a
        temp-table create, plus its INFORMATION_SCHEMA queries), so the per-run cost is paid
        whether one model drifts or all three. We therefore mutate all three and assert each
        raises, rather than spending three separate runs for no extra coverage — the per-kind
        detection logic is unit-tested.
        """
        set_model_file(project, relation(project, "my_table"), TABLE_MODEL_EXTRA_COLUMN)
        # The streaming_table is built from its yml, so its drift is a yml change.
        write_file(
            STREAMING_TABLE_MODELS_YML_COLUMN_DROPPED, project.project_root, "models", "models.yml"
        )
        set_model_file(
            project, relation(project, "my_source"), STREAMING_SOURCE_MODEL_EXTRA_COLUMN
        )
        try:
            result = run_dbt(["run"], expect_pass=False)
            assert_drift_error(result, "my_table")
            assert_drift_error(result, "my_streaming_table")
            assert_drift_error(result, "my_source")
            # The drift error raised mid-materialization, after the temp table
            # was created — exactly the failure window post_model_hook exists
            # for. Prove the cleanup-on-failure wiring.
            assert_tables_absent(project, *self._drift_temp_tables(project))
        finally:
            set_model_file(project, relation(project, "my_table"), TABLE_MODEL)
            write_file(STREAMING_TABLE_MODELS_YML, project.project_root, "models", "models.yml")
            set_model_file(project, relation(project, "my_source"), STREAMING_SOURCE_MODEL)

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    def test_removed_select_column_drift_detected(self, project):
        """my_table's SELECT drops DROPPED_COLUMN, which the table still has."""
        set_model_file(project, relation(project, "my_table"), TABLE_MODEL_COLUMN_REMOVED)
        try:
            result = run_dbt(["run"], expect_pass=False)
            assert_drift_error(result, "my_table")
            assert COLUMN_REMOVED_MESSAGE in get_result_by_name(result, "my_table").message
        finally:
            set_model_file(project, relation(project, "my_table"), TABLE_MODEL)


class TestTableFullRefreshFixesDrift(ConfluentFixtures):
    """After detecting drift, --full-refresh should succeed.

    Separated because --full-refresh recreates the table with a different
    schema, which would invalidate the shared-setup drift tests above.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
            "seeds": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "my_table.sql": TABLE_MODEL,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_full_refresh_fixes_drift(self, project):
        """After detecting drift, --full-refresh should succeed."""
        set_model_file(project, relation(project, "my_table"), TABLE_MODEL_EXTRA_COLUMN)
        result = run_dbt(["run", "--full-refresh"])
        assert len(result) == 2
        for r in result:
            assert r.status.name == "Success", f"{r.node.name} failed: {r.status}"


# ---------------------------------------------------------------------------
# on_schema_drift='ignore' tests
# ---------------------------------------------------------------------------

TABLE_MODEL_IGNORE_DRIFT = """
{{ config(
    materialized='table',
    on_schema_drift='ignore'
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

TABLE_MODEL_IGNORE_DRIFT_CHANGED = """
{{ config(
    materialized='table',
    on_schema_drift='ignore'
) }}
select order_id, price from {{ ref('source_for_drift') }}
"""


class TestIgnoreSchemaDrift(ConfluentFixtures):
    """When on_schema_drift='ignore', drift should not be detected or cause errors.

    Tested on the cheap CTAS table only: on_schema_drift='ignore' short-circuits
    decide_action *before* any drift check runs (helpers.sql), so the
    behavior is identical for every materialization and the drift kind (columns
    vs options) is irrelevant — the check never fires. No need to pay for a
    live streaming_table to re-prove the same branch.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "my_table.sql": TABLE_MODEL_IGNORE_DRIFT,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_table_with_column_drift_ignored(self, project):
        """With on_schema_drift='ignore', column drift should not cause an error."""
        set_model_file(project, relation(project, "my_table"), TABLE_MODEL_IGNORE_DRIFT_CHANGED)
        result = run_dbt(["run"])
        # All models should succeed (skip)
        assert len(result) == 2  # source + my_table
        for r in result:
            assert r.status.name == "Success"
        # my_table should have been skipped
        my_table_result = get_result_by_name(result, "my_table")
        assert my_table_result.message == "SKIP"


# -- streaming_table restart under on_schema_drift='ignore' --

STREAMING_TABLE_MODEL_IGNORE = """
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert'},
    on_schema_drift='ignore',
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""


class TestStreamingRestartUnderIgnore(ConfluentFixtures):
    """on_schema_drift='ignore' suppresses *benign* drift, not load-bearing
    column drift on the restart path.

    The skip path (healthy statement) short-circuits before any drift check, so 'ignore' is total
    there — that's covered by TestIgnoreSchemaDrift on the cheap CTAS table. But streaming_table is
    recoverable: when its INSERT is missing or terminal, the materialization re-submits the INSERT
    against the *existing* table. If the model's columns have actually drifted, that INSERT, which
    names the yml columns, would either fail at Flink with a cryptic "Unknown target column" error
    or write NULL into a table column the model no longer selects, without an error. So the restart
    path runs a columns-only drift check even under 'ignore' and surfaces a clear dbt drift error.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "my_streaming_table.sql": STREAMING_TABLE_MODEL_IGNORE,
            "models.yml": STREAMING_TABLE_MODELS_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def first_run(self, project):
        # Build the table and its live INSERT once; class_clean_up tears down.
        run_dbt(["run", "--full-refresh"])
        yield

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    # (Removed column, on the restart path that runs even under on_schema_drift='ignore'.)
    def test_restart_under_ignore_raises_on_column_drift(self, project, dbt_profile_data):
        """Regression: missing INSERT + drifted columns under 'ignore' must surface a drift error
        before the INSERT is re-submitted."""
        # Force the missing-statement state deterministically so decide_action
        # takes the restart branch on the next run.
        label = dbt_profile_data["test"]["outputs"]["default"]["statement_label"]
        with project.adapter.connection_named("force_missing"):
            conn = project.adapter.connections.get_thread_connection()
            for stmt in conn.handle.list_statements(label=label):
                project.adapter.delete_statement(stmt.name)

        write_file(
            STREAMING_TABLE_MODELS_YML_COLUMN_DROPPED, project.project_root, "models", "models.yml"
        )
        try:
            result = run_dbt(["run"], expect_pass=False)
            assert_drift_error(result, "my_streaming_table")
            message = get_result_by_name(result, "my_streaming_table").message
            assert COLUMN_REMOVED_MESSAGE in message
        finally:
            write_file(STREAMING_TABLE_MODELS_YML, project.project_root, "models", "models.yml")


class TestInvalidOnSchemaChange(ConfluentFixtures):
    """Invalid on_schema_drift values should raise a clear error."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "my_table.sql": """
{{ config(
    materialized='table',
    on_schema_drift='append_new_columns'
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
""",
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_invalid_on_schema_drift_value(self, project):
        """Invalid on_schema_drift value should raise an error."""
        result = run_dbt(["run"], expect_pass=False)
        my_table_result = get_result_by_name(result, "my_table")
        assert my_table_result is not None
        assert my_table_result.status.name == "Error"
        assert "Invalid value for on_schema_drift" in my_table_result.message
        assert "append_new_columns" in my_table_result.message
        assert "Expected 'ignore' or 'fail'" in my_table_result.message


# ---------------------------------------------------------------------------
# distributed_by drift — one shared setup across all three materializations
# ---------------------------------------------------------------------------

# -- table (CTAS) --
DIST_CTAS_BASELINE = """
{{ config(
    materialized='table',
    distributed_by={'columns': ['order_id'], 'buckets': 4},
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

DIST_CTAS_DIFFERENT_COLUMN = """
{{ config(
    materialized='table',
    distributed_by={'columns': ['price'], 'buckets': 4},
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

# -- streaming_source --
DIST_SOURCE_BASELINE = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={
        'rows-per-second': '1',
        'number-of-rows': '100',
        'changelog.mode': 'append',
    },
    distributed_by={'columns': ['order_id'], 'buckets': 3},
) }}
order_id BIGINT NOT NULL,
price DECIMAL(10, 2),
order_time TIMESTAMP(3),
WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
"""

DIST_SOURCE_DIFFERENT_COLUMN = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={
        'rows-per-second': '1',
        'number-of-rows': '100',
        'changelog.mode': 'append',
    },
    distributed_by={'columns': ['price'], 'buckets': 3},
) }}
order_id BIGINT NOT NULL,
price DECIMAL(10, 2),
order_time TIMESTAMP(3),
WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
"""


class TestDistributedBySchemaDrift(ConfluentFixtures):
    """End-to-end `distributed_by` drift wiring on the table (CTAS) and
    streaming_source materializations.

    One class-scoped full-refresh creates a distributed baseline for each; the
    drift test then mutates both distribution column lists and asserts the
    check fires. streaming_table is intentionally omitted here: its drift path
    is identical to the CTAS table's (both are `has_select_query=true`), and a
    live streaming_table costs ~2 min of compute-pool provisioning per setup —
    its end-to-end drift wiring is proven once in TestSchemaDriftDetection.

    A passing test_second_run_skips implicitly proves the DISTRIBUTED BY clause
    rendered correctly — otherwise the unchanged second run would itself drift.
    The column-vs-bucket discrimination (and the detection logic generally) is
    covered by the unit tests, so one changed-column case is enough here.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
            "seeds": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "dist_drift_ctas.sql": DIST_CTAS_BASELINE,
            "dist_drift_source.sql": DIST_SOURCE_BASELINE,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_second_run_skips(self, project, monkeypatch):
        """Re-running with the same distribution must skip cleanly for both
        materializations — also proves both DISTRIBUTED BY clauses rendered.
        With distributed_by set, the metadata query also reads the distribution
        columns, and only those."""
        submitted = capture_submitted_statement_properties(monkeypatch)
        results = run_dbt(["run"])
        assert len(results) == 3
        for r in results:
            assert r.message == "SKIP", f"{r.node.name} was not skipped (message: {r.message})"
        (ctas_metadata,) = drift_queries(submitted, "dist_drift_ctas")
        source_metadata, source_columns = drift_queries(submitted, "dist_drift_source")
        for metadata in (ctas_metadata, source_metadata):
            assert views_read(metadata) == ["COLUMNS", "TABLES", "TABLE_OPTIONS"]
            assert "DISTRIBUTION_ORDINAL_POSITION IS NOT NULL" in metadata
        assert views_read(source_columns) == ["COLUMNS"]
        # The distribution columns ride in the metadata query, so distributed_by adds no
        # round-trip.
        expected_reads = {"dist_drift_ctas": 1, "dist_drift_source": 3, "source_for_drift": 3}
        assert {
            model: len(information_schema_statements(submitted, model)) for model in expected_reads
        } == expected_reads

    def test_distribution_drift_detected(self, project):
        """Both materializations' distribution drifted at once, in a single run
        (see TestSchemaDriftDetection.test_column_drift_detected for why one run
        rather than two)."""
        set_model_file(project, relation(project, "dist_drift_ctas"), DIST_CTAS_DIFFERENT_COLUMN)
        set_model_file(
            project, relation(project, "dist_drift_source"), DIST_SOURCE_DIFFERENT_COLUMN
        )
        try:
            result = run_dbt(["run"], expect_pass=False)
            assert_distribution_drift_error(result, "dist_drift_ctas")
            assert_distribution_drift_error(result, "dist_drift_source")
        finally:
            set_model_file(project, relation(project, "dist_drift_ctas"), DIST_CTAS_BASELINE)
            set_model_file(project, relation(project, "dist_drift_source"), DIST_SOURCE_BASELINE)


# -- Intentional gap: auto-assigned distribution does not trigger drift --

NO_DIST_BUT_PK_MODEL = """
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert'},
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

NO_DIST_BUT_PK_MODELS_YML = """
models:
  - name: no_dist_but_pk_table
    columns:
      - name: order_id
        data_type: bigint
        constraints:
          - type: not_null
          - type: primary_key
            expression: "not enforced"
      - name: price
        data_type: decimal(10,2)
      - name: order_time
        data_type: timestamp(3)
"""


class TestDistributedByDefaultIsNotChecked(ConfluentFixtures):
    """Locks in the documented intentional gap: when the user does NOT set
    `distributed_by`, the adapter must NOT compare against the distribution
    Confluent auto-assigned (typically derived from the primary key). Otherwise
    every existing PK-bearing model would falsely fire drift on every re-run.

    Setup creates a streaming_table with a PK (so Confluent auto-distributes
    by `order_id`) but no `distributed_by` config. A second run must skip.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {
            "models": {"+schema": unique_schema},
            "seeds": {"+schema": unique_schema},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "no_dist_but_pk_table.sql": NO_DIST_BUT_PK_MODEL,
            "models.yml": NO_DIST_BUT_PK_MODELS_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_auto_assigned_distribution_does_not_drift(self, project):
        results = run_dbt(["run"])
        assert len(results) == 2
        for r in results:
            assert r.message == "SKIP", (
                f"{r.node.name} unexpectedly fired drift on auto-assigned distribution: "
                f"{r.message}"
            )


# ---------------------------------------------------------------------------
# The dry-run pair against real tables
# ---------------------------------------------------------------------------

# Shapes whose query type differs from the stored type only in what the drift check ignores:
# an unchanged re-run must SKIP on the dry-run path. The literals and casts are NOT NULL in the
# query (top-level, ignored). The string MAP keys (CHAR(1), VARCHAR(5), and a nullable CHAR(1)
# from nullif) are all stored as VARCHAR(2147483647) NOT NULL, which they fit in (dry_run_types);
# the INT key keeps its type.
DRY_RUN_TYPES_MODEL = """
{{ config(materialized='table') }}
select
  cast(1 as bigint) as id,
  cast(12.5 as decimal(10, 2)) * 2 as price_x2,
  'abc' as char_literal,
  cast(1 as tinyint) as tiny,
  x'0102' as bin,
  cast(time '12:00:00.123' as time(3)) as t3,
  cast(timestamp '2024-01-01 00:00:00' as timestamp(0)) as ts0,
  cast(null as timestamp_ltz(3)) as ts_ltz,
  array[1, 2] as int_array,
  array['a', 'b'] as char_array,
  map[cast('a' as string), 1] as string_keyed_map,
  map['a', 1] as char_keyed_map,
  map[cast('a' as varchar(5)), 1] as varchar5_keyed_map,
  map[nullif('a', 'b'), 1] as nullable_char_keyed_map,
  map[1, cast('v' as string)] as int_keyed_map,
  cast(row(1, 'b') as row<`a` int, `b` string>) as named_row
"""

# A CTE: the dry-run takes the SELECT as written, with no wrapper.
DRY_RUN_CTE_MODEL = """
{{ config(materialized='table') }}
with base as (
  select cast(1 as bigint) as id, cast(12.5 as decimal(10, 2)) as price
)
select id, price * 2 as price_x2 from base
"""

# No SELECT a table accepts makes the dry-runs decline (every query has a result schema, and a
# CTAS rejects duplicate column names), so the test forces the fallback for this model (see
# _decline_forced_fallback).
FORCED_FALLBACK_MODEL = """
{{ config(materialized='table') }}
select cast(1 as bigint) as id, cast(1 as smallint) as small
"""

_ORIGINAL_GET_COLUMNS_FROM_DRY_RUN = ConfluentAdapter.get_columns_from_dry_run


def _decline_forced_fallback(self, relation, *args, **kwargs):
    """Resolve as usual, both dry-runs included, then decline forced_fallback's columns, the
    way a dry-run with no result schema would."""
    columns = _ORIGINAL_GET_COLUMNS_FROM_DRY_RUN(self, relation, *args, **kwargs)
    return None if relation.identifier == physical_name("forced_fallback") else columns


class TestDryRunTypesDoNotFalselyDrift(ConfluentFixtures):
    """An unchanged re-run must SKIP on both the dry-run path (NOT NULL, nested types, MAP
    keys, precision-changing expressions, a CTE) and the fallback path (forced)."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "dry_run_types.sql": DRY_RUN_TYPES_MODEL,
            "dry_run_cte.sql": DRY_RUN_CTE_MODEL,
            "forced_fallback.sql": FORCED_FALLBACK_MODEL,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_unchanged_rerun_skips_on_both_paths(self, project, monkeypatch):
        monkeypatch.setattr(ConfluentAdapter, "get_columns_from_dry_run", _decline_forced_fallback)
        submitted = capture_submitted_statement_properties(monkeypatch)
        results = run_dbt(["run"])
        assert len(results) == 3
        for r in results:
            assert r.message == "SKIP", f"{r.node.name} was not skipped (message: {r.message})"
        # Every model dry-ran (a unit test pins both dry-runs); forced_fallback's columns were
        # then declined, so only it fell back to a temp table.
        assert dry_run_models(submitted) == {"dry_run_types", "dry_run_cte", "forced_fallback"}
        assert drift_temp_tables_created(
            submitted, project.adapter, "dry_run_types", "dry_run_cte", "forced_fallback"
        ) == {"forced_fallback"}
        # The forced fallback reads the metadata once, before the dry-runs, then only COLUMNS
        # after its temp table.
        assert [views_read(sql) for sql in drift_queries(submitted, "forced_fallback")] == [
            ["TABLES", "TABLE_OPTIONS"],
            ["COLUMNS"],
        ]
        expected_reads = {"dry_run_types": 1, "dry_run_cte": 1, "forced_fallback": 3}
        assert {
            model: len(information_schema_statements(submitted, model)) for model in expected_reads
        } == expected_reads
        assert_tables_absent(
            project,
            project.adapter.generate_schema_check_temp_name(physical_name("forced_fallback")),
        )


# -- A streaming_table built from yml columns --

YML_STREAMING_TABLE_MODEL = """
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert'},
) }}
select
  order_id,
  price,
  cast(1 as int) as qty,
  cast(price as decimal(12, 2)) as amount
from {{ ref('source_for_drift') }}
"""

# amount now differs from the yml type the table was created with.
YML_STREAMING_TABLE_MODEL_DRIFTED = """
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert'},
) }}
select
  order_id,
  price,
  cast(1 as int) as qty,
  cast(price as decimal(10, 2)) as amount
from {{ ref('source_for_drift') }}
"""

YML_STREAMING_TABLE_YML = """
models:
  - name: yml_streaming_table
    columns:
      - name: order_id
        data_type: bigint
        constraints:
          - type: not_null
          - type: primary_key
            expression: "not enforced"
      - name: price
        data_type: decimal(10,2)
        constraints:
          - type: not_null
      - name: qty
        data_type: int
      - name: amount
        data_type: decimal(12,2)
"""


class TestYmlStreamingTableNullabilityAndTypes(ConfluentFixtures):
    """A streaming_table whose DDL comes from yml columns: the table's top-level nullability
    differs from the SELECT's (price is nullable in the source but not_null in yml; qty is NOT
    NULL in the query but nullable in yml), which must not drift. A SELECT type that differs
    from the yml type must drift. No nested NOT NULL here: dbt-confluent rejects NOT NULL
    anywhere in a yml data_type (validate_column_data_types), so TestNestedNullabilityDrifts
    covers it with a table model."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "yml_streaming_table.sql": YML_STREAMING_TABLE_MODEL,
            "models.yml": YML_STREAMING_TABLE_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_top_level_nullability_does_not_drift(self, project, monkeypatch):
        submitted = capture_submitted_statement_properties(monkeypatch)
        results = run_dbt(["run"])
        assert len(results) == 2
        for r in results:
            assert r.message == "SKIP", f"{r.node.name} was not skipped (message: {r.message})"
        assert dry_run_models(submitted) == {"yml_streaming_table"}
        assert not drift_temp_tables_created(submitted, project.adapter, "yml_streaming_table")

    # DBT-43 requirement: For a yml-built table, an unchanged model re-runs clean even when the
    # SELECT's length, precision or nested nullability differs from the yml's.
    # (The SELECT's type changes behind an unchanged yml type: not schema drift. The rest of
    # the requirement is in test_yml_declared_type_drift.py.)
    def test_select_type_change_is_not_schema_drift(self, project):
        """The table stores the yml's types, so a SELECT type change behind an unchanged yml type
        isn't schema drift (DBT-43). The running INSERT's SQL did change, so SQL logic drift
        reports it instead. A yml-only type change is schema drift:
        test_yml_declared_type_drift.py."""
        set_model_file(
            project,
            relation(project, "yml_streaming_table"),
            YML_STREAMING_TABLE_MODEL_DRIFTED,
        )
        try:
            results = run_dbt(["run"], expect_pass=False)
            result = get_result_by_name(results, "yml_streaming_table")
            assert result.status.name == "Error"
            assert "SQL logic drift detected" in result.message
            assert "schema drift detected" not in result.message.lower()
        finally:
            set_model_file(
                project, relation(project, "yml_streaming_table"), YML_STREAMING_TABLE_MODEL
            )


# -- A Protobuf streaming_table with a string MAP key --

PROTOBUF_MAP_KEY_MODEL = """
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert', 'value.format': 'proto-registry'},
) }}
select
  order_id,
  cast(map[cast(cast(order_id as string) as varchar(5)), 1] as map<varchar(5), int>) as m
from {{ ref('source_for_drift') }}
"""

PROTOBUF_MAP_KEY_YML_TYPE = "map<varchar(5), int>"
# The yml's key is now longer than the one the table stores.
PROTOBUF_MAP_KEY_YML_TYPE_DRIFTED = "map<varchar(10), int>"

PROTOBUF_MAP_KEY_YML_TEMPLATE = """
models:
  - name: protobuf_map_key
    columns:
      - name: order_id
        data_type: bigint
        constraints:
          - type: not_null
          - type: primary_key
            expression: "not enforced"
      - name: m
        data_type: {m_type}
"""
PROTOBUF_MAP_KEY_YML = PROTOBUF_MAP_KEY_YML_TEMPLATE.format(m_type=PROTOBUF_MAP_KEY_YML_TYPE)


class TestProtobufMapKey(ConfluentFixtures):
    """A Protobuf table keeps the declared MAP key type instead of storing it as
    VARCHAR(2147483647) NOT NULL. An unchanged re-run must not drift, and a key that no longer fits
    in the table's must."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "protobuf_map_key.sql": PROTOBUF_MAP_KEY_MODEL,
            "models.yml": PROTOBUF_MAP_KEY_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_unchanged_rerun_does_not_drift(self, project):
        results = run_dbt(["run"])
        message = get_result_by_name(results, "protobuf_map_key").message
        assert message == "SKIP", f"protobuf_map_key was not skipped (message: {message})"

    # DBT-43 requirement: A yml-only data_type change is reported as drift, naming the new yml type
    # as expected.
    def test_longer_key_drifts(self, project):
        """Only the yml's key type changes, since the table stores the yml's types, not the
        SELECT's."""
        write_file(
            PROTOBUF_MAP_KEY_YML_TEMPLATE.format(m_type=PROTOBUF_MAP_KEY_YML_TYPE_DRIFTED),
            project.project_root,
            "models",
            "models.yml",
        )
        try:
            results = run_dbt(["run"], expect_pass=False)
            assert_drift_error(results, "protobuf_map_key")
            message = get_result_by_name(results, "protobuf_map_key").message
            assert (
                "column type: 'm' existing='MAP<VARCHAR(5), INT>', "
                "expected='MAP<VARCHAR(10), INT>'"
            ) in message
            assert "'order_id'" not in message
        finally:
            write_file(PROTOBUF_MAP_KEY_YML, project.project_root, "models", "models.yml")


# -- WITH option values Flink reports in its own form --

OPTION_VALUES_MODEL = """
{{ config(
    materialized='streaming_table',
    with={
        'changelog.mode': 'upsert',
        'kafka.retention.time': '7 days',
        'kafka.retention.size': '1024 mb',
        'kafka.message-timestamp-type': 'LOG-APPEND-TIME',
    },
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

OPTION_VALUES_MODEL_CHANGED = """
{{ config(
    materialized='streaming_table',
    with={
        'changelog.mode': 'upsert',
        'kafka.retention.time': '8 days',
        'kafka.retention.size': '1024 mb',
        'kafka.message-timestamp-type': 'LOG-APPEND-TIME',
    },
) }}
select order_id, price, order_time from {{ ref('source_for_drift') }}
"""

OPTION_VALUES_YML = """
models:
  - name: option_values
    columns:
      - name: order_id
        data_type: bigint
        constraints:
          - type: not_null
          - type: primary_key
            expression: "not enforced"
      - name: price
        data_type: decimal(10,2)
      - name: order_time
        data_type: timestamp(3)
"""


class TestOptionValuesDoNotFalselyDrift(ConfluentFixtures):
    """Flink reports some WITH option values in its own form: '7 days' as '7 d', '1024 mb' as
    '1 gb', 'LOG-APPEND-TIME' as 'log-append-time'. An unchanged re-run must not drift, and a
    real change must."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_for_drift.sql": SOURCE_FOR_DRIFT,
            "option_values.sql": OPTION_VALUES_MODEL,
            "models.yml": OPTION_VALUES_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_unchanged_rerun_does_not_drift(self, project):
        results = run_dbt(["run"])
        message = get_result_by_name(results, "option_values").message
        assert message == "SKIP", f"option_values was not skipped (message: {message})"

    def test_changed_value_drifts(self, project):
        set_model_file(project, relation(project, "option_values"), OPTION_VALUES_MODEL_CHANGED)
        try:
            results = run_dbt(["run"], expect_pass=False)
            assert_drift_error(results, "option_values")
            message = get_result_by_name(results, "option_values").message
            assert "option: 'kafka.retention.time' existing='7 d', expected='8 days'" in message
            assert "'kafka.retention.size'" not in message
            assert "'kafka.message-timestamp-type'" not in message
        finally:
            set_model_file(project, relation(project, "option_values"), OPTION_VALUES_MODEL)


class TestFlinkReportsOptionValuesAsListed(ConfluentFixtures):
    """The option_values unit tests check option_values_match against how Flink reports each value
    in tests/flink_option_values.py. This creates tables with all of them and checks Flink still
    reports them that way, so a change in Flink fails here instead of as false drift in a user's
    run."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {}

    def test_reported_values_match_list(self, project, unique_schema):
        by_option = defaultdict(list)
        for option, written, reported in FLINK_REPORTED_VALUES:
            by_option[option].append((written, reported))
        table_count = max(len(entries) for entries in by_option.values())
        tables = [
            {option: entries[i] for option, entries in by_option.items() if i < len(entries)}
            for i in range(table_count)
        ]
        catalog = project.adapter.config.credentials.database
        names = [physical_name(f"flink_values_{i}") for i in range(table_count)]
        try:
            for name, options in zip(names, tables, strict=True):
                option_pairs = []
                for key, (value, _) in options.items():
                    escaped_key = project.adapter.escape_string_literal(key)
                    escaped_value = project.adapter.escape_string_literal(value)
                    option_pairs.append(f"'{escaped_key}' = '{escaped_value}'")
                options_clause = ", ".join(option_pairs)
                create_sql = f"CREATE TABLE `{name}` (id INT, v STRING) WITH ({options_clause})"
                project.run_sql(create_sql)
            queries = [
                "SELECT TABLE_NAME, OPTION_KEY, OPTION_VALUE "
                "FROM INFORMATION_SCHEMA.`TABLE_OPTIONS` "
                f"WHERE TABLE_CATALOG_ID = '{catalog}' "
                f"AND TABLE_SCHEMA = '{unique_schema}' "
                f"AND TABLE_NAME = '{name}'"
                for name in names
            ]
            query = " UNION ALL ".join(queries)
            # SNAPSHOT runs the read to completion (project.run_sql's streaming fetch can return a
            # partial result), and polling gives INFORMATION_SCHEMA time to catch up with the
            # CREATEs: stop once every option this test set is reported, or after timeout seconds.
            expected_keys = {
                (name, option)
                for name, options in zip(names, tables, strict=True)
                for option in options
            }
            timeout = 60
            deadline = time.monotonic() + timeout
            while True:
                rows = snapshot_query(project, query, fetch="all")
                actual = {(str(row[0]), str(row[1])): str(row[2]) for row in rows}
                if expected_keys <= actual.keys() or time.monotonic() >= deadline:
                    break
                time.sleep(2)
            tables_with_rows = {name for name, _ in actual.keys()}
            mismatches = []
            for name in names:
                if name not in tables_with_rows:
                    mismatches.append(
                        f"no TABLE_OPTIONS rows for {name} after {timeout} s "
                        "(INFORMATION_SCHEMA may not have caught up yet)"
                    )
            for name, options in zip(names, tables, strict=True):
                if name in tables_with_rows:
                    for option, (written, reported) in options.items():
                        if actual.get((name, option)) != reported:
                            mismatches.append(
                                f"'{option}' written='{written}' expected='{reported}' "
                                f"reported='{actual.get((name, option))}'"
                            )
            assert not mismatches, (
                "Flink no longer reports these WITH option values as tests/flink_option_values.py "
                "lists them. Update the list, then check option_values_match handles the new "
                "forms:\n" + "\n".join(mismatches)
            )
        finally:
            for name in names:
                project.run_sql(f"DROP TABLE IF EXISTS `{name}`")


# -- Nested nullability, with a table model --

NESTED_NULLABILITY_MODEL = """
{{ config(materialized='table') }}
select cast(1 as bigint) as id, cast(array['a'] as array<string not null>) as tags
"""

# The array's elements are now nullable.
NESTED_NULLABILITY_MODEL_DRIFTED = """
{{ config(materialized='table') }}
select cast(1 as bigint) as id, cast(array['a'] as array<string>) as tags
"""


class TestNestedNullabilityDrifts(ConfluentFixtures):
    """NOT NULL inside a composite type is part of the stored type, so dropping it must drift,
    and the message spells both sides the way FULL_DATA_TYPE does."""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {"nested_nullability.sql": NESTED_NULLABILITY_MODEL}

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    def test_dropping_a_nested_not_null_drifts(self, project):
        set_model_file(
            project, relation(project, "nested_nullability"), NESTED_NULLABILITY_MODEL_DRIFTED
        )
        try:
            results = run_dbt(["run"], expect_pass=False)
            assert_drift_error(results, "nested_nullability")
            message = get_result_by_name(results, "nested_nullability").message
            assert (
                "column type: 'tags' existing='ARRAY<VARCHAR(2147483647) NOT NULL>', "
                "expected='ARRAY<VARCHAR(2147483647)>'"
            ) in message
            assert "'id'" not in message
        finally:
            set_model_file(
                project, relation(project, "nested_nullability"), NESTED_NULLABILITY_MODEL
            )
