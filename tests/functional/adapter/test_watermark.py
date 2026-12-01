"""Functional tests for the `watermark` config (#261).

A watermark's job is to make a column an event-time attribute, which Flink requires for
event-time windows in streaming mode (batch/snapshot mode doesn't, so a `table` model
couldn't tell the difference). So the test is a tumbling-window aggregation, as a
`streaming_table`, over a watermarked materialized_table, read via `ref()`:

- With `watermark` configured, the aggregation plans and emits windows. A window is only
  emitted once the watermark passes its end, so seeing any proves the watermark advances.
- Without it (same source, same MT, same window model -- only the `watermark` config differs),
  Flink rejects the window aggregate because `event_ts` isn't a time attribute. This is what
  shows the positive case works *because of* the watermark.
"""

import pytest

from dbt.tests.util import run_dbt, set_model_file
from tests.functional.adapter._helpers import (
    relation,
    wait_for_absent,
    wait_for_snapshot_rows,
)
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

ROW_COUNT = 100
EVENT_TIME_COLUMN = "event_ts"
WINDOW_SECONDS = 10
WATERMARK_CONFIG = (
    f"watermark={{'column': '{EVENT_TIME_COLUMN}', "
    f"'expression': \"`{EVENT_TIME_COLUMN}` - INTERVAL '5' SECOND\"}},"
)

# Event times spread over the last minute, so many windows lie behind the latest event time.
SOURCE = f"""
{{{{ config(
    materialized='streaming_source',
    connector='faker',
    with={{
        'rows-per-second': '50',
        'number-of-rows': '{ROW_COUNT}',
        'changelog.mode': 'append',
        'fields.{EVENT_TIME_COLUMN}.expression': "#{{date.past '60','SECONDS'}}",
    }}
) }}}}
order_id BIGINT,
{EVENT_TIME_COLUMN} TIMESTAMP(3)
"""

# The "narrowing" stage: contract-enforced so the columns (and watermark) are explicit.
MT = """
{{ config(
    materialized='__MT_MATERIALIZATION__',
    __MT_CONTRACT__
    __MT_EXTRA__
    __WATERMARK__
) }}
select order_id, __EVENT_TIME__ from {{ ref('__SOURCE__') }}
"""

# Config only some of the upstream materializations accept.
MT_EXTRA_CONFIG = {"materialized_table": "start_mode=\"RESUME_OR_FROM_NOW(INTERVAL '7' DAY)\","}

MT_CONTRACT_CONFIG = "contract={'enforced': true},"

MT_CONTRACT_YML = """- name: __MT__
    columns:
      - name: order_id
        data_type: bigint
      - name: __EVENT_TIME__
        data_type: timestamp(3)"""

MT_YML = """
models:
  __MT_YML__
  - name: __WINDOWED__
    columns:
      - name: window_start
        data_type: timestamp(3)
      - name: window_end
        data_type: timestamp(3)
      - name: order_count
        data_type: bigint
"""

# The stateful stage: a tumbling window over the upstream model's event time.
WINDOWED = """
{{ config(materialized='streaming_table', contract={'enforced': true}) }}
select window_start, window_end, count(*) as order_count
from TABLE(
    TUMBLE(TABLE {{ ref('__MT__') }}, DESCRIPTOR(__EVENT_TIME__), INTERVAL '__WINDOW_SECONDS__' SECOND)
)
group by window_start, window_end
"""


def _models(
    src, mt, windowed, watermark_config, mt_contract=True, mt_materialization="materialized_table"
):
    def fill(text):
        return (
            text.replace("__MT_CONTRACT__", MT_CONTRACT_CONFIG if mt_contract else "")
            .replace("__MT_MATERIALIZATION__", mt_materialization)
            .replace("__MT_EXTRA__", MT_EXTRA_CONFIG.get(mt_materialization, ""))
            .replace("__MT_YML__", MT_CONTRACT_YML if mt_contract else "")
            .replace("__WATERMARK__", watermark_config)
            .replace("__EVENT_TIME__", EVENT_TIME_COLUMN)
            .replace("__SOURCE__", src)
            .replace("__MT__", mt)
            .replace("__WINDOWED__", windowed)
            .replace("__WINDOW_SECONDS__", str(WINDOW_SECONDS))
        )

    return {
        f"{src}.sql": SOURCE,
        f"{mt}.sql": fill(MT),
        f"{windowed}.sql": fill(WINDOWED),
        "models.yml": fill(MT_YML),
    }


class _WatermarkFixtures(ConfluentFixtures):
    SRC: str
    MT: str
    WINDOWED: str

    def _run_upstream_until_populated(self, project):
        """Build the source, wait for it to hold all its rows, then build the upstream model
        (a `table` is a one-off snapshot, so it needs the source complete first) and wait for
        it to have them too."""
        run_dbt(["run", "--select", self.SRC])
        wait_for_snapshot_rows(
            project,
            f"select order_id from {physical_name(self.SRC)}",
            min_rows=ROW_COUNT,
            timeout=120,
        )
        run_dbt(["run", "--select", self.MT])
        rows = wait_for_snapshot_rows(
            project,
            f"select order_id from {physical_name(self.MT)}",
            min_rows=ROW_COUNT,
            timeout=120,
        )
        assert len(rows) == ROW_COUNT


class _WatermarkedWindowTests(_WatermarkFixtures):
    """The shared positive scenario; subclasses choose whether the MT has a contract."""

    MT_CONTRACT = True
    MT_MATERIALIZATION = "materialized_table"

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield _models(
            self.SRC,
            self.MT,
            self.WINDOWED,
            WATERMARK_CONFIG,
            mt_contract=self.MT_CONTRACT,
            mt_materialization=self.MT_MATERIALIZATION,
        )

    def test_tumbling_window_over_watermarked_mt(self, project):
        self._run_upstream_until_populated(project)

        results = run_dbt(["run", "--select", self.WINDOWED])
        assert results[0].status.name == "Success"

        # Windows only appear once the watermark has passed their end.
        windows = wait_for_snapshot_rows(
            project,
            f"select window_start, window_end, order_count from {physical_name(self.WINDOWED)}",
            min_rows=1,
            timeout=120,
        )
        assert len(windows) >= 1
        for window_start, window_end, order_count in windows:
            assert (window_end - window_start).total_seconds() == WINDOW_SECONDS
            assert 1 <= order_count <= ROW_COUNT
        assert sum(row[2] for row in windows) <= ROW_COUNT

        # The watermark is on the upstream table itself (not only inferred): the server reports it.
        ddl = _show_create(project, self.MT_MATERIALIZATION, self.MT)
        assert f"WATERMARK FOR `{EVENT_TIME_COLUMN}`" in ddl


class TestWatermarkEnablesEventTimeWindows(_WatermarkedWindowTests):
    NAME = "wmwindow"
    SRC = "src_wmwindow"
    MT = "mt_wmwindow"
    WINDOWED = "win_wmwindow"


class TestWatermarkWithoutContractOnMaterializedTable(_WatermarkedWindowTests):
    """A materialized_table's watermark needs no contract: Flink infers the other columns."""

    NAME = "wmnocontract"
    SRC = "src_wmnocontract"
    MT = "mt_wmnocontract"
    WINDOWED = "win_wmnocontract"
    MT_CONTRACT = False


class TestWatermarkOnTable(_WatermarkedWindowTests):
    """A `table` (no contract) takes a watermark too."""

    NAME = "wmtable"
    SRC = "src_wmtable"
    MT = "tbl_wmtable"
    WINDOWED = "win_wmtable"
    MT_CONTRACT = False
    MT_MATERIALIZATION = "table"


class TestWatermarkOnTableWithContract(_WatermarkedWindowTests):
    """A `table` with an enforced contract declares its columns alongside the watermark."""

    NAME = "wmtablec"
    SRC = "src_wmtablec"
    MT = "tbl_wmtablec"
    WINDOWED = "win_wmtablec"
    MT_MATERIALIZATION = "table"


class TestWatermarkOnStreamingTable(_WatermarkedWindowTests):
    """A `streaming_table` (always contract-enforced) gets the watermark in its `CREATE TABLE`."""

    NAME = "wmstreaming"
    SRC = "src_wmstreaming"
    MT = "st_wmstreaming"
    WINDOWED = "win_wmstreaming"
    MT_MATERIALIZATION = "streaming_table"


class TestWithoutWatermarkWindowsAreRejected(_WatermarkFixtures):
    """Control: identical to the class above except for the absent `watermark` config."""

    NAME = "wmcontrol"
    SRC = "src_wmcontrol"
    MT = "mt_wmcontrol"
    WINDOWED = "win_wmcontrol"

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield _models(self.SRC, self.MT, self.WINDOWED, watermark_config="")

    def test_tumbling_window_requires_time_attribute(self, project):
        self._run_upstream_until_populated(project)

        results = run_dbt(["run", "--select", self.WINDOWED], expect_pass=False)
        assert results[0].status.name == "Error"
        assert "time attribute" in results[0].message


# Unbounded, so a model's INSERT/query keeps running and a re-run takes the skip path.
UNBOUNDED_SOURCE = f"""
{{{{ config(
    materialized='streaming_source',
    connector='faker',
    with={{
        'rows-per-second': '5',
        'changelog.mode': 'append',
        'fields.{EVENT_TIME_COLUMN}.expression': "#{{date.past '60','SECONDS'}}",
    }}
) }}}}
order_id BIGINT,
{EVENT_TIME_COLUMN} TIMESTAMP(3)
"""


def _show_create(project, materialization, name):
    kind = "MATERIALIZED TABLE" if materialization == "materialized_table" else "TABLE"
    return project.run_sql(f"SHOW CREATE {kind} {physical_name(name)}", fetch="all")[0][0]


def _watermark_config(seconds):
    return (
        f"watermark={{'column': '{EVENT_TIME_COLUMN}', "
        f"'expression': \"{EVENT_TIME_COLUMN} - {_delay_clause(seconds)}\"}}"
    )


def _watermark_expression(project, name):
    """The expression INFORMATION_SCHEMA reports for the relation's watermark."""
    rows = project.run_sql(
        "select WATERMARK_EXPRESSION from INFORMATION_SCHEMA.`TABLES` "
        f"where TABLE_SCHEMA = '{project.test_schema}' and TABLE_NAME = '{physical_name(name)}'",
        fetch="all",
    )
    return rows[0][0]


def _delay_clause(seconds):
    return f"INTERVAL '{seconds}' SECOND"


class TestWatermarkChangeAppliedInPlaceOnTable(ConfluentFixtures):
    """An existing `table`'s watermark is set from the config on every run, so a changed one
    takes effect without --full-refresh (the table isn't rebuilt: it keeps its data), and
    regardless of `on_schema_drift`."""

    NAME = "wminplace"
    MODEL = "tbl_wminplace"
    BASELINE_SECONDS = 5
    CHANGED_SECONDS = 30
    IGNORE_DRIFT_SECONDS = 45

    @staticmethod
    def _model(seconds, on_schema_drift="fail"):
        watermark = _watermark_config(seconds) if seconds else ""
        return f"""
{{{{ config(materialized='table', on_schema_drift='{on_schema_drift}', {watermark}) }}}}
select 1 as order_id, cast('2024-01-01 00:00:00' as timestamp(3)) as {EVENT_TIME_COLUMN}
"""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        # Not the base fixture's config: its `+full_refresh: True` would rebuild on every run.
        # `name` stays, since statement names are derived from the project name.
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {f"{self.MODEL}.sql": self._model(self.BASELINE_SECONDS)}

    def test_changed_watermark_is_applied_without_full_refresh(self, project):
        run_dbt(["run", "--full-refresh"])
        assert _delay_clause(self.BASELINE_SECONDS) in _watermark_expression(project, self.MODEL)

        results = run_dbt(["run"])
        assert results[0].message == "SKIP", results[0].message
        assert _delay_clause(self.BASELINE_SECONDS) in _watermark_expression(project, self.MODEL)

        set_model_file(project, relation(project, self.MODEL), self._model(self.CHANGED_SECONDS))
        results = run_dbt(["run"])
        assert results[0].message == "SKIP", results[0].message  # the table wasn't rebuilt
        assert _delay_clause(self.CHANGED_SECONDS) in _watermark_expression(project, self.MODEL)

        # `on_schema_drift='ignore'` skips drift detection, not the watermark.
        set_model_file(
            project,
            relation(project, self.MODEL),
            self._model(self.IGNORE_DRIFT_SECONDS, on_schema_drift="ignore"),
        )
        run_dbt(["run"])
        assert _delay_clause(self.IGNORE_DRIFT_SECONDS) in _watermark_expression(
            project, self.MODEL
        )

        # With no `watermark` config the table's watermark is left alone.
        set_model_file(project, relation(project, self.MODEL), self._model(None))
        run_dbt(["run"])
        assert _delay_clause(self.IGNORE_DRIFT_SECONDS) in _watermark_expression(
            project, self.MODEL
        )


class TestWatermarkChangeAppliedInPlaceOnStreamingTable(ConfluentFixtures):
    """A `streaming_table`'s watermark is applied on both existing-table paths: skipping while
    its INSERT is healthy, and restarting a missing INSERT over the intact table."""

    NAME = "wmstinplace"
    SRC = "src_wmstinplace"
    MODEL = "st_wmstinplace"
    BASELINE_SECONDS = 5
    SKIP_PATH_SECONDS = 30
    RESTART_PATH_SECONDS = 60

    @staticmethod
    def _model(src, seconds):
        return f"""
{{{{ config(
    materialized='streaming_table',
    contract={{'enforced': true}},
    {_watermark_config(seconds)},
) }}}}
select order_id, {EVENT_TIME_COLUMN} from {{{{ ref('{src}') }}}}
"""

    YML = f"""
models:
  - name: {MODEL}
    columns:
      - name: order_id
        data_type: bigint
      - name: {EVENT_TIME_COLUMN}
        data_type: timestamp(3)
"""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        # Not the base fixture's config: its `+full_refresh: True` would rebuild on every run.
        # `name` stays, since statement names are derived from the project name.
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{self.SRC}.sql": UNBOUNDED_SOURCE,
            f"{self.MODEL}.sql": self._model(self.SRC, self.BASELINE_SECONDS),
            "models.yml": self.YML,
        }

    def test_changed_watermark_is_applied_on_skip_and_restart(self, project):
        adapter = project.adapter
        insert_name = adapter.get_statement_name(model_name=self.MODEL, project_name=self.NAME)
        model_file = relation(project, self.MODEL)

        run_dbt(["run"])
        assert _delay_clause(self.BASELINE_SECONDS) in _watermark_expression(project, self.MODEL)
        with adapter.connection_named("statement_id"):
            conn = adapter.connections.get_thread_connection()
            insert_id = conn.handle.get_statement(insert_name).statement_id

        # Skip path: the INSERT is healthy, so it is left running while the watermark changes.
        set_model_file(project, model_file, self._model(self.SRC, self.SKIP_PATH_SECONDS))
        run_dbt(["run", "--select", self.MODEL])
        assert _delay_clause(self.SKIP_PATH_SECONDS) in _watermark_expression(project, self.MODEL)
        with adapter.connection_named("statement_id"):
            conn = adapter.connections.get_thread_connection()
            assert conn.handle.get_statement(insert_name).statement_id == insert_id

        # Restart path: the INSERT is gone, the table is intact, and the INSERT is resubmitted.
        with adapter.connection_named("simulate_crash"):
            adapter.delete_statement(insert_name)
        wait_for_absent(adapter, insert_name)
        set_model_file(project, model_file, self._model(self.SRC, self.RESTART_PATH_SECONDS))
        run_dbt(["run", "--select", self.MODEL])
        assert _delay_clause(self.RESTART_PATH_SECONDS) in _watermark_expression(
            project, self.MODEL
        )


class TestWatermarkChangeAppliedInPlaceOnMaterializedTable(ConfluentFixtures):
    """A `materialized_table`'s changed watermark is part of the definition `CREATE OR ALTER`
    reconciles, so it takes effect on the next run without --full-refresh."""

    NAME = "wmmtinplace"
    SRC = "src_wmmtinplace"
    MODEL = "mt_wmmtinplace"
    BASELINE_SECONDS = 5
    CHANGED_SECONDS = 30

    @staticmethod
    def _model(src, seconds):
        return f"""
{{{{ config(materialized='materialized_table', {_watermark_config(seconds)}) }}}}
select order_id, {EVENT_TIME_COLUMN} from {{{{ ref('{src}') }}}}
"""

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        # Not the base fixture's config: its `+full_refresh: True` would rebuild on every run.
        # `name` stays, since statement names are derived from the project name.
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{self.SRC}.sql": UNBOUNDED_SOURCE,
            f"{self.MODEL}.sql": self._model(self.SRC, self.BASELINE_SECONDS),
        }

    def test_changed_watermark_is_applied_without_full_refresh(self, project):
        run_dbt(["run"])
        ddl = _show_create(project, "materialized_table", self.MODEL)
        assert _delay_clause(self.BASELINE_SECONDS) in ddl

        set_model_file(
            project,
            relation(project, self.MODEL),
            self._model(self.SRC, self.CHANGED_SECONDS),
        )
        run_dbt(["run", "--select", self.MODEL])
        ddl = _show_create(project, "materialized_table", self.MODEL)
        assert _delay_clause(self.CHANGED_SECONDS) in ddl
