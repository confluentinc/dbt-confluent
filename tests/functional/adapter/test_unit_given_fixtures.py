"""A `given` fixture's temp table copies its schema from the LIVE input relation, not from the
columns the YAML rows happen to supply."""

from collections.abc import Iterator

import pytest

from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import run_dbt
from tests.functional.adapter._helpers import assert_tables_absent
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

GIVEN_SOURCE = "ugf_source"
# The live input has a BIGINT column and an `extra` column the YAML rows never mention.
GIVEN_SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
id BIGINT,
val BIGINT,
extra STRING
"""

MODEL = "ugf_model"
MODEL_SQL = f"""
{{{{ config(materialized='view') }}}}
select id, val * 2 as doubled from {{{{ ref('{GIVEN_SOURCE}') }}}}
"""

# `id` and `val` are plain YAML ints; the live columns are BIGINT. `extra` is not supplied.
SCHEMA_YML = f"""
unit_tests:
  - name: test_{MODEL}
    model: {MODEL}
    given:
      - input: ref('{GIVEN_SOURCE}')
        rows:
          - {{id: 1, val: 3}}
    expect:
      rows:
        - {{id: 1, doubled: 6}}
"""


class TestFixtureSchemaComesFromLiveInput(ConfluentFixtures):
    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {
            f"{GIVEN_SOURCE}.sql": GIVEN_SOURCE_SQL,
            f"{MODEL}.sql": MODEL_SQL,
            "schema.yml": SCHEMA_YML,
        }

    def test_passes_with_extra_and_differently_typed_live_columns(
        self, project: TestProjInfo
    ) -> None:
        run_dbt(["run", "--select", GIVEN_SOURCE])

        run_dbt(["test", "--select", "test_type:unit"])

        assert_tables_absent(project, f"__dbt__cte__{physical_name(GIVEN_SOURCE)}")


ALIASED_UPSTREAM = "ugf_aliased_upstream"
ALIASED_UPSTREAM_ALIAS = "ugf_aliased_upstream_table"
ALIASED_UPSTREAM_SQL = f"""
{{{{ config(materialized='table', alias='{ALIASED_UPSTREAM_ALIAS}') }}}}
select cast(1 as bigint) as id, cast(3 as bigint) as val
"""

ALIASED_DOWNSTREAM = "ugf_aliased_downstream"
ALIASED_DOWNSTREAM_SQL = f"""
{{{{ config(materialized='view') }}}}
select id, val * 2 as doubled from {{{{ ref('{ALIASED_UPSTREAM}') }}}}
"""

ALIASED_SCHEMA_YML = f"""
unit_tests:
  - name: test_{ALIASED_DOWNSTREAM}
    model: {ALIASED_DOWNSTREAM}
    given:
      - input: ref('{ALIASED_UPSTREAM}')
        rows:
          - {{id: 1, val: 5}}
    expect:
      rows:
        - {{id: 1, doubled: 10}}
"""


class TestAliasedGivenInputModel(ConfluentFixtures):
    """A `given` input model whose alias differs from its model name resolves to its deployed
    table, and the fixture temp table is named after that alias."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {
            f"{ALIASED_UPSTREAM}.sql": ALIASED_UPSTREAM_SQL,
            f"{ALIASED_DOWNSTREAM}.sql": ALIASED_DOWNSTREAM_SQL,
            "schema.yml": ALIASED_SCHEMA_YML,
        }

    def test_passes_and_fixture_is_named_after_the_alias(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", ALIASED_UPSTREAM])

        run_dbt(["test", "--select", "test_type:unit"])

        assert_tables_absent(
            project,
            f"__dbt__cte__{physical_name(ALIASED_UPSTREAM_ALIAS)}",
            f"__dbt__cte__{physical_name(ALIASED_UPSTREAM)}",
        )


WATERMARK_SOURCE = "ugf_watermark_source"
# The live input declares an event-time attribute: a windowed query over it cannot be planned
# unless the fixture's temp table keeps that watermark.
WATERMARK_SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
id BIGINT,
event_time TIMESTAMP(3),
WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
"""

# No contract, so the unit test's dry run plans the windowed query over the temp table.
WINDOWED_MODEL = "ugf_windowed_model"
WINDOWED_MODEL_SQL = f"""
{{{{ config(materialized='view') }}}}
select window_start, window_end, count(*) as cnt
from table(tumble(table {{{{ ref('{WATERMARK_SOURCE}') }}}}, descriptor(event_time), interval '1' minute))
group by window_start, window_end
"""

# Two rows fall in the 10:00 window, and the third in the 10:02 window. The third row's watermark
# closes the 10:00 window, and the end of the bounded input closes the 10:02 window.
WINDOWED_SCHEMA_YML = f"""
unit_tests:
  - name: test_{WINDOWED_MODEL}
    model: {WINDOWED_MODEL}
    given:
      - input: ref('{WATERMARK_SOURCE}')
        rows:
          - {{id: 1, event_time: '2024-01-01 10:00:10'}}
          - {{id: 2, event_time: '2024-01-01 10:00:20'}}
          - {{id: 3, event_time: '2024-01-01 10:02:00'}}
    expect:
      rows:
        - {{window_start: '2024-01-01 10:00:00', window_end: '2024-01-01 10:01:00', cnt: 2}}
        - {{window_start: '2024-01-01 10:02:00', window_end: '2024-01-01 10:03:00', cnt: 1}}
"""


class TestGivenInputKeepsItsWatermark(ConfluentFixtures):
    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {
            f"{WATERMARK_SOURCE}.sql": WATERMARK_SOURCE_SQL,
            f"{WINDOWED_MODEL}.sql": WINDOWED_MODEL_SQL,
            "schema.yml": WINDOWED_SCHEMA_YML,
        }

    def test_windowed_model_passes_over_the_stubbed_input(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", WATERMARK_SOURCE])

        run_dbt(["test", "--select", "test_type:unit"])

        assert_tables_absent(project, f"__dbt__cte__{physical_name(WATERMARK_SOURCE)}")
