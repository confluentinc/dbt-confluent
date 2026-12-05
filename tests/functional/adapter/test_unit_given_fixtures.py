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
