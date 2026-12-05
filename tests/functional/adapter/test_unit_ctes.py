"""Unit tests on models that have their own CTEs and/or several `given` inputs:
only the fixture CTEs dbt-core injects may be stripped, never the model's own."""

from collections.abc import Iterator

import pytest

from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import run_dbt
from tests.functional.adapter._helpers import assert_tables_absent
from tests.functional.adapter.fixtures import ConfluentFixtures

SOURCE_NAMES = ["cte_src_a", "cte_src_b", "cte_src_c"]

SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
id BIGINT,
val BIGINT
"""


def sources() -> dict[str, str]:
    return {f"{name}.sql": SOURCE_SQL for name in SOURCE_NAMES}


ONE_OWN_CTE_MODEL = """
{{ config(materialized='view') }}
with doubled as (
    select id, val * 2 as val from {{ ref('cte_src_a') }}
)
select id, val from doubled
"""

OWN_CTE_CHAIN_MODEL = """
{{ config(materialized='view') }}
with doubled as (
    select id, val * 2 as val from {{ ref('cte_src_a') }}
),
plus_one as (
    select id, val + 1 as val from doubled
),
filtered as (
    select id, val from plus_one where val > 5
)
select id, val from filtered
"""

THREE_GIVENS_MODEL = """
{{ config(materialized='view') }}
select a.id, a.val + b.val + c.val as val
from {{ ref('cte_src_a') }} a
join {{ ref('cte_src_b') }} b on a.id = b.id
join {{ ref('cte_src_c') }} c on a.id = c.id
"""

THREE_GIVENS_OWN_CTES_MODEL = """
{{ config(materialized='view') }}
with joined as (
    select a.id, a.val as a_val, b.val as b_val
    from {{ ref('cte_src_a') }} a
    join {{ ref('cte_src_b') }} b on a.id = b.id
),
summed as (
    select j.id, j.a_val + j.b_val + c.val as val
    from joined j
    join {{ ref('cte_src_c') }} c on j.id = c.id
)
select id, val from summed where val > 0
"""


def given(source: str, id_: int, val: int) -> str:
    return f"""
      - input: ref('{source}')
        rows:
          - {{id: {id_}, val: {val}}}"""


def schema_yml(model: str, givens: list[str], expect_rows: str) -> str:
    return f"""
unit_tests:
  - name: test_{model}
    model: {model}
    given:{"".join(givens)}
    expect:
      rows:{expect_rows}
"""


class _UnitCteTest(ConfluentFixtures):
    # The unit materialization looks the tested model up by name, not alias, so
    # these models cannot be aliased; their names are module-specific instead.
    NAMESPACE_RELATIONS = False

    MODEL_NAME: str
    MODEL_SQL: str
    GIVEN_SOURCES: list[str]  # the sources the unit test stubs, shared with SCHEMA_YML
    SCHEMA_YML: str

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {
            **sources(),
            f"{self.MODEL_NAME}.sql": self.MODEL_SQL,
            "schema.yml": self.SCHEMA_YML,
        }

    @pytest.fixture(scope="class", autouse=True)
    def custom_clean_up(self, project: TestProjInfo) -> Iterator[None]:
        yield
        for name in [*SOURCE_NAMES, self.MODEL_NAME]:
            project.run_sql(f"drop table if exists {name}")
            project.run_sql(f"drop view if exists {name}")

    def test_unit_test_passes(self, project: TestProjInfo) -> None:
        run_dbt(["run"])
        run_dbt(["test", "--select", "test_type:unit"])
        # Every fixture CTE this test stubbed was backed by a temp table, cleaned up afterwards
        assert_tables_absent(project, *[f"__dbt__cte__{n}" for n in self.GIVEN_SOURCES])


class TestOneOwnCte(_UnitCteTest):
    MODEL_NAME = "cte_one_own"
    MODEL_SQL = ONE_OWN_CTE_MODEL
    GIVEN_SOURCES = ["cte_src_a"]
    # val * 2 from the own CTE must show up in the expected output
    SCHEMA_YML = schema_yml(
        MODEL_NAME,
        [given(GIVEN_SOURCES[0], 1, 10)],
        "\n        - {id: 1, val: 20}",
    )


class TestChainOfOwnCtes(_UnitCteTest):
    MODEL_NAME = "cte_chain"
    MODEL_SQL = OWN_CTE_CHAIN_MODEL
    GIVEN_SOURCES = ["cte_src_a"]
    # id 1: 10*2+1 = 21 kept; id 2: 1*2+1 = 3 filtered out by the last CTE
    SCHEMA_YML = schema_yml(
        MODEL_NAME,
        [
            f"""
      - input: ref('{GIVEN_SOURCES[0]}')
        rows:
          - {{id: 1, val: 10}}
          - {{id: 2, val: 1}}"""
        ],
        "\n        - {id: 1, val: 21}",
    )


class TestSeveralGivensNoOwnCtes(_UnitCteTest):
    MODEL_NAME = "cte_three_givens"
    MODEL_SQL = THREE_GIVENS_MODEL
    GIVEN_SOURCES = ["cte_src_a", "cte_src_b", "cte_src_c"]
    SCHEMA_YML = schema_yml(
        MODEL_NAME,
        [
            given(GIVEN_SOURCES[0], 1, 1),
            given(GIVEN_SOURCES[1], 1, 20),
            given(GIVEN_SOURCES[2], 1, 300),
        ],
        "\n        - {id: 1, val: 321}",
    )


class TestSeveralGivensSeveralOwnCtes(_UnitCteTest):
    MODEL_NAME = "cte_three_givens_own"
    MODEL_SQL = THREE_GIVENS_OWN_CTES_MODEL
    GIVEN_SOURCES = ["cte_src_a", "cte_src_b", "cte_src_c"]
    SCHEMA_YML = schema_yml(
        MODEL_NAME,
        [
            given(GIVEN_SOURCES[0], 1, 1),
            given(GIVEN_SOURCES[1], 1, 20),
            given(GIVEN_SOURCES[2], 1, 300),
        ],
        "\n        - {id: 1, val: 321}",
    )
