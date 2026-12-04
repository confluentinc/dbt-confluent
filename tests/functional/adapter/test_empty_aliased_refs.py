"""Functional tests for `--empty` with user-aliased refs (#282).

`--empty` wraps each ref in `(select * from ... where false limit 0)`. With dbt's default
`require_alias=True` it also appended `_dbt_limit_subq_<table>`, so `{{ ref('x') }} alpha` became
`(...) _dbt_limit_subq_x alpha`, which Flink SQL rejects.
"""

import pytest

from dbt.tests.util import run_dbt, run_dbt_and_capture
from tests.functional.adapter.fixtures import ConfluentFixtures

LEFT_VIEW = """
{{ config(materialized='view') }}
select cast(1 as int) as id, cast('l' as string) as left_val
"""

RIGHT_VIEW = """
{{ config(materialized='view') }}
select cast(1 as int) as id, cast('r' as string) as right_val
"""

# Both refs carry the user's own aliases, as in the issue report.
JOINED_VIEW = """
{{ config(materialized='view') }}
select alpha.id, alpha.left_val, beta.right_val
from {{ ref('left_input') }} alpha
  inner join {{ ref('right_input') }} beta
  on alpha.id = beta.id
"""


class TestEmptyWithAliasedRefs(ConfluentFixtures):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "left_input.sql": LEFT_VIEW,
            "right_input.sql": RIGHT_VIEW,
            "joined.sql": JOINED_VIEW,
        }

    def test_compile_empty_has_no_generated_alias(self, project):
        run_dbt(["run", "--select", "left_input", "right_input"])
        _, output = run_dbt_and_capture(["compile", "--empty", "--select", "joined"])
        assert "where false limit 0" in output
        assert "_dbt_limit_subq" not in output

    def test_run_empty_with_aliased_refs(self, project):
        run_dbt(["run", "--select", "left_input", "right_input"])
        results = run_dbt(["run", "--empty", "--select", "joined"])
        assert [r.status for r in results] == ["success"]
