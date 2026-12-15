"""Unit tests for the unit test helper macros in `helpers.sql`:

- `insert_unit_test_fixture` needs only the fixture's temporary relation and the fixture body
  from the CTE stripper.
- `confluent__validate_fixture_rows` (dbt-core's hook for `dict`/`csv` fixture rows) hands the
  rows to the adapter with the relation get_fixture_sql reads: `this`, or `defer_relation` when
  `this` doesn't exist. At parse time (`execute` false) it does nothing.
"""

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import jinja2
import pytest

from tests.unit._helpers import relation

TEST_MACROS = Path(__file__).parents[2] / "dbt/include/confluent/macros/materializations/tests"


def helpers_module(**context: Any) -> Any:
    """The module of macros in `helpers.sql`, rendered with dbt's `do` extension and `context`."""
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    environment.globals.update(context)
    return environment.from_string((TEST_MACROS / "helpers.sql").read_text()).make_module()


class TestInsertUnitTestFixtureMacro:
    def test_takes_only_the_temp_relation_and_the_fixture_body(self) -> None:
        macro = helpers_module().insert_unit_test_fixture
        assert list(macro.arguments) == ["temp_relation", "body"]

    def test_renders_an_insert_of_the_body_into_the_temp_relation(self) -> None:
        temp_relation = relation("__dbt__cte__orders")
        body = "select cast(1 as bigint) as id union all select cast(2 as bigint) as id"

        rendered = helpers_module().insert_unit_test_fixture(temp_relation, body)

        assert " ".join(str(rendered).split()) == f"INSERT INTO {temp_relation} {body}"


ROWS = [{"id": 1, "tags": [1, 2]}]
THIS = relation("orders")
DEFERRED = relation("orders", schema="prod-cluster")


class TestValidateFixtureRowsMacro:
    @pytest.mark.parametrize(
        ("defer_relation", "this_exists", "checked"),
        [
            pytest.param(None, True, THIS, id="this"),
            pytest.param(DEFERRED, True, THIS, id="this-exists-despite-deferral"),
            pytest.param(DEFERRED, False, DEFERRED, id="deferred"),
        ],
    )
    def test_checks_the_rows_against_the_relation_get_fixture_sql_reads(
        self, defer_relation: Any, this_exists: bool, checked: Any
    ) -> None:
        adapter = MagicMock()
        module = helpers_module(
            execute=True,
            this=THIS,
            defer_relation=defer_relation,
            load_relation=lambda relation: relation if this_exists else None,
            adapter=adapter,
        )

        module.confluent__validate_fixture_rows(ROWS, None)

        adapter.validate_fixture_rows.assert_called_once_with(checked, ROWS)

    def test_does_nothing_at_parse_time(self) -> None:
        adapter = MagicMock()
        module = helpers_module(execute=False, this=THIS, defer_relation=None, adapter=adapter)

        module.confluent__validate_fixture_rows(ROWS, None)

        adapter.validate_fixture_rows.assert_not_called()
