"""Unit tests for the SQL the `insert_unit_test_fixture` macro renders: it needs only the
fixture's temporary relation and the fixture body from the CTE stripper."""

from pathlib import Path
from typing import Any

import jinja2

from tests.unit._helpers import relation

TEST_MACROS = Path(__file__).parents[2] / "dbt/include/confluent/macros/materializations/tests"


class TestInsertUnitTestFixtureMacro:
    def module(self) -> Any:
        """The module of macros in `helpers.sql`, where `insert_unit_test_fixture` lives."""
        helpers = (TEST_MACROS / "helpers.sql").read_text()
        return jinja2.Environment().from_string(helpers).make_module()

    def test_takes_only_the_temp_relation_and_the_fixture_body(self) -> None:
        macro = self.module().insert_unit_test_fixture
        assert list(macro.arguments) == ["temp_relation", "body"]

    def test_renders_an_insert_of_the_body_into_the_temp_relation(self) -> None:
        temp_relation = relation("__dbt__cte__orders")
        body = "select cast(1 as bigint) as id union all select cast(2 as bigint) as id"

        rendered = self.module().insert_unit_test_fixture(temp_relation, body)

        assert " ".join(str(rendered).split()) == f"INSERT INTO {temp_relation} {body}"
