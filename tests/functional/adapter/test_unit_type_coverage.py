"""Every scalar type a unit test can use, end to end.

- `TestAllUsableTypes`: a never-built model with a nullable and a NOT NULL column of each scalar
  type, plus a primary-key column, all named in `expect`: the unit test passes.
- `TestFormatRowCasting`: a YAML literal rendered by dbt-core's own `format_row` macro casts into
  each storable type (checked with a dry run), or fails for the listed reasons.
"""

import json
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass

import pytest
from confluent_sql.statement import Column
from dbt_common.exceptions import DbtDatabaseError

from dbt.adapters.confluent.column_types import castable_type
from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import run_dbt, run_dbt_and_capture
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name
from tests.functional.adapter.test_ddl_type_round_trip import (
    COLUMN_SPECS,
    SCALAR_DDL_TYPES,
    ColumnSpec,
    dry_run_columns,
)

# A representative YAML literal for every type in `SCALAR_DDL_TYPES`, written as it would be in a
# unit test's `rows`. Every one is a plain YAML scalar:
# - numbers and booleans are unquoted;
# - strings, binary (its UTF-8 bytes, "abc"), dates, times and timestamps are quoted. An unquoted
#   timestamp is parsed by YAML into a datetime, and dbt-core renders it without quotes
#   (see `FAILING_LITERALS`);
# - decimals and floats are exactly representable, so both sides of the comparison agree.
YAML_LITERALS = {
    "BOOLEAN": "true",
    "TINYINT": "7",
    "SMALLINT": "300",
    "INT": "70000",
    "BIGINT": "5000000000",
    "DECIMAL(10, 2)": "12.34",
    "DECIMAL(38, 18)": "1.5",
    "FLOAT": "1.5",
    "DOUBLE": "2.25",
    "CHAR(3)": "'abc'",
    "VARCHAR(10)": "'hello'",
    "STRING": "'it''s'",
    "BINARY(3)": "'abc'",
    "VARBINARY(10)": "'abc'",
    "BYTES": "'abc'",
    "DATE": "'2024-01-02'",
    "TIME(0)": "'10:11:12'",
    "TIME(3)": "'10:11:12.123'",
    "TIMESTAMP(0)": "'2024-01-02 10:11:12'",
    "TIMESTAMP(3)": "'2024-01-02 10:11:12.123'",
    "TIMESTAMP(6)": "'2024-01-02 10:11:12.123456'",
    "TIMESTAMP_LTZ(0)": "'2024-01-02 10:11:12'",
    "TIMESTAMP_LTZ(3)": "'2024-01-02 10:11:12.123'",
    "TIMESTAMP_LTZ(6)": "'2024-01-02 10:11:12.123456'",
}


def test_every_scalar_type_has_a_literal() -> None:
    assert set(YAML_LITERALS) == set(SCALAR_DDL_TYPES)


# --- All usable types -------------------------------------------------------------------------

ALL_TYPES_SOURCE = "utc_all_types_source"
ALL_TYPES_MODEL = "utc_all_types"
PRIMARY_KEY_COLUMN = "pk"
PRIMARY_KEY_VALUE = 42

# The faker connector only supports timestamps of precision 0, 3 or 9 ("Unsupported precision"),
# so the precision-6 timestamps are given by a plain table (`SIX_DIGIT_TABLE`) instead.
FAKER_UNSUPPORTED_TYPES = ["TIMESTAMP(6)", "TIMESTAMP_LTZ(6)"]
FAKER_SPECS = [spec for spec in COLUMN_SPECS if spec.ddl_type not in FAKER_UNSUPPORTED_TYPES]
SIX_DIGIT_SPECS = [spec for spec in COLUMN_SPECS if spec.ddl_type in FAKER_UNSUPPORTED_TYPES]


def all_types_source_sql() -> str:
    declarations = ",\n".join(spec.declaration() for spec in FAKER_SPECS)
    return f"""
{{{{ config(
    materialized='streaming_source',
    connector='faker',
    with={{'rows-per-second': '100', 'number-of-rows': '10'}}
) }}}}
`{PRIMARY_KEY_COLUMN}` BIGINT NOT NULL,
{declarations},
PRIMARY KEY (`{PRIMARY_KEY_COLUMN}`) NOT ENFORCED
"""


# A plain table, one row, with a NOT NULL column (a cast of a literal) and a nullable column (a
# cast of NULL) of each type the faker connector can't give.
SIX_DIGIT_TABLE = "utc_six_digit_table"
SIX_DIGIT_MODEL = "utc_six_digit"


def six_digit_table_sql() -> str:
    columns = ",\n".join(
        f"cast({'null' if spec.nullable else YAML_LITERALS[spec.ddl_type]} as {spec.ddl_type})"
        f" as `{spec.name}`"
        for spec in SIX_DIGIT_SPECS
    )
    return f"{{{{ config(materialized='table') }}}}\nselect\n{columns}\n"


def row_yaml(specs: list[ColumnSpec], leading: Sequence[str] = ()) -> str:
    """A flow-style YAML row giving every column of `specs` its representative literal."""
    values = [f"{spec.name}: {YAML_LITERALS[spec.ddl_type]}" for spec in specs]
    return "{" + ", ".join([*leading, *values]) + "}"


def unit_test_yml(model: str, source: str, row: str) -> str:
    """A unit test whose one `given` row is also its one `expect` row: the model selects every
    column of its input unchanged."""
    return f"""
  - name: test_{model}
    model: {model}
    given:
      - input: ref('{source}')
        rows:
          - {row}
    expect:
      rows:
        - {row}
"""


def select_all_view(source: str) -> str:
    return f"{{{{ config(materialized='view') }}}}\nselect * from {{{{ ref('{source}') }}}}\n"


ALL_TYPES_SCHEMA_YML = "unit_tests:" + "".join(
    [
        unit_test_yml(
            ALL_TYPES_MODEL,
            ALL_TYPES_SOURCE,
            row_yaml(FAKER_SPECS, [f"{PRIMARY_KEY_COLUMN}: {PRIMARY_KEY_VALUE}"]),
        ),
        unit_test_yml(SIX_DIGIT_MODEL, SIX_DIGIT_TABLE, row_yaml(SIX_DIGIT_SPECS)),
    ]
)


class TestAllUsableTypes(ConfluentFixtures):
    NAMESPACE_RELATIONS = True

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {
            f"{ALL_TYPES_SOURCE}.sql": all_types_source_sql(),
            f"{SIX_DIGIT_TABLE}.sql": six_digit_table_sql(),
            f"{ALL_TYPES_MODEL}.sql": select_all_view(ALL_TYPES_SOURCE),
            f"{SIX_DIGIT_MODEL}.sql": select_all_view(SIX_DIGIT_TABLE),
            "schema.yml": ALL_TYPES_SCHEMA_YML,
        }

    def test_passes_with_every_column_named_in_expect(self, project: TestProjInfo) -> None:
        # The models themselves are never built
        run_dbt(["run", "--select", ALL_TYPES_SOURCE, SIX_DIGIT_TABLE])

        run_dbt(["test", "--select", "test_type:unit"])

        views = {row[0] for row in project.run_sql("show views", fetch="all")}
        assert not views & {physical_name(ALL_TYPES_MODEL), physical_name(SIX_DIGIT_MODEL)}


# --- Casting a format_row-rendered literal ----------------------------------------------------

RENDER_MACRO = "render_unit_literals"
RENDERED_MARKER = "RENDERED:"
# Renders each case through dbt-core's `format_row`, as the unit test materialization does for
# an `expect` row: the value is wrapped in `cast(<literal> as <type>)`.
RENDER_MACRO_SQL = f"""
{{% macro {RENDER_MACRO}(cases) %}}
  {{% set rendered = {{}} %}}
  {{% for case in cases %}}
    {{% set formatted = format_row({{case.name: case.value}}, {{case.name: case.type}}) %}}
    {{% do rendered.update({{case.name: formatted[case.name] | trim}}) %}}
  {{% endfor %}}
  {{{{ log('{RENDERED_MARKER}' ~ tojson(rendered), info=True) }}}}
{{% endmacro %}}
"""


@dataclass(frozen=True)
class FailingLiteral:
    """A YAML literal that must not cast into `ddl_type`, and why."""

    name: str
    ddl_type: str
    yaml_literal: str
    reason: str


# Each fails the dry run (verified live). Only casts the planner can rule out do: a value that is
# merely invalid for the type ('abc' as INT, 300 as TINYINT, 'maybe' as BOOLEAN, an overflowing
# DECIMAL, ...) passes the dry run and fails at runtime, so it can't be checked here.
FAILING_LITERALS = [
    FailingLiteral(
        "unquoted_timestamp",
        "TIMESTAMP(3)",
        "2024-01-02 10:11:12",
        "YAML parses it to a datetime, which dbt-core renders without quotes: a syntax error",
    ),
    FailingLiteral(
        "unquoted_time",
        "TIME(0)",
        "10:11:12",
        "YAML 1.1 reads it as a sexagesimal integer (36672), which cannot be cast to TIME",
    ),
    FailingLiteral(
        "unquoted_date",
        "DATE",
        "2024-01-02",
        "YAML parses it to a date, which dbt-core renders without quotes: the integer "
        "expression 2024-01-02, which cannot be cast to DATE",
    ),
    FailingLiteral("number_as_date", "DATE", "20240102", "an integer cannot be cast to DATE"),
    FailingLiteral(
        "number_as_timestamp", "TIMESTAMP(3)", "5", "an integer cannot be cast to TIMESTAMP"
    ),
    FailingLiteral("number_as_binary", "BINARY(3)", "5", "an integer cannot be cast to BINARY"),
]


def case_name(index: int) -> str:
    return f"c{index}"


class TestFormatRowCasting(ConfluentFixtures):
    NAMESPACE_RELATIONS = True
    TYPES_TABLE = "utc_storable_types"

    @pytest.fixture(scope="class")
    def macros(self, alias_macros: dict[str, str]) -> dict[str, str]:
        return {**alias_macros, f"{RENDER_MACRO}.sql": RENDER_MACRO_SQL}

    @pytest.fixture(scope="class")
    def intended_types(self, project: TestProjInfo) -> dict[str, str]:
        """Each scalar type's castable type, as a table column of that type reports it."""
        declarations = ",\n  ".join(
            f"`{case_name(index)}` {ddl_type}" for index, ddl_type in enumerate(SCALAR_DDL_TYPES)
        )
        table = physical_name(self.TYPES_TABLE)
        project.run_sql(f"create table `{table}` (\n  {declarations}\n)")
        columns: list[Column] = dry_run_columns(project, table)
        return {
            ddl_type: castable_type(column.name, column.type)
            for ddl_type, column in zip(SCALAR_DDL_TYPES, columns, strict=True)
        }

    @pytest.fixture(scope="class")
    def rendered(self, project: TestProjInfo, intended_types: dict[str, str]) -> dict[str, str]:
        """`format_row`'s output for every success and failure case, by case name."""
        cases = [
            (case_name(index), intended_types[ddl_type], YAML_LITERALS[ddl_type])
            for index, ddl_type in enumerate(SCALAR_DDL_TYPES)
        ] + [
            (failing.name, intended_types[failing.ddl_type], failing.yaml_literal)
            for failing in FAILING_LITERALS
        ]
        args = ", ".join(
            f"{{name: {name}, type: {json.dumps(cast_type)}, value: {value}}}"
            for name, cast_type, value in cases
        )
        _, logs = run_dbt_and_capture(
            ["run-operation", RENDER_MACRO, "--args", f"{{cases: [{args}]}}"]
        )
        (payload,) = re.findall(rf"{RENDERED_MARKER}(\{{.*\}})", logs)
        return json.loads(payload)

    def dry_run_type(self, project: TestProjInfo, rendered_literal: str) -> str:
        with project.adapter.connection_named("format_row_cast"):
            schema = project.adapter.connections.dry_run_schema(
                f"select {rendered_literal} as v", execution_mode="snapshot"
            )
        assert schema is not None
        (column,) = schema.columns
        return castable_type(column.name, column.type)

    @pytest.mark.parametrize("ddl_type", SCALAR_DDL_TYPES)
    def test_rendered_literal_casts_to_the_type(
        self,
        project: TestProjInfo,
        rendered: dict[str, str],
        intended_types: dict[str, str],
        ddl_type: str,
    ) -> None:
        index = SCALAR_DDL_TYPES.index(ddl_type)

        resulting_type = self.dry_run_type(project, rendered[case_name(index)])

        assert resulting_type == intended_types[ddl_type]

    @pytest.mark.parametrize("failing", FAILING_LITERALS, ids=lambda failing: failing.name)
    def test_rendered_literal_fails_as_expected(
        self, project: TestProjInfo, rendered: dict[str, str], failing: FailingLiteral
    ) -> None:
        with pytest.raises(DbtDatabaseError):
            self.dry_run_type(project, rendered[failing.name])
