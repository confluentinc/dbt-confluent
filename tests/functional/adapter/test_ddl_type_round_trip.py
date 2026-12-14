"""A table rebuilt from the DDL `get_ddl_type` generates has exactly the dry-run schema of the
table it was generated from: every scalar type, nullable and `NOT NULL`, keeps its name, length,
precision, scale and nullability.

Primary-key columns are not covered here.
"""

from dataclasses import dataclass

import pytest
from confluent_sql.statement import Column

from dbt.adapters.confluent.column_types import get_ddl_type
from dbt.tests.fixtures.project import TestProjInfo
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

# One entry per scalar type a table column can have, spelled as in `CREATE TABLE`. The decimal,
# char, binary, time and timestamp entries use non-default parameters, so a renderer that drops
# or defaults them changes the schema.
#
# Left out: TIMESTAMP(9) and TIMESTAMP_LTZ(9) are rejected by `CREATE TABLE` (an Avro precision
# limit, server-side), whatever the renderer does. RAW, TIMESTAMP WITH TIME ZONE and VARIANT have
# no usable column spelling, and ARRAY, MULTISET, MAP, ROW and INTERVAL are not scalars.
SCALAR_DDL_TYPES = [
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INT",
    "BIGINT",
    "DECIMAL(10, 2)",
    "DECIMAL(38, 18)",
    "FLOAT",
    "DOUBLE",
    "CHAR(3)",
    "VARCHAR(10)",
    "STRING",
    "BINARY(3)",
    "VARBINARY(10)",
    "BYTES",
    "DATE",
    "TIME(0)",
    "TIME(3)",
    "TIMESTAMP(0)",
    "TIMESTAMP(3)",
    "TIMESTAMP(6)",
    "TIMESTAMP_LTZ(0)",
    "TIMESTAMP_LTZ(3)",
    "TIMESTAMP_LTZ(6)",
]

SOURCE_TABLE = "ddl_round_trip_source"
REBUILT_TABLE = "ddl_round_trip_rebuilt"


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    ddl_type: str
    nullable: bool

    def declaration(self) -> str:
        return f"`{self.name}` {self.ddl_type}" + ("" if self.nullable else " NOT NULL")


# A nullable and a NOT NULL column of each type.
COLUMN_SPECS = [
    ColumnSpec(f"c{index}_{'null' if nullable else 'notnull'}", ddl_type, nullable)
    for index, ddl_type in enumerate(SCALAR_DDL_TYPES)
    for nullable in (True, False)
]


def dry_run_columns(project: TestProjInfo, table: str) -> list[Column]:
    """The columns the Flink dry run reports for `select * from <table>`."""
    with project.adapter.connection_named("ddl_round_trip"):
        schema = project.adapter.connections.dry_run_schema(
            f"select * from `{project.database}`.`{project.test_schema}`.`{table}`",
            execution_mode="snapshot",
        )
    assert schema is not None
    return list(schema.columns)


class TestScalarDdlRoundTrip(ConfluentFixtures):
    NAMESPACE_RELATIONS = True

    @pytest.fixture(scope="class")
    def source_columns(self, project: TestProjInfo) -> list[Column]:
        """The dry-run columns of a table declaring each spec'd column."""
        declarations = ",\n  ".join(spec.declaration() for spec in COLUMN_SPECS)
        project.run_sql(f"create table `{physical_name(SOURCE_TABLE)}` (\n  {declarations}\n)")
        return dry_run_columns(project, physical_name(SOURCE_TABLE))

    def test_source_declares_every_column_with_its_nullability(
        self, source_columns: list[Column]
    ) -> None:
        assert [column.name for column in source_columns] == [spec.name for spec in COLUMN_SPECS]
        assert [column.type.nullable for column in source_columns] == [
            spec.nullable for spec in COLUMN_SPECS
        ]

    def test_table_rebuilt_from_generated_ddl_has_the_same_dry_run_schema(
        self, project: TestProjInfo, source_columns: list[Column]
    ) -> None:
        generated = ",\n  ".join(
            f"`{column.name}` {get_ddl_type(column.name, column.type)}"
            for column in source_columns
        )
        project.run_sql(f"create table `{physical_name(REBUILT_TABLE)}` (\n  {generated}\n)")

        rebuilt_columns = dry_run_columns(project, physical_name(REBUILT_TABLE))

        assert [(c.name, c.type) for c in rebuilt_columns] == [
            (c.name, c.type) for c in source_columns
        ]
