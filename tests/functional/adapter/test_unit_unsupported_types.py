"""A unit test only holds the columns its `expect` rows name to a castable type. Columns it never
mentions (ARRAY, MAP, ...) are labelled for display only, and a primary-key `BIGINT NOT NULL`
column named in `expect` is cast to plain `BIGINT`.

Every tested model here is a view that is never built with `dbt run`; only the `given` input is.
"""

import re
from collections.abc import Iterator

import pytest
from confluent_sql.statement import Schema

from dbt.adapters.confluent.connections import ConfluentConnectionManager
from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import run_dbt
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.test_unit_tested_model_columns import (
    GIVEN_ROW,
    SOURCE,
    _TestedModelColumnsTest,
    is_fixture_check,
    schema_yml,
    unit_test_yml,
    view_model,
)

# `tags` and `attrs` are constructed types that no YAML value can be cast into; the unit tests
# below never name them in `expect`.
UNSUPPORTED_COLUMNS_SELECT = (
    "id, val * 2 as doubled, array[id, val] as tags, map[id, val] as attrs"
)
EXPECT_ONLY_SCALARS = "{id: 1, doubled: 6}"


class TestUnnamedUnsupportedColumnsAreIgnored(_TestedModelColumnsTest):
    PLAIN, CONTRACTED = "tut_plain", "tut_contracted"
    MODELS = {
        f"{PLAIN}.sql": view_model(UNSUPPORTED_COLUMNS_SELECT),
        f"{CONTRACTED}.sql": view_model(
            UNSUPPORTED_COLUMNS_SELECT, extra_config=", contract={'enforced': true}"
        ),
    }
    SCHEMA_YML = schema_yml(
        unit_test_yml(PLAIN, EXPECT_ONLY_SCALARS),
        unit_test_yml(CONTRACTED, EXPECT_ONLY_SCALARS),
        models_yml=f"""
models:
  - name: {CONTRACTED}
    config: {{contract: {{enforced: true}}}}
    columns:
      - name: id
        data_type: bigint
      - name: doubled
        data_type: bigint
      - name: tags
        data_type: array<bigint>
      - name: attrs
        data_type: map<bigint, bigint>
""",
    )

    @pytest.mark.parametrize("model", [PLAIN, CONTRACTED])
    def test_passes_when_expect_names_only_the_scalars(
        self, project: TestProjInfo, model: str
    ) -> None:
        self.run_unit_tests(f"test_{model}")


class TestEmptyExpectChecksNoColumn(_TestedModelColumnsTest):
    """With no `expect` rows nothing is cast, so the ARRAY and MAP columns are not checked either."""

    EMPTY = "tut_empty_expect"
    MODELS = {
        f"{EMPTY}.sql": view_model(UNSUPPORTED_COLUMNS_SELECT) + "where val > 100\n"  # no rows out
    }
    SCHEMA_YML = f"""
unit_tests:
  - name: test_{EMPTY}
    model: {EMPTY}
    given:
      - input: ref('{SOURCE}')
        rows:
          - {GIVEN_ROW}
    expect:
      rows: []
"""

    def test_passes_when_the_model_returns_no_rows(self, project: TestProjInfo) -> None:
        results = run_dbt(["test", "--select", "test_type:unit"])

        (result,) = results
        assert result.node.name == f"test_{self.EMPTY}"
        assert result.status == "pass"


PK_SOURCE = "tut_pk_source"
# `id` is a primary key, so the dry run reports it as `BIGINT NOT NULL`.
PK_SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
id BIGINT NOT NULL,
val BIGINT,
ts TIMESTAMP(3),  -- the shared given row supplies it
PRIMARY KEY (id) NOT ENFORCED
"""


class TestPrimaryKeyColumnNamedInExpect(_TestedModelColumnsTest):
    MODEL = "tut_pk"
    SOURCES = {f"{PK_SOURCE}.sql": PK_SOURCE_SQL}
    MODELS = {f"{MODEL}.sql": view_model("id, val * 2 as doubled", source=PK_SOURCE)}
    SCHEMA_YML = schema_yml(unit_test_yml(MODEL, EXPECT_ONLY_SCALARS, source=PK_SOURCE))

    @pytest.fixture
    def spied_sql(self, monkeypatch: pytest.MonkeyPatch) -> dict[str, list]:
        """Record the schema every dry run reports and the SQL of every submitted statement."""
        recorded: dict[str, list] = {"schemas": [], "statements": []}
        real_dry_run = ConfluentConnectionManager.dry_run_schema
        real_add_query = ConfluentConnectionManager.add_query

        def dry_run(
            manager: ConfluentConnectionManager, sql: str, *args, **kwargs
        ) -> Schema | None:
            schema = real_dry_run(manager, sql, *args, **kwargs)
            if not is_fixture_check(sql):  # only the tested model's own query
                recorded["schemas"].append(schema)
            return schema

        def add_query(manager: ConfluentConnectionManager, sql: str, *args, **kwargs):
            recorded["statements"].append(sql)
            return real_add_query(manager, sql, *args, **kwargs)

        monkeypatch.setattr(ConfluentConnectionManager, "dry_run_schema", dry_run)
        monkeypatch.setattr(ConfluentConnectionManager, "add_query", add_query)
        return recorded

    def test_passes_and_casts_to_plain_bigint(
        self, project: TestProjInfo, spied_sql: dict[str, list]
    ) -> None:
        self.run_unit_tests()

        # The trigger: the dry run reports the primary key as NOT NULL ...
        (schema,) = spied_sql["schemas"]
        id_column = next(column for column in schema.columns if column.name == "id")
        assert id_column.type.nullable is False
        # ... yet the expected row is cast to BIGINT, never `BIGINT NOT NULL`.
        casts = [
            match
            for sql in spied_sql["statements"]
            for match in re.findall(r"cast\([^)]*\bas\s+([^)]*)\)", sql, flags=re.IGNORECASE)
        ]
        assert any(cast_type.strip().upper() == "BIGINT" for cast_type in casts), casts
        assert not any("NOT NULL" in cast_type.upper() for cast_type in casts), casts


# The fragments the unsupported-type error must carry when `expect` names a constructed column.
SAYS_NOTHING_CAN_BE_CAST = "no YAML value can be cast"
ADVISES_OMITTING = "omit"
SUGGESTS_CONTRACT = "contract"


def assert_unsupported_type_error(
    message: str, column: str, type_root: str, forbid_parser_error: bool = True
) -> None:
    assert f"'{column}'" in message
    assert type_root in message
    assert SAYS_NOTHING_CAN_BE_CAST in message
    assert ADVISES_OMITTING in message
    assert SUGGESTS_CONTRACT not in message.lower()
    if forbid_parser_error:
        assert "parse" not in message.lower()


class _ConstructedColumnNamedInExpect(_TestedModelColumnsTest):
    """The tested model selects one constructed column that `expect` names. Subclasses set the
    trigger: the column's SELECT expression, its dry-run type root, and the `expect` row."""

    COLUMN_NAME = "constructed"
    COLUMN_SELECT: str  # a SELECT expression over the given input's `id` / `val`
    TYPE_ROOT: str  # as the dry run reports it
    EXPECT_ROW: str
    EXTRA_CONFIG = ""
    MODEL = "tut_named"

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        select_list = f"id, {self.COLUMN_SELECT} as {self.COLUMN_NAME}"
        yield {
            **self.SOURCES,
            f"{self.MODEL}.sql": view_model(select_list, extra_config=self.EXTRA_CONFIG),
            "schema.yml": schema_yml(unit_test_yml(self.MODEL, self.EXPECT_ROW)),
        }

    def test_fails_with_the_unsupported_type_error(self, project: TestProjInfo) -> None:
        results = run_dbt(["test", "--select", "test_type:unit"], expect_pass=False)

        (result,) = results
        assert_unsupported_type_error(result.message, self.COLUMN_NAME, self.TYPE_ROOT)


class TestArrayNamedInExpect(_ConstructedColumnNamedInExpect):
    COLUMN_SELECT = "array[id, val]"
    TYPE_ROOT = "ARRAY"
    EXPECT_ROW = "{id: 1, constructed: [1, 3]}"


class TestMapNamedInExpect(_ConstructedColumnNamedInExpect):
    COLUMN_SELECT = "map[id, val]"
    TYPE_ROOT = "MAP"
    EXPECT_ROW = "{id: 1, constructed: {1: 3}}"


class TestRowNamedInExpect(_ConstructedColumnNamedInExpect):
    COLUMN_SELECT = "row(id, val)"
    TYPE_ROOT = "ROW"
    EXPECT_ROW = "{id: 1, constructed: {EXPR$0: 1, EXPR$1: 3}}"


class TestIntervalDayTimeNamedInExpect(_ConstructedColumnNamedInExpect):
    COLUMN_SELECT = "interval '1' day"
    TYPE_ROOT = "INTERVAL_DAY_TIME"
    EXPECT_ROW = "{id: 1, constructed: '1 00:00:00'}"


class TestIntervalYearMonthNamedInExpect(_ConstructedColumnNamedInExpect):
    COLUMN_SELECT = "interval '1' month"
    TYPE_ROOT = "INTERVAL_YEAR_MONTH"
    EXPECT_ROW = "{id: 1, constructed: '0-1'}"


class TestMultisetNamedInExpect(_ConstructedColumnNamedInExpect):
    # A multiset is only producible as an aggregate, so the view groups by `id`.
    COLUMN_SELECT = "collect(val)"
    TYPE_ROOT = "MULTISET"
    EXPECT_ROW = "{id: 1, constructed: {3: 1}}"
    EXTRA_CONFIG = ""

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        sql = view_model(f"id, {self.COLUMN_SELECT} as {self.COLUMN_NAME}") + " group by id"
        yield {
            **self.SOURCES,
            f"{self.MODEL}.sql": sql,
            "schema.yml": schema_yml(unit_test_yml(self.MODEL, self.EXPECT_ROW)),
        }


# The fragments the no-DDL-spelling error must carry, and the words it must not.
SAYS_NO_DDL_SPELLING = "no Flink DDL spelling"
SUGGESTS_CASTING = "Cast it to a supported type"
NOT_IN_NO_DDL_SPELLING_ERROR = ("expect", "contract", "yaml", "parse")


class TestVariantNamedInExpect(_ConstructedColumnNamedInExpect):
    """VARIANT stands in for the types with no Flink DDL spelling: no query can produce `RAW` or
    `TIMESTAMP_WITH_TIME_ZONE` (the dry run rejects them or reports other types), so the unit
    tests in test_column_types.py cover those, and this is the only live proof of the path."""

    COLUMN_SELECT = "parse_json('1')"
    TYPE_ROOT = "VARIANT"
    EXPECT_ROW = "{id: 1, constructed: 1}"

    def test_fails_with_the_unsupported_type_error(self, project: TestProjInfo) -> None:
        (result,) = run_dbt(["test", "--select", "test_type:unit"], expect_pass=False)

        message = result.message
        assert f"'{self.COLUMN_NAME}'" in message
        assert self.TYPE_ROOT in message
        assert SAYS_NO_DDL_SPELLING in message
        assert SUGGESTS_CASTING in message
        for word in NOT_IN_NO_DDL_SPELLING_ERROR:
            assert word not in message.lower(), message


class TestEnforcedContractDeclaringConstructedTypes(_TestedModelColumnsTest):
    """The contract is never consulted, so declared spellings (`ARRAY<INT>`, `INT ARRAY`) are
    never parsed and the error is the same as without a contract."""

    ANGLE, POSTFIX = "tut_enforced_angle", "tut_enforced_postfix"
    ARRAY_SELECT = "cast(array[1, 2] as array<int>)"
    MODELS = {
        f"{ANGLE}.sql": view_model(
            f"id, {ARRAY_SELECT} as tags", extra_config=", contract={'enforced': true}"
        ),
        f"{POSTFIX}.sql": view_model(
            f"id, {ARRAY_SELECT} as tags", extra_config=", contract={'enforced': true}"
        ),
    }
    EXPECT_ROW = "{id: 1, tags: [1, 2]}"
    SCHEMA_YML = schema_yml(
        unit_test_yml(ANGLE, EXPECT_ROW),
        unit_test_yml(POSTFIX, EXPECT_ROW),
        models_yml=f"""
models:
  - name: {ANGLE}
    config: {{contract: {{enforced: true}}}}
    columns:
      - name: id
        data_type: bigint
      - name: tags
        data_type: ARRAY<INT>
  - name: {POSTFIX}
    config: {{contract: {{enforced: true}}}}
    columns:
      - name: id
        data_type: bigint
      - name: tags
        data_type: INT ARRAY
""",
    )

    @pytest.mark.parametrize("model", [ANGLE, POSTFIX])
    def test_fails_with_the_unsupported_type_error(
        self, project: TestProjInfo, model: str
    ) -> None:
        (result,) = run_dbt(["test", "--select", f"test_{model}"], expect_pass=False)

        assert_unsupported_type_error(result.message, "tags", "ARRAY")


GIVEN_ARRAY_INPUT = "tut_array_input"
# A null-typed ARRAY column is nullable, so the fixture default `cast(null as ARRAY<...>)` can be
# inserted (an `array[...]` literal is NOT NULL).
GIVEN_ARRAY_INPUT_SQL = """
{{ config(materialized='table') }}
select cast(1 as bigint) as id, cast(3 as bigint) as val, cast(null as array<bigint>) as tags
"""
GIVEN_ARRAY_MODEL = "tut_array_given"
GIVEN_ARRAY_MODEL_SQL = f"""
{{{{ config(materialized='view') }}}}
select id, val * 2 as doubled from {{{{ ref('{GIVEN_ARRAY_INPUT}') }}}}
"""

# The unsupported column, as the live input's dry run names and types it.
GIVEN_ARRAY_COLUMN = "tags"
GIVEN_ARRAY_TYPE_ROOT = "ARRAY"
# The fragment saying a `given` row cannot supply the value.
SAYS_GIVEN_CANNOT_SUPPLY = "cannot be supplied"
# The prefix the adapter's exception_handler puts on a confluent_sql (driver) error.
SAYS_DRIVER_ERROR = "confluent_sql error"


def given_array_schema_yml(given_row: str, given_format: str = "dict") -> str:
    """The unit test's schema.yml: `given_row` is a YAML row, for `format: sql` the SQL, or for
    `format: csv` the header and data lines separated by `\\n`."""
    if given_format == "sql":
        rows = f'rows: "{given_row}"'
    elif given_format == "csv":
        rows = "rows: |\n" + "".join(f"          {line}\n" for line in given_row.split("\n"))
    else:
        rows = f"rows:\n          - {given_row}"
    return f"""
unit_tests:
  - name: test_{GIVEN_ARRAY_MODEL}
    model: {GIVEN_ARRAY_MODEL}
    given:
      - input: ref('{GIVEN_ARRAY_INPUT}')
        format: {given_format}
        {rows}
    expect:
      rows:
        - {{id: 1, doubled: 6}}
"""


class _GivenArrayInputTest(ConfluentFixtures):
    """The live `given` input is a table with an ARRAY column, built with `dbt run`; the tested
    model is a view that never names it. Subclasses set the `given` row."""

    GIVEN_ROW: str
    GIVEN_FORMAT = "dict"

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {
            f"{GIVEN_ARRAY_INPUT}.sql": GIVEN_ARRAY_INPUT_SQL,
            f"{GIVEN_ARRAY_MODEL}.sql": GIVEN_ARRAY_MODEL_SQL,
            "schema.yml": given_array_schema_yml(self.GIVEN_ROW, self.GIVEN_FORMAT),
        }

    @pytest.fixture(scope="class", autouse=True)
    def built_input(self, project: TestProjInfo, models: dict[str, str]) -> None:
        run_dbt(["run", "--select", GIVEN_ARRAY_INPUT])


class TestGivenRowSuppliesUnsupportedColumn(_GivenArrayInputTest):
    GIVEN_ROW = "{id: 1, val: 3, tags: [1, 2]}"

    def test_fails_naming_the_column_not_a_parser_error(self, project: TestProjInfo) -> None:
        (result,) = run_dbt(["test", "--select", "test_type:unit"], expect_pass=False)

        message = result.message
        assert f"'{GIVEN_ARRAY_COLUMN}'" in message
        assert GIVEN_ARRAY_TYPE_ROOT in message
        assert SAYS_GIVEN_CANNOT_SUPPLY in message
        assert "parse" not in message.lower()
        assert SUGGESTS_CONTRACT not in message.lower()


class TestCsvGivenRowSuppliesUnsupportedColumn(_GivenArrayInputTest):
    GIVEN_FORMAT = "csv"
    GIVEN_ROW = f"id,val,{GIVEN_ARRAY_COLUMN}\n1,3,x"

    def test_fails_naming_the_column_not_a_parser_error(self, project: TestProjInfo) -> None:
        (result,) = run_dbt(["test", "--select", "test_type:unit"], expect_pass=False)

        message = result.message
        assert f"'{GIVEN_ARRAY_COLUMN}'" in message
        assert GIVEN_ARRAY_TYPE_ROOT in message
        assert SAYS_GIVEN_CANNOT_SUPPLY in message


class TestGivenRowsOmitUnsupportedColumn(_GivenArrayInputTest):
    GIVEN_ROW = "{id: 1, val: 3}"

    def test_passes_since_the_column_defaults_to_null(self, project: TestProjInfo) -> None:
        run_dbt(["test", "--select", "test_type:unit"])


class TestSqlFixtureSuppliesArrayColumn(_GivenArrayInputTest):
    """A `format: sql` fixture can supply a constructed value with an explicit cast, which a YAML
    row cannot, so it is not refused."""

    GIVEN_FORMAT = "sql"
    GIVEN_ROW = (
        "select cast(1 as bigint) as id, cast(3 as bigint) as val, "
        "cast(array[1, 2] as array<bigint>) as tags"
    )

    def test_passes_since_its_insert_is_valid(self, project: TestProjInfo) -> None:
        run_dbt(["test", "--select", "test_type:unit"])


class TestSqlFixtureFailureIsFlinksOwn(_GivenArrayInputTest):
    """A `format: sql` fixture is never checked: when its own SQL is wrong, even about the
    constructed column, Flink's error is the one reported."""

    GIVEN_FORMAT = "sql"
    GIVEN_ROW = (
        "select cast(1 as bigint) as id, cast(3 as bigint) as val, "
        "cast('x' as array<bigint>) as tags"
    )

    def test_fails_with_flinks_error(self, project: TestProjInfo) -> None:
        (result,) = run_dbt(["test", "--select", "test_type:unit"], expect_pass=False)

        # An error, not a row mismatch (a "fail"), and the driver's, not our refusal.
        assert result.status.name == "Error", result.message
        assert SAYS_DRIVER_ERROR in result.message, result.message
        assert SAYS_GIVEN_CANNOT_SUPPLY not in result.message
