"""Unit tests for column_types: turning a type from a Flink `sql.dry-run` into a name that
`CAST(x AS <name>)` and DDL accept, and classifying the types that have no such name.

API under test (new module `dbt/adapters/confluent/column_types.py`):

    TypeClass                       Enum: RENDERABLE, CONSTRUCTED, NO_DDL_SPELLING
    classify_type(t)                -> TypeClass, from t.type alone
    render_type(t)                  -> str, valid in DDL and, once NOT NULL is stripped, in CAST.
                                       Keeps length/precision/scale. Appends " NOT NULL" when
                                       `not t.nullable`. Raises ValueError for any type that
                                       isn't RENDERABLE.
    strip_not_null(rendered)        -> str, the rendered name without a trailing " NOT NULL"
    get_ddl_type(column, t)         -> str, the scalar-only DDL spelling of a column type: `render_type`
                                       for a RENDERABLE type (NOT NULL kept, so it is DDL-ready).
                                       Raises UnsupportedColumnTypeError for CONSTRUCTED (ARRAY,
                                       MULTISET, MAP, ROW, INTERVAL_*) and NoDdlSpellingError for
                                       NO_DDL_SPELLING (RAW, TIMESTAMP_WITH_TIME_ZONE, VARIANT),
                                       both naming `column`.
    castable_type(column, t)        -> str, strip_not_null(get_ddl_type(column, t)); the type an `expect`
                                       column is cast to. Raises UnsupportedColumnTypeError for
                                       CONSTRUCTED and NoDdlSpellingError for NO_DDL_SPELLING.
    UnsupportedColumnTypeError,
    NoDdlSpellingError              both subclass dbt's CompilationError

`t` is the `ColumnTypeDefinition` that `dry_run_schema` returns for each column. Scalar spellings
come from `dry_run_types._DISPLAY_NAMES` (reused, not duplicated): `render_type` is `display_type`
plus the NOT NULL suffix, for RENDERABLE types.

The expectations below were discovered by live probing (2026-12-05) with `sql.dry-run`:
a query producing each type, then the reported name used in `CAST` and in `CREATE TABLE`
(dry-run, nothing created). `CAST(x AS NOT NULL type)` is a parse error, but DDL accepts NOT NULL.

  dry-run type root                CAST accepts name as reported?  rendered
  BOOLEAN TINYINT SMALLINT         yes                             unchanged
  INTEGER                          yes                             INTEGER (INT also valid)
  BIGINT FLOAT DOUBLE DATE         yes                             unchanged
  DECIMAL (precision, scale)       needs parameters added          DECIMAL(10, 2)
  CHAR/VARCHAR/BINARY/VARBINARY    yes, length kept                CHAR(3), VARCHAR(2147483647)...
  TIME_WITHOUT_TIME_ZONE           NO (unknown identifier)         TIME(3)
  TIMESTAMP_WITHOUT_TIME_ZONE      NO                              TIMESTAMP(3)
  TIMESTAMP_WITH_LOCAL_TIME_ZONE   NO                              TIMESTAMP_LTZ(3)
                                                                   (WITH LOCAL TIME ZONE also valid)
  TIMESTAMP_WITH_TIME_ZONE         NO, and no Flink spelling       NO_DDL_SPELLING
                                   (`WITH TIME ZONE` is a parse error; a query can't produce it)
  RAW                              NO (rejected: "RAW types are   NO_DDL_SPELLING
                                   not supported")
  INTERVAL_YEAR_MONTH,             CAST accepts INTERVAL DAY /     CONSTRUCTED
  INTERVAL_DAY_TIME                YEAR TO MONTH, but DDL rejects
                                   INTERVAL as a column type
  ARRAY MAP ROW MULTISET           castable only from a matching   CONSTRUCTED
                                   constructed value, never from a
                                   YAML scalar (CAST from a string
                                   fails validation)

TIMESTAMP(9) and TIMESTAMP_LTZ(9) are accepted by CAST but rejected by DDL (an Avro precision
limit, server-side); render_type still spells them, since the dry run reports what it reports.

VARIANT is NO_DDL_SPELLING: a query yields it and CAST accepts it, but a CREATE TABLE column of it
is rejected. A type root not listed here raises ValueError from classify_type.
"""

from dataclasses import dataclass, field
from typing import Any

import pytest
from confluent_sql.statement import Column
from confluent_sql.types import ColumnTypeDefinition
from dbt_common.exceptions import CompilationError

from dbt.adapters.confluent.column_types import (
    NoDdlSpellingError,
    TypeClass,
    UnknownColumnTypeError,
    UnsupportedColumnTypeError,
    castable_type,
    classify_type,
    get_ddl_type,
    reject_supplied_constructed_columns,
    render_type,
    strip_not_null,
)

COLUMN = "order_ts"

# The exact fragments the unsupported-type error must contain (and the one it must not).
SAYS_NOTHING_CAN_BE_CAST = "no YAML value can be cast"
ADVISES_OMITTING = "omit"
MENTIONS_EXPECT = "expect"
SUGGESTS_CONTRACT = "contract"
# The fragments the no-DDL-spelling error must contain; it must not borrow the constructed-type
# error's `expect` / "YAML" / contract wording.
SAYS_NO_DDL_SPELLING = "no Flink DDL spelling"
SUGGESTS_CASTING = "Cast it to a supported type"


@dataclass(frozen=True)
class Case:
    """A dry-run type root, the parameters the dry run reports for it, and, for a RENDERABLE
    type, its rendered name when nullable."""

    root: str
    parameters: dict[str, Any] = field(default_factory=dict)
    rendered: str = ""

    def column_type(self, nullable: bool = True) -> ColumnTypeDefinition:
        # Parsed from dry-run-shaped JSON, as the adapter gets it.
        return ColumnTypeDefinition.from_response(
            {"type": self.root, "nullable": nullable, **self.parameters}
        )

    def __repr__(self) -> str:
        return self.rendered or self.root


def _int_json() -> dict[str, Any]:
    return {"type": "INTEGER", "nullable": True}


RENDERABLE = [
    Case("BOOLEAN", rendered="BOOLEAN"),
    Case("TINYINT", rendered="TINYINT"),
    Case("SMALLINT", rendered="SMALLINT"),
    Case("INTEGER", rendered="INTEGER"),
    Case("BIGINT", rendered="BIGINT"),
    Case("DECIMAL", {"precision": 10, "scale": 2}, "DECIMAL(10, 2)"),
    Case("DECIMAL", {"precision": 10, "scale": 0}, "DECIMAL(10, 0)"),
    Case("DECIMAL", {"precision": 38, "scale": 18}, "DECIMAL(38, 18)"),
    Case("FLOAT", rendered="FLOAT"),
    Case("DOUBLE", rendered="DOUBLE"),
    Case("CHAR", {"length": 3}, "CHAR(3)"),
    Case("CHAR", {"length": 1}, "CHAR(1)"),
    Case("VARCHAR", {"length": 10}, "VARCHAR(10)"),
    Case("VARCHAR", {"length": 2147483647}, "VARCHAR(2147483647)"),  # how STRING is reported
    Case("BINARY", {"length": 3}, "BINARY(3)"),
    Case("VARBINARY", {"length": 10}, "VARBINARY(10)"),
    Case("VARBINARY", {"length": 2147483647}, "VARBINARY(2147483647)"),  # how BYTES is reported
    Case("DATE", rendered="DATE"),
    Case("TIME_WITHOUT_TIME_ZONE", {"precision": 0}, "TIME(0)"),
    Case("TIME_WITHOUT_TIME_ZONE", {"precision": 3}, "TIME(3)"),
    Case("TIMESTAMP_WITHOUT_TIME_ZONE", {"precision": 6}, "TIMESTAMP(6)"),
    Case("TIMESTAMP_WITHOUT_TIME_ZONE", {"precision": 3}, "TIMESTAMP(3)"),
    Case("TIMESTAMP_WITHOUT_TIME_ZONE", {"precision": 9}, "TIMESTAMP(9)"),
    Case("TIMESTAMP_WITH_LOCAL_TIME_ZONE", {"precision": 6}, "TIMESTAMP_LTZ(6)"),
    Case("TIMESTAMP_WITH_LOCAL_TIME_ZONE", {"precision": 3}, "TIMESTAMP_LTZ(3)"),
]

CONSTRUCTED = [
    Case("ARRAY", {"element_type": _int_json()}),
    Case("MULTISET", {"element_type": _int_json()}),
    Case("MAP", {"key_type": _int_json(), "value_type": _int_json()}),
    Case("ROW", {"fields": [{"name": "a", "field_type": _int_json()}]}),
    Case("INTERVAL_YEAR_MONTH", {"precision": 2, "resolution": "MONTH"}),
    Case(
        "INTERVAL_DAY_TIME",
        {"precision": 2, "fractional_precision": 3, "resolution": "SECOND"},
    ),
]

NO_DDL_SPELLING = [
    Case("TIMESTAMP_WITH_TIME_ZONE", {"precision": 3}),
    Case("RAW", {"class_name": "java.lang.Object"}),
    Case("VARIANT"),  # CAST accepts it, but DDL rejects it
]


@pytest.mark.parametrize("case", RENDERABLE)
def test_renderable_types_render_with_parameters_kept(case: Case) -> None:
    column_type = case.column_type()

    assert classify_type(column_type) is TypeClass.RENDERABLE
    assert render_type(column_type) == case.rendered


@pytest.mark.parametrize("case", RENDERABLE)
def test_not_null_is_spelled_for_ddl_and_stripped_for_cast(case: Case) -> None:
    column_type = case.column_type(nullable=False)

    assert render_type(column_type) == f"{case.rendered} NOT NULL"
    assert castable_type(COLUMN, column_type) == case.rendered


@pytest.mark.parametrize("case", RENDERABLE)
def test_castable_type_of_a_nullable_column_is_the_rendered_name(case: Case) -> None:
    assert castable_type(COLUMN, case.column_type()) == case.rendered


def test_timestamp_precision_is_kept_not_defaulted() -> None:
    column_type = Case("TIMESTAMP_WITHOUT_TIME_ZONE", {"precision": 3}).column_type()

    assert render_type(column_type) == "TIMESTAMP(3)"


@pytest.mark.parametrize(
    ("rendered", "stripped"),
    [
        ("BIGINT NOT NULL", "BIGINT"),
        ("TIMESTAMP(3) NOT NULL", "TIMESTAMP(3)"),
        ("TIMESTAMP_LTZ(3) NOT NULL", "TIMESTAMP_LTZ(3)"),
        ("BIGINT", "BIGINT"),
        ("DECIMAL(10, 2)", "DECIMAL(10, 2)"),
    ],
)
def test_strip_not_null(rendered: str, stripped: str) -> None:
    assert strip_not_null(rendered) == stripped


@pytest.mark.parametrize("case", CONSTRUCTED)
def test_constructed_types_are_classified_constructed(case: Case) -> None:
    assert classify_type(case.column_type()) is TypeClass.CONSTRUCTED


@pytest.mark.parametrize("case", NO_DDL_SPELLING)
def test_types_without_a_ddl_spelling_are_classified_so(case: Case) -> None:
    assert classify_type(case.column_type()) is TypeClass.NO_DDL_SPELLING


@pytest.mark.parametrize("case", [*CONSTRUCTED, *NO_DDL_SPELLING])
def test_render_type_refuses_what_has_no_spelling(case: Case) -> None:
    with pytest.raises(ValueError):
        render_type(case.column_type())


@pytest.mark.parametrize("case", CONSTRUCTED)
def test_constructed_type_error_names_column_and_type_and_says_to_omit_it(case: Case) -> None:
    with pytest.raises(UnsupportedColumnTypeError) as error:
        castable_type(COLUMN, case.column_type())

    message = str(error.value)
    assert COLUMN in message
    assert case.root in message
    assert SAYS_NOTHING_CAN_BE_CAST in message
    assert ADVISES_OMITTING in message
    assert MENTIONS_EXPECT in message
    assert SUGGESTS_CONTRACT not in message.lower()


def test_constructed_type_error_is_a_compilation_error() -> None:
    with pytest.raises(CompilationError):
        castable_type(COLUMN, CONSTRUCTED[0].column_type())


@pytest.mark.parametrize("case", NO_DDL_SPELLING)
@pytest.mark.parametrize("nullable", [True, False])
def test_no_ddl_spelling_error_suggests_casting_in_the_query(case: Case, nullable: bool) -> None:
    with pytest.raises(NoDdlSpellingError) as error:
        castable_type(COLUMN, case.column_type(nullable))

    message = str(error.value)
    assert COLUMN in message
    assert case.root in message
    assert SAYS_NO_DDL_SPELLING in message
    assert SUGGESTS_CASTING in message
    assert "query" in message
    assert MENTIONS_EXPECT not in message.lower()
    assert SUGGESTS_CONTRACT not in message.lower()
    assert "YAML" not in message


@pytest.mark.parametrize("case", NO_DDL_SPELLING)
def test_no_ddl_spelling_error_is_not_the_constructed_type_error(case: Case) -> None:
    with pytest.raises(NoDdlSpellingError) as error:
        castable_type(COLUMN, case.column_type())

    assert not isinstance(error.value, UnsupportedColumnTypeError)
    message = str(error.value)
    assert SAYS_NOTHING_CAN_BE_CAST not in message
    assert ADVISES_OMITTING not in message


def test_unknown_type_root_is_a_value_error() -> None:
    with pytest.raises(ValueError, match="FUTURE_TYPE"):
        classify_type(Case("FUTURE_TYPE").column_type())


def test_the_two_unsupported_errors_are_distinct() -> None:
    assert not issubclass(NoDdlSpellingError, UnsupportedColumnTypeError)
    assert not issubclass(UnsupportedColumnTypeError, NoDdlSpellingError)
    assert issubclass(NoDdlSpellingError, CompilationError)


def test_constructed_error_is_the_same_whether_or_not_the_type_is_nullable() -> None:
    array = Case("ARRAY", {"element_type": _int_json()})

    with pytest.raises(UnsupportedColumnTypeError):
        castable_type(COLUMN, array.column_type())
    with pytest.raises(UnsupportedColumnTypeError):
        castable_type(COLUMN, array.column_type(nullable=False))


@pytest.mark.parametrize("case", CONSTRUCTED)
def test_constructed_type_error_is_unchanged_by_not_null(case: Case) -> None:
    with pytest.raises(UnsupportedColumnTypeError) as nullable:
        castable_type(COLUMN, case.column_type())
    with pytest.raises(UnsupportedColumnTypeError) as not_null:
        castable_type(COLUMN, case.column_type(nullable=False))

    assert str(nullable.value) == str(not_null.value)


@pytest.mark.parametrize("case", RENDERABLE)
def test_scalars_are_accepted_and_never_raise_the_unsupported_error(case: Case) -> None:
    for nullable in (True, False):
        assert castable_type(COLUMN, case.column_type(nullable)) == case.rendered


# get_ddl_type: the scalar-only DDL type, with NOT NULL kept.


@pytest.mark.parametrize("case", RENDERABLE)
def test_ddl_type_of_a_nullable_scalar_has_no_not_null(case: Case) -> None:
    assert get_ddl_type(COLUMN, case.column_type(nullable=True)) == case.rendered


@pytest.mark.parametrize("case", RENDERABLE)
def test_ddl_type_of_a_non_nullable_scalar_spells_not_null(case: Case) -> None:
    assert get_ddl_type(COLUMN, case.column_type(nullable=False)) == f"{case.rendered} NOT NULL"


@pytest.mark.parametrize(
    ("case", "length_or_precision"),
    [
        (Case("CHAR", {"length": 7}), "CHAR(7)"),
        (Case("VARBINARY", {"length": 12}), "VARBINARY(12)"),
        (Case("DECIMAL", {"precision": 20, "scale": 5}), "DECIMAL(20, 5)"),
        (Case("TIME_WITHOUT_TIME_ZONE", {"precision": 2}), "TIME(2)"),
        (Case("TIMESTAMP_WITHOUT_TIME_ZONE", {"precision": 5}), "TIMESTAMP(5)"),
        (Case("TIMESTAMP_WITH_LOCAL_TIME_ZONE", {"precision": 4}), "TIMESTAMP_LTZ(4)"),
    ],
)
def test_ddl_type_keeps_length_precision_and_scale(case: Case, length_or_precision: str) -> None:
    assert get_ddl_type(COLUMN, case.column_type()) == length_or_precision
    assert get_ddl_type(COLUMN, case.column_type(nullable=False)) == (
        f"{length_or_precision} NOT NULL"
    )


@pytest.mark.parametrize("case", RENDERABLE)
@pytest.mark.parametrize("nullable", [True, False])
def test_castable_type_is_the_ddl_type_without_not_null(case: Case, nullable: bool) -> None:
    column_type = case.column_type(nullable)

    assert castable_type(COLUMN, column_type) == strip_not_null(get_ddl_type(COLUMN, column_type))


@pytest.mark.parametrize("case", CONSTRUCTED)
@pytest.mark.parametrize("nullable", [True, False])
def test_ddl_type_rejects_every_constructed_root_naming_the_column(
    case: Case, nullable: bool
) -> None:
    with pytest.raises(UnsupportedColumnTypeError) as error:
        get_ddl_type(COLUMN, case.column_type(nullable))

    assert COLUMN in str(error.value)
    assert case.root in str(error.value)


@pytest.mark.parametrize("case", NO_DDL_SPELLING)
@pytest.mark.parametrize("nullable", [True, False])
def test_ddl_type_rejects_every_type_without_a_ddl_spelling_naming_the_column(
    case: Case, nullable: bool
) -> None:
    with pytest.raises(NoDdlSpellingError) as error:
        get_ddl_type(COLUMN, case.column_type(nullable))

    assert COLUMN in str(error.value)
    assert case.root in str(error.value)
    assert SAYS_NO_DDL_SPELLING in str(error.value)


@pytest.mark.parametrize("case", [*CONSTRUCTED, *NO_DDL_SPELLING])
def test_ddl_type_rejection_is_not_the_bare_value_error_of_render_type(case: Case) -> None:
    with pytest.raises(CompilationError):
        get_ddl_type(COLUMN, case.column_type())


# A type root column_types doesn't know (one Flink added after this table was written): the
# message names the column and the type, and it is a CompilationError like the other two.
UNKNOWN_ROOT = "FUTURE_TYPE"


def test_ddl_type_of_an_unknown_type_root_names_the_column_and_type() -> None:
    with pytest.raises(UnknownColumnTypeError) as error:
        get_ddl_type(COLUMN, Case(UNKNOWN_ROOT).column_type())

    assert COLUMN in str(error.value)
    assert UNKNOWN_ROOT in str(error.value)


def test_castable_type_of_an_unknown_type_root_names_the_column_and_type() -> None:
    with pytest.raises(UnknownColumnTypeError, match=f"{COLUMN}.*{UNKNOWN_ROOT}"):
        castable_type(COLUMN, Case(UNKNOWN_ROOT).column_type())


def test_unknown_type_error_is_a_compilation_error_distinct_from_the_other_two() -> None:
    assert issubclass(UnknownColumnTypeError, CompilationError)
    assert not issubclass(UnknownColumnTypeError, UnsupportedColumnTypeError)
    assert not issubclass(UnknownColumnTypeError, NoDdlSpellingError)


def test_a_given_row_supplying_a_column_of_an_unknown_type_root_names_it() -> None:
    column = Column(name=COLUMN, type=Case(UNKNOWN_ROOT).column_type())

    with pytest.raises(UnknownColumnTypeError, match=f"{COLUMN}.*{UNKNOWN_ROOT}"):
        reject_supplied_constructed_columns([column], [COLUMN])


def test_a_given_row_not_supplying_a_column_of_an_unknown_type_root_is_fine() -> None:
    column = Column(name=COLUMN, type=Case(UNKNOWN_ROOT).column_type())

    reject_supplied_constructed_columns([column], [])
