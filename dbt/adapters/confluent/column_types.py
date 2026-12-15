"""Turn a column type from a Flink `sql.dry-run` into a name that `CAST(x AS <name>)` and DDL
accept, and classify the types that have no such name.

Every type root the dry run reports (probed live, 2026-12-05):

  dry-run type root                 class            rendered
  BOOLEAN TINYINT SMALLINT BIGINT   RENDERABLE       unchanged
  FLOAT DOUBLE DATE                 RENDERABLE       unchanged
  INTEGER                           RENDERABLE       INTEGER (INT is also valid)
  DECIMAL                           RENDERABLE       DECIMAL(p, s)
  CHAR VARCHAR BINARY VARBINARY     RENDERABLE       NAME(length), length kept
  TIME_WITHOUT_TIME_ZONE            RENDERABLE       TIME(p)
  TIMESTAMP_WITHOUT_TIME_ZONE       RENDERABLE       TIMESTAMP(p)
  TIMESTAMP_WITH_LOCAL_TIME_ZONE    RENDERABLE       TIMESTAMP_LTZ(p)
  ARRAY MAP ROW MULTISET            CONSTRUCTED      castable only from a constructed value,
                                                     never from a YAML scalar
  INTERVAL_YEAR_MONTH               CONSTRUCTED      INTERVAL is not a DDL column type
  INTERVAL_DAY_TIME                 CONSTRUCTED      "
  TIMESTAMP_WITH_TIME_ZONE          NO_DDL_SPELLING  `WITH TIME ZONE` is a parse error
  RAW                               NO_DDL_SPELLING  rejected: "RAW types are not supported"
  VARIANT                           NO_DDL_SPELLING  CAST accepts it, but DDL rejects it
  anything else                     ValueError       a type newer than this table
                                                     (`get_ddl_type` and `castable_type` turn it
                                                     into an UnknownColumnTypeError naming the
                                                     column)

Roots left out of the table because no result schema can contain them (probed live with
`sql.dry-run` on 2026-12-06):

  NULL                Flink rejects an untyped NULL ("Illegal use of 'NULL'") before reporting a
                      schema, and CAST and CREATE TABLE have no NULL type
  DISTINCT_TYPE       Confluent has no user-defined types: CREATE TYPE is a parse error
  STRUCTURED_TYPE     the same, and its UDF docs say "Flink doesn't support user-defined
                      structured types"
  DESCRIPTOR          only a table-function argument; the TUMBLE, HOP, CUMULATE and SESSION
                      output schemas have no such column
  SYMBOL, UNRESOLVED  planner-internal; CAST and CREATE TABLE reject the names

If Confluent ever reports one, `get_ddl_type` raises UnknownColumnTypeError naming the column.

TIMESTAMP(9) and TIMESTAMP_LTZ(9) are accepted by CAST but rejected by DDL (an Avro precision
limit, server-side); they are still spelled as reported.

CAST rejects `CAST(x AS NOT NULL type)` (DDL accepts NOT NULL), so NOT NULL is appended for DDL and stripped for CAST.
Scalar names come from `dry_run_types.display_type`, except the two spellings it shortens for
display, which are overridden here.
"""

from collections.abc import Iterable
from enum import Enum

from confluent_sql.statement import Column
from confluent_sql.types import ColumnTypeDefinition
from dbt_common.exceptions import CompilationError

from dbt.adapters.confluent.dry_run_types import display_type

_NOT_NULL = " NOT NULL"


class TypeClass(Enum):
    RENDERABLE = "renderable"
    CONSTRUCTED = "constructed"
    NO_DDL_SPELLING = "no_ddl_spelling"


class UnsupportedColumnTypeError(CompilationError):
    """A CONSTRUCTED type, which no YAML value can be cast into."""


class NoDdlSpellingError(CompilationError):
    """A type Flink can't spell in DDL or CAST."""


class UnknownColumnTypeError(CompilationError):
    """A type root this module doesn't know, such as one a newer Flink added."""


_RENDERABLE = frozenset(
    {
        "BOOLEAN", "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "DECIMAL", "FLOAT", "DOUBLE",
        "CHAR", "VARCHAR", "BINARY", "VARBINARY", "DATE", "TIME_WITHOUT_TIME_ZONE",
        "TIMESTAMP_WITHOUT_TIME_ZONE", "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
    }
)  # fmt: skip
_CONSTRUCTED = frozenset(
    {"ARRAY", "MAP", "ROW", "MULTISET", "INTERVAL_YEAR_MONTH", "INTERVAL_DAY_TIME"}
)
_NO_DDL_SPELLING = frozenset({"TIMESTAMP_WITH_TIME_ZONE", "RAW", "VARIANT"})


def classify_type(column_type: ColumnTypeDefinition) -> TypeClass:
    """Classify a dry-run type by its root alone. Raises ValueError for an unknown root."""
    root = column_type.type
    if root in _RENDERABLE:
        return TypeClass.RENDERABLE
    if root in _CONSTRUCTED:
        return TypeClass.CONSTRUCTED
    if root in _NO_DDL_SPELLING:
        return TypeClass.NO_DDL_SPELLING
    raise ValueError(f"Unknown Flink type {root!r}; column_types doesn't know how to spell it.")


def _classify_column(column: str, column_type: ColumnTypeDefinition) -> TypeClass:
    """`classify_type`, but an unknown root raises an error that names the column."""
    try:
        return classify_type(column_type)
    except ValueError:
        raise UnknownColumnTypeError(
            f"Column '{column}' has type {column_type.type}, which dbt-confluent doesn't "
            f"recognise, so it can't be used in a unit test. Cast it to a supported type in the "
            f"model's query."
        ) from None


def render_type(column_type: ColumnTypeDefinition) -> str:
    """Spell a RENDERABLE type for DDL, with NOT NULL when it isn't nullable. For CAST, strip the
    NOT NULL with `strip_not_null`. Raises ValueError for any other type."""
    if classify_type(column_type) is not TypeClass.RENDERABLE:
        raise ValueError(f"Flink type {column_type.type} has no DDL spelling to render.")
    if column_type.type == "INTEGER":
        name = "INTEGER"
    elif column_type.type == "TIMESTAMP_WITH_LOCAL_TIME_ZONE":
        name = f"TIMESTAMP_LTZ({column_type.precision})"
    else:
        name = display_type(column_type)
    return name if column_type.nullable else name + _NOT_NULL


def strip_not_null(rendered: str) -> str:
    return rendered.removesuffix(_NOT_NULL)


def get_ddl_type(column: str, column_type: ColumnTypeDefinition) -> str:
    """The DDL spelling of a column's type, with NOT NULL when it isn't nullable. Raises for a type
    that has none."""
    type_class = _classify_column(column, column_type)
    if type_class is TypeClass.CONSTRUCTED:
        raise UnsupportedColumnTypeError(
            f"Column '{column}' has type {column_type.type}, and no YAML value can be cast into "
            f"it. Please omit '{column}' from the unit test's expect rows."
        )
    if type_class is TypeClass.NO_DDL_SPELLING:
        raise NoDdlSpellingError(
            f"Column '{column}' has type {column_type.type}, which has no Flink DDL spelling. "
            f"Cast it to a supported type in the model's query."
        )
    return render_type(column_type)


def castable_type(column: str, column_type: ColumnTypeDefinition) -> str:
    """The type an `expect` column is cast to. Raises for a type that can't be."""
    return strip_not_null(get_ddl_type(column, column_type))


def reject_supplied_constructed_columns(
    columns: Iterable[Column], supplied: Iterable[str]
) -> None:
    """Raise UnsupportedColumnTypeError for a CONSTRUCTED column in `columns` that a `given` row
    supplies (`supplied`, matched case-insensitively): no YAML value can be cast into it.

    Only a known constructed root is refused. An unknown root passes: dbt-core casts the value to
    the type Flink's catalog reports, so Flink decides whether that cast works."""
    supplied_lower = {name.lower() for name in supplied}
    for column in columns:
        if column.name.lower() in supplied_lower and column.type.type in _CONSTRUCTED:
            raise UnsupportedColumnTypeError(
                f"Column '{column.name}' has type {column.type.type}, so a value cannot be "
                f"supplied for it in a `given` row. Please omit '{column.name}' from the row."
            )
