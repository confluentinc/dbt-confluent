r"""Every Flink type root is accounted for: classified by `column_types`, and covered by the unit
tests and, where a query can produce it, the functional tests.

`flink_type_roots.json` lists every `LogicalTypeRoot` constant in Apache Flink's source, at the
release tag in its `source` field. That tag stands in for Confluent's build of Flink, which can
carry roots backported from a newer upstream release than its own base version (its 2.0-based
build has 2.1's VARIANT), so pin the newest release whose roots Confluent's runtime has picked up.
A root Flink adds fails these tests until someone classifies it or lists it under
`CANNOT_REACH_A_RESULT_SCHEMA`. To regenerate it, or to check a newer release by changing the tag,
run from the repository root:

    SRC=https://raw.githubusercontent.com/apache/flink/release-2.1.0/flink-table/flink-table-common/src/main/java/org/apache/flink/table/types/logical/LogicalTypeRoot.java
    curl -fsSL "$SRC" | grep -oE '^    [A-Z_]+\(' | tr -d ' (' \
      | jq -nR --arg source "$SRC" '{source: $source, roots: ([inputs] | sort)}' \
      > tests/unit/flink_type_roots.json
"""

import json
from pathlib import Path

import pytest
from confluent_sql.types import ColumnTypeDefinition

from dbt.adapters.confluent.column_types import TypeClass, classify_type
from tests.functional.adapter import test_unit_unsupported_types as unsupported_types_tests
from tests.functional.adapter.test_ddl_type_round_trip import SCALAR_DDL_TYPES
from tests.unit.test_column_types import CONSTRUCTED, NO_DDL_SPELLING, RENDERABLE

FIXTURE = json.loads(Path(__file__).with_name("flink_type_roots.json").read_text())
ALL_ROOTS: list[str] = FIXTURE["roots"]

# Roots `classify_type` doesn't know, so it raises ValueError. Each was probed live with
# `sql.dry-run` on 2026-12-06: no query's result schema can contain one. If Confluent ever reports
# one, `get_ddl_type` raises UnknownColumnTypeError naming the column, which is the cue to
# classify it (and to move it out of this table and into test_column_types.py).
CANNOT_REACH_A_RESULT_SCHEMA = {
    "NULL": "Flink rejects an untyped NULL before it reports a schema ('Illegal use of NULL'), "
    "and CAST and CREATE TABLE have no NULL type (a parse error)",
    "DISTINCT_TYPE": "Confluent has no user-defined types: CREATE TYPE is a parse error",
    "STRUCTURED_TYPE": "Confluent has no user-defined types (CREATE TYPE is a parse error), and "
    "its UDF docs say 'Flink doesn't support user-defined structured types'",
    "DESCRIPTOR": "only a table-function argument: the TUMBLE, HOP, CUMULATE and SESSION output "
    "schemas hold no DESCRIPTOR column, and CAST and CREATE TABLE reject the name",
    "SYMBOL": "planner-internal: every expression that uses one (TRIM, EXTRACT, TIMESTAMPDIFF, "
    "FLOOR ... TO) reports an ordinary scalar, and CAST and CREATE TABLE reject the name",
    "UNRESOLVED": "planner-internal: an unknown type name is a validation error ('Unknown "
    "identifier'), so it never reaches a result schema",
}

# The spelling of a column type in `CREATE TABLE` -> its dry-run type root, where they differ.
ROOT_OF_SPELLING = {
    "INT": "INTEGER",
    "STRING": "VARCHAR",
    "BYTES": "VARBINARY",
    "TIME": "TIME_WITHOUT_TIME_ZONE",
    "TIMESTAMP": "TIMESTAMP_WITHOUT_TIME_ZONE",
    "TIMESTAMP_LTZ": "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
}

# The functional test that names a column of this type in `expect`, for each root that has none
# of its own in `test_ddl_type_round_trip` and `test_unit_type_coverage`.
FUNCTIONAL_TEST_OF_ROOT = {
    "ARRAY": "TestArrayNamedInExpect",
    "MULTISET": "TestMultisetNamedInExpect",
    "MAP": "TestMapNamedInExpect",
    "ROW": "TestRowNamedInExpect",
    "INTERVAL_YEAR_MONTH": "TestIntervalYearMonthNamedInExpect",
    "INTERVAL_DAY_TIME": "TestIntervalDayTimeNamedInExpect",
    "VARIANT": "TestVariantNamedInExpect",
}
# No functional test, for these reasons (probed live with `sql.dry-run` on 2026-12-06):
NO_FUNCTIONAL_TEST = {
    "TIMESTAMP_WITH_TIME_ZONE": "Flink SQL can't declare, cast to or populate it (a parse error); "
    "Confluent's docs say it appears only as schema metadata",
    "RAW": "CAST and CREATE TABLE reject it ('The use of RAW types is not supported') and no "
    "built-in function returns it; only a UDF with a RAW return type could, and that needs an "
    "uploaded Java artifact",
}


def _class_of(root: str) -> TypeClass:
    # Classification looks at the root alone, so no child types are needed (`from_response` would
    # insist on them for a MAP, ARRAY or ROW).
    return classify_type(ColumnTypeDefinition(type=root, nullable=True))


def _classified_roots(type_class: TypeClass) -> set[str]:
    return {
        root
        for root in ALL_ROOTS
        if root not in CANNOT_REACH_A_RESULT_SCHEMA and _class_of(root) is type_class
    }


UNUSABLE_ROOTS = sorted(
    _classified_roots(TypeClass.CONSTRUCTED) | _classified_roots(TypeClass.NO_DDL_SPELLING)
)


def _root_of_spelling(ddl_type: str) -> str:
    name = ddl_type.split("(")[0]
    return ROOT_OF_SPELLING.get(name, name)


def test_the_fixture_is_not_empty_and_has_no_duplicates() -> None:
    assert ALL_ROOTS
    assert len(ALL_ROOTS) == len(set(ALL_ROOTS))


@pytest.mark.parametrize("root", ALL_ROOTS)
def test_every_root_is_classified_or_listed_as_unclassified(root: str) -> None:
    if root in CANNOT_REACH_A_RESULT_SCHEMA:
        with pytest.raises(ValueError):
            _class_of(root)
    else:
        _class_of(root)  # raises ValueError for a root column_types doesn't know


def test_every_unclassified_entry_is_a_root_in_the_fixture() -> None:
    assert set(CANNOT_REACH_A_RESULT_SCHEMA) <= set(ALL_ROOTS)


@pytest.mark.parametrize(
    ("type_class", "cases"),
    [
        (TypeClass.RENDERABLE, RENDERABLE),
        (TypeClass.CONSTRUCTED, CONSTRUCTED),
        (TypeClass.NO_DDL_SPELLING, NO_DDL_SPELLING),
    ],
    ids=lambda value: value.name if isinstance(value, TypeClass) else "",
)
def test_unit_tests_cover_every_classified_root_and_no_other(
    type_class: TypeClass, cases: list
) -> None:
    assert {case.root for case in cases} == _classified_roots(type_class)


def test_the_ddl_round_trip_and_all_types_tests_cover_every_renderable_root() -> None:
    covered = {_root_of_spelling(ddl_type) for ddl_type in SCALAR_DDL_TYPES}
    assert covered == _classified_roots(TypeClass.RENDERABLE)


@pytest.mark.parametrize("root", UNUSABLE_ROOTS)
def test_every_unusable_root_has_a_functional_test_or_a_reason_it_has_none(root: str) -> None:
    assert (root in FUNCTIONAL_TEST_OF_ROOT) != (root in NO_FUNCTIONAL_TEST)


@pytest.mark.parametrize("root", sorted(FUNCTIONAL_TEST_OF_ROOT))
def test_the_functional_test_named_for_a_root_exists(root: str) -> None:
    assert hasattr(unsupported_types_tests, FUNCTIONAL_TEST_OF_ROOT[root])
