"""Every Flink type root is accounted for: classified by `column_types`, and covered by the unit
tests and, where a query can produce it, the functional tests.

`flink_type_roots.json` lists every `LogicalTypeRoot` in Confluent's build of Flink. Regenerate it
with `tools/LogicalTypeRoots.java` (its header says how). A root Flink adds fails these tests until
someone classifies it or lists it under `UNCLASSIFIED`.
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

# Roots `classify_type` doesn't know, so it raises ValueError. None has been seen in a dry run.
# Classify one (and move its Cases into test_column_types.py) once a probe shows what the dry run
# reports for it.
NEVER_SEEN_IN_A_DRY_RUN = "never seen in a dry run"
UNCLASSIFIED = {
    "NULL": "a bare `select null` may report it; not probed",
    "DISTINCT_TYPE": NEVER_SEEN_IN_A_DRY_RUN + "; needs a user-defined type",
    "STRUCTURED_TYPE": NEVER_SEEN_IN_A_DRY_RUN + "; a UDF returning a POJO might produce it",
    "DESCRIPTOR": NEVER_SEEN_IN_A_DRY_RUN + "; only a table-function argument",
    "SYMBOL": NEVER_SEEN_IN_A_DRY_RUN + "; planner-internal",
    "UNRESOLVED": NEVER_SEEN_IN_A_DRY_RUN + "; planner-internal",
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
# No functional test: no plain query is known to produce these types.
NO_FUNCTIONAL_TEST = {
    "TIMESTAMP_WITH_TIME_ZONE": "a query can't produce it",
    "RAW": "needs a UDF or a Java class; not probed",
}


def _class_of(root: str) -> TypeClass:
    # Classification looks at the root alone, so no child types are needed (`from_response` would
    # insist on them for a MAP, ARRAY or ROW).
    return classify_type(ColumnTypeDefinition(type=root, nullable=True))


def _classified_roots(type_class: TypeClass) -> set[str]:
    return {
        root for root in ALL_ROOTS if root not in UNCLASSIFIED and _class_of(root) is type_class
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
    if root in UNCLASSIFIED:
        with pytest.raises(ValueError):
            _class_of(root)
    else:
        _class_of(root)  # raises ValueError for a root column_types doesn't know


def test_every_unclassified_entry_is_a_root_in_the_fixture() -> None:
    assert set(UNCLASSIFIED) <= set(ALL_ROOTS)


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
