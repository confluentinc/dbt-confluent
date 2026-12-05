"""The functional-test sweep must reclaim a unit test's fixture temp tables.

The unit materialization names each `given` fixture's temp table `__dbt__cte__<input's physical
name>`, so for a namespaced class it is `__dbt__cte__<class prefix><model name>`: it does not
start with the class prefix, and a hard-killed run leaks it unless the sweep looks past the
`__dbt__cte__` marker (as it does for a schema-check temp table's marker).
"""

from unittest.mock import MagicMock

import pytest

from tests.functional.adapter import isolation
from tests.functional.adapter.isolation import relation_prefix

FIXTURE_MARKER = "__dbt__cte__"
SCHEMA_CHECK_MARKER = "__dbt_schema_check__"
THIS_CLASS = "aaaaaa"
OTHER_CLASS = "bbbbbb"
THIS_CLASS_FIXTURE = f"{FIXTURE_MARKER}{relation_prefix(class_hash=THIS_CLASS)}source"
OTHER_CLASS_FIXTURE = f"{FIXTURE_MARKER}{relation_prefix(class_hash=OTHER_CLASS)}source"
UNRELATED_FIXTURE = f"{FIXTURE_MARKER}some_human_table"


@pytest.fixture
def swept_tables(mocker: MagicMock) -> list[str]:
    """Run a sweep for THIS_CLASS over a catalog holding the fixtures above; returns the names
    of the tables it dropped."""
    catalog = {
        "show tables": [
            (THIS_CLASS_FIXTURE,),
            (OTHER_CLASS_FIXTURE,),
            (UNRELATED_FIXTURE,),
        ],
    }
    project = MagicMock()
    project.run_sql.side_effect = lambda sql, fetch=None: catalog.get(sql, [])
    project.adapter.generate_schema_check_temp_name.return_value = SCHEMA_CHECK_MARKER
    project.adapter.connections.get_thread_connection.return_value.handle.list_statements.return_value = []
    project.adapter.connections.get_thread_handle.return_value.get_artifacts_api.return_value.list.return_value = []
    dropped: list[str] = []
    mocker.patch.object(isolation, "_try_drop_table", lambda project, name: dropped.append(name))

    isolation.sweep_test_resources(project, THIS_CLASS, include_stale=False)
    return dropped


def test_sweep_drops_the_classes_fixture_temp_table(swept_tables: list[str]) -> None:
    assert THIS_CLASS_FIXTURE in swept_tables


def test_sweep_leaves_other_classes_and_unrelated_fixtures(swept_tables: list[str]) -> None:
    assert OTHER_CLASS_FIXTURE not in swept_tables
    assert UNRELATED_FIXTURE not in swept_tables
