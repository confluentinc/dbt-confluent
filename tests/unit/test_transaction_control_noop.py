"""Unit tests for the bare `commit` / `begin` no-op in ConfluentConnectionManager.execute.

dbt-core's `run_hooks` emits a literal `commit;` before `transaction: false` hooks. Flink SQL has
no such statement, so `execute` must answer it without submitting anything.
"""

from unittest.mock import MagicMock

import pytest

from dbt.adapters.confluent.connections import ConfluentConnectionManager


def execute(sql: str) -> tuple[MagicMock, object]:
    """Run `execute` on a mocked manager; return the mock (to inspect submissions) and the response."""
    manager = MagicMock(spec=ConfluentConnectionManager)
    manager.add_query.return_value = (MagicMock(), MagicMock())
    response, _ = ConfluentConnectionManager.execute(manager, sql)
    return manager, response


@pytest.mark.parametrize(
    "sql",
    [
        "commit;",
        "commit",
        "COMMIT;",
        "  Commit ;  ",
        "\n        commit;\n      ",  # as rendered from a `{% call statement %}` block
        "begin",
        "BEGIN;",
    ],
)
def test_bare_commit_or_begin_is_not_submitted(sql: str):
    manager, response = execute(sql)

    manager.add_query.assert_not_called()
    assert str(response) == "NOOP"


@pytest.mark.parametrize(
    "sql",
    [
        "select 1",
        "show catalogs /* commit; */",
        "insert into committed values (1)",
        "begin_date",
        "commit; select 1",
    ],
)
def test_other_sql_is_still_submitted(sql: str):
    manager, _ = execute(sql)

    manager.add_query.assert_called_once()
