"""Unit tests for utils.read_until_complete and the time-limit error, with fake cursors."""

from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.exceptions import InterfaceError, RequestTimeoutError
from dbt_common.exceptions import DbtDatabaseError

from dbt.adapters.confluent.utils import (
    TIME_LIMIT_SETTING,
    StatementTimeLimitExceeded,
    read_until_complete,
    stop_statement_best_effort,
)

NEVER = float("inf")
LIMIT_SECS = 30


@pytest.fixture(autouse=True)
def no_sleep(mocker: Any) -> MagicMock:
    return mocker.patch("dbt.adapters.confluent.utils.time.sleep")


def append_only_cursor(batches: list[Any], mocker: Any) -> MagicMock:
    """A cursor whose fetchmany returns `batches` in turn (an exception is raised), reporting
    `may_have_results` until the last batch was handed out, as the driver does at end of results."""
    cursor = mocker.MagicMock()
    cursor.returns_changelog = False
    remaining = list(batches)

    def fetchmany(size: int) -> list:
        batch = remaining.pop(0)
        if isinstance(batch, Exception):
            raise batch
        return batch

    cursor.fetchmany.side_effect = fetchmany
    type(cursor).may_have_results = property(lambda self: bool(remaining))
    return cursor


class TestReadUntilComplete:
    def test_reads_rows_arriving_over_several_polls(
        self, mocker: Any, no_sleep: MagicMock
    ) -> None:
        cursor = append_only_cursor([[(1,)], [], [(2,), (3,)]], mocker)

        assert read_until_complete(cursor, NEVER, LIMIT_SECS) == [(1,), (2,), (3,)]
        # Slept only while a poll came back empty.
        assert no_sleep.call_count == 1

    def test_returns_nothing_at_an_immediate_end_of_results(self, mocker: Any) -> None:
        cursor = append_only_cursor([], mocker)

        assert read_until_complete(cursor, NEVER, LIMIT_SECS) == []
        cursor.fetchmany.assert_not_called()

    def test_retries_a_request_timeout(self, mocker: Any) -> None:
        cursor = append_only_cursor([RequestTimeoutError("slow page"), [(1,)]], mocker)

        assert read_until_complete(cursor, NEVER, LIMIT_SECS) == [(1,)]

    def test_changelog_result_is_the_final_snapshot(self, mocker: Any) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = True
        compressor = cursor.changelog_compressor.return_value
        compressor.get_current_snapshot.side_effect = [[("a", 1)], [("a", 2)], [("a", 2)]]
        flags = iter([True, True, False])
        type(cursor).may_have_results = property(lambda self: next(flags))

        assert read_until_complete(cursor, NEVER, LIMIT_SECS) == [("a", 2)]
        cursor.fetchmany.assert_not_called()

    def test_changelog_rows_that_arrive_with_the_end_of_results_are_kept(
        self, mocker: Any
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = True
        cursor.changelog_compressor.return_value.get_current_snapshot.return_value = [("a", 1)]
        type(cursor).may_have_results = property(lambda self: False)

        assert read_until_complete(cursor, NEVER, LIMIT_SECS) == [("a", 1)]

    def test_the_deadline_stops_the_statement_and_raises_the_time_limit_error(
        self, mocker: Any
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = False
        cursor.statement.name = "dbt-unit-1"
        type(cursor).may_have_results = property(lambda self: True)

        with pytest.raises(StatementTimeLimitExceeded) as excinfo:
            read_until_complete(cursor, deadline=0.0, limit_secs=LIMIT_SECS)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)
        message = str(excinfo.value)
        assert "dbt-unit-1" in message
        assert f"{LIMIT_SECS} s" in message
        assert TIME_LIMIT_SETTING in message
        assert "faker" in message and "ref" in message and "UDF" in message

    def test_the_error_is_a_database_error_so_dbt_reports_an_error_not_a_failure(self) -> None:
        assert issubclass(StatementTimeLimitExceeded, DbtDatabaseError)


class TestStopStatementBestEffort:
    def test_asks_for_a_stop_without_waiting(self) -> None:
        cursor = MagicMock()

        stop_statement_best_effort(cursor)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)

    def test_swallows_a_failing_stop(self) -> None:
        cursor = MagicMock()
        cursor.stop_statement.side_effect = InterfaceError("no statement")

        stop_statement_best_effort(cursor)  # does not raise
