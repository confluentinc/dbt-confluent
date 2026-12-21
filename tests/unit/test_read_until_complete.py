"""Unit tests for utils.read_until_complete and the time-limit error, with fake cursors."""

from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.exceptions import InterfaceError, RequestTimeoutError
from confluent_sql.statement import Phase
from dbt_common.exceptions import DbtDatabaseError

from dbt.adapters.confluent.utils import (
    TIME_LIMIT_SETTING,
    StatementDidNotComplete,
    StatementTimeLimitExceeded,
    read_until_complete,
    stop_statement_best_effort,
)

NEVER = float("inf")
LIMIT_SECS = 30
STATEMENT_NAME = "dbt-unit-1"


@pytest.fixture(autouse=True)
def no_sleep(mocker: Any) -> MagicMock:
    return mocker.patch("dbt.adapters.confluent.utils.time.sleep")


def connection_reporting(phases: list[Phase | Exception], detail: str = "") -> MagicMock:
    """A connection whose get_statement reports `phases` in turn (an exception is raised), the
    last one from then on: the statement's status as refreshed from the server."""
    remaining = list(phases)

    def get_statement(statement: Any) -> MagicMock:
        phase = remaining.pop(0) if len(remaining) > 1 else remaining[0]
        if isinstance(phase, Exception):
            raise phase
        refreshed = MagicMock()
        refreshed.name = STATEMENT_NAME
        refreshed.phase = phase
        refreshed.status = {"detail": detail}
        return refreshed

    connection = MagicMock()
    connection.get_statement.side_effect = get_statement
    return connection


@pytest.fixture
def completed_connection() -> MagicMock:
    return connection_reporting([Phase.COMPLETED])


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
        self, completed_connection: MagicMock, mocker: Any, no_sleep: MagicMock
    ) -> None:
        cursor = append_only_cursor([[(1,)], [], [(2,), (3,)]], mocker)

        assert read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS) == [
            (1,),
            (2,),
            (3,),
        ]
        # Slept only while a poll came back empty.
        assert no_sleep.call_count == 1

    def test_returns_nothing_at_an_immediate_end_of_results(
        self, completed_connection: MagicMock, mocker: Any
    ) -> None:
        cursor = append_only_cursor([], mocker)

        assert read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS) == []
        cursor.fetchmany.assert_not_called()

    def test_retries_a_request_timeout_in_streaming(
        self, completed_connection: MagicMock, mocker: Any
    ) -> None:
        cursor = append_only_cursor([RequestTimeoutError("slow page"), [(1,)]], mocker)
        cursor.is_streaming = True

        assert read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS) == [(1,)]

    def test_changelog_result_is_the_final_snapshot(
        self, completed_connection: MagicMock, mocker: Any
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = True
        compressor = cursor.changelog_compressor.return_value
        compressor.get_current_snapshot.side_effect = [[("a", 1)], [("a", 2)], [("a", 2)]]
        flags = iter([True, True, False])
        type(cursor).may_have_results = property(lambda self: next(flags))

        assert read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS) == [("a", 2)]
        cursor.fetchmany.assert_not_called()

    def test_changelog_rows_that_arrive_with_the_end_of_results_are_kept(
        self, completed_connection: MagicMock, mocker: Any
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = True
        cursor.changelog_compressor.return_value.get_current_snapshot.return_value = [("a", 1)]
        type(cursor).may_have_results = property(lambda self: False)

        assert read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS) == [("a", 1)]

    def test_the_deadline_stops_the_statement_and_raises_the_time_limit_error(
        self, completed_connection: MagicMock, mocker: Any
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = False
        cursor.statement.name = "dbt-unit-1"
        type(cursor).may_have_results = property(lambda self: True)

        with pytest.raises(StatementTimeLimitExceeded) as excinfo:
            read_until_complete(completed_connection, cursor, deadline=0.0, limit_secs=LIMIT_SECS)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)
        message = str(excinfo.value)
        assert "dbt-unit-1" in message
        assert f"{LIMIT_SECS} s" in message
        assert TIME_LIMIT_SETTING in message
        assert "faker" in message and "ref" in message and "UDF" in message

    def test_the_error_is_a_database_error_so_dbt_reports_an_error_not_a_failure(self) -> None:
        assert issubclass(StatementTimeLimitExceeded, DbtDatabaseError)


class TestStatementMustComplete:
    """After end of results, the rows are judged only once the statement is COMPLETED."""

    def test_waits_for_a_running_statement_to_complete(self, mocker: Any) -> None:
        connection = connection_reporting([Phase.RUNNING, Phase.COMPLETED])
        cursor = append_only_cursor([[(1,)]], mocker)

        assert read_until_complete(connection, cursor, NEVER, LIMIT_SECS) == [(1,)]
        assert connection.get_statement.call_count == 2

    @pytest.mark.parametrize("phase", [Phase.STOPPED, Phase.FAILED])
    def test_a_statement_that_ended_otherwise_is_an_error_not_a_verdict(
        self, phase: Phase, mocker: Any
    ) -> None:
        detail = "Statement was stopped by the system"
        connection = connection_reporting([phase], detail=detail)
        cursor = append_only_cursor([[(1,)]], mocker)

        with pytest.raises(StatementDidNotComplete) as excinfo:
            read_until_complete(connection, cursor, NEVER, LIMIT_SECS)

        message = str(excinfo.value)
        assert STATEMENT_NAME in message
        assert phase.value in message
        assert detail in message

    def test_retries_a_status_request_timeout(self, mocker: Any) -> None:
        connection = connection_reporting([RequestTimeoutError("slow status"), Phase.COMPLETED])
        cursor = append_only_cursor([[(1,)]], mocker)

        assert read_until_complete(connection, cursor, NEVER, LIMIT_SECS) == [(1,)]

    def test_a_statement_still_running_at_the_deadline_is_stopped_and_times_out(
        self, mocker: Any
    ) -> None:
        connection = connection_reporting([Phase.RUNNING])
        cursor = append_only_cursor([], mocker)

        with pytest.raises(StatementTimeLimitExceeded):
            read_until_complete(connection, cursor, deadline=0.0, limit_secs=LIMIT_SECS)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)

    def test_the_error_is_a_database_error_so_dbt_reports_an_error_not_a_failure(self) -> None:
        assert issubclass(StatementDidNotComplete, DbtDatabaseError)


def snapshot_cursor(mocker: Any) -> MagicMock:
    """A snapshot cursor. Its fetchall stands for the driver's, which blocks until the results
    end, so it may only be called once the statement has COMPLETED."""
    cursor = mocker.MagicMock()
    cursor.is_streaming = False
    cursor.statement.name = STATEMENT_NAME
    return cursor


class TestSnapshotReadsOnlyOnceCompleted:
    """A snapshot fetch blocks with no deadline of its own, so it starts only after COMPLETED."""

    def test_waits_for_completed_then_reads_every_row(self, mocker: Any) -> None:
        phases = [Phase.RUNNING, Phase.RUNNING, Phase.COMPLETED]
        connection = connection_reporting(phases)
        cursor = snapshot_cursor(mocker)

        def fetchall() -> list:
            # Only once every status, ending in COMPLETED, has been seen.
            assert connection.get_statement.call_count == len(phases)
            return [(1,), (2,)]

        cursor.fetchall.side_effect = fetchall

        assert read_until_complete(connection, cursor, NEVER, LIMIT_SECS) == [(1,), (2,)]
        cursor.fetchall.assert_called_once()

    def test_still_running_at_the_deadline_is_stopped_and_times_out_without_reading(
        self, mocker: Any
    ) -> None:
        connection = connection_reporting([Phase.RUNNING])
        cursor = snapshot_cursor(mocker)

        with pytest.raises(StatementTimeLimitExceeded):
            read_until_complete(connection, cursor, deadline=0.0, limit_secs=LIMIT_SECS)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)
        cursor.fetchall.assert_not_called()

    @pytest.mark.parametrize("phase", [Phase.STOPPED, Phase.FAILED])
    def test_a_statement_that_ended_otherwise_is_an_error_and_is_not_read(
        self, phase: Phase, mocker: Any
    ) -> None:
        cursor = snapshot_cursor(mocker)

        with pytest.raises(StatementDidNotComplete):
            read_until_complete(connection_reporting([phase]), cursor, NEVER, LIMIT_SECS)

        cursor.fetchall.assert_not_called()

    def test_raises_a_request_timeout(self, completed_connection: MagicMock, mocker: Any) -> None:
        # A snapshot fetch that times out has lost the rows it had already taken, so a retry
        # would judge a partial result.
        cursor = snapshot_cursor(mocker)
        cursor.fetchall.side_effect = RequestTimeoutError("slow page")

        with pytest.raises(RequestTimeoutError):
            read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS)


class TestStopStatementBestEffort:
    def test_asks_for_a_stop_without_waiting(self) -> None:
        cursor = MagicMock()

        stop_statement_best_effort(cursor)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)

    def test_swallows_a_failing_stop(self) -> None:
        cursor = MagicMock()
        cursor.stop_statement.side_effect = InterfaceError("no statement")

        stop_statement_best_effort(cursor)  # does not raise
