"""Unit tests for utils.read_until_complete and the time-limit error, with fake cursors."""

import threading
import time
from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.exceptions import InterfaceError, OperationalError, RequestTimeoutError
from confluent_sql.statement import Phase
from dbt_common.exceptions import DbtDatabaseError

from dbt.adapters.confluent.utils import (
    TIME_LIMIT_SETTING,
    StatementDidNotComplete,
    StatementTimeLimitExceeded,
    read_until_complete,
    stop_at_deadline,
    stop_statement_best_effort,
    wait_until_completed,
)

# Far enough off never to be reached in a test, but finite: a timer can't wait forever.
NEVER = time.monotonic() + 3600
LIMIT_SECS = 30
STATEMENT_NAME = "dbt-unit-1"


@pytest.fixture
def unused_opener() -> Iterator[MagicMock]:
    """An opener for stop_at_deadline's own connection that must never be called. Checked here,
    after the read has ended and its timer is joined: an exception raised in the timer thread is
    swallowed, so an opener that raised would never fail the test."""
    opener = MagicMock()
    yield opener
    opener.assert_not_called()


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
        self,
        completed_connection: MagicMock,
        mocker: Any,
        no_sleep: MagicMock,
        unused_opener: MagicMock,
    ) -> None:
        cursor = append_only_cursor([[(1,)], [], [(2,), (3,)]], mocker)

        assert read_until_complete(
            completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener
        ) == [
            (1,),
            (2,),
            (3,),
        ]
        # Slept only while a poll came back empty.
        assert no_sleep.call_count == 1

    def test_returns_nothing_at_an_immediate_end_of_results(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = append_only_cursor([], mocker)

        assert (
            read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener)
            == []
        )
        cursor.fetchmany.assert_not_called()

    def test_retries_a_request_timeout_in_streaming(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = append_only_cursor([RequestTimeoutError("slow page"), [(1,)]], mocker)
        cursor.is_streaming = True

        assert read_until_complete(
            completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener
        ) == [(1,)]

    def test_raises_a_request_timeout_in_snapshot(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        # A snapshot fetch that times out has lost the rows it had already taken, so a retry
        # would judge a partial result.
        cursor = append_only_cursor([RequestTimeoutError("slow page"), [(1,)]], mocker)
        cursor.is_streaming = False

        with pytest.raises(RequestTimeoutError):
            read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener)

    def test_changelog_result_is_the_final_snapshot(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = True
        compressor = cursor.changelog_compressor.return_value
        compressor.get_current_snapshot.side_effect = [[("a", 1)], [("a", 2)], [("a", 2)]]
        flags = iter([True, True, False])
        type(cursor).may_have_results = property(lambda self: next(flags))

        assert read_until_complete(
            completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener
        ) == [("a", 2)]
        cursor.fetchmany.assert_not_called()

    def test_changelog_rows_that_arrive_with_the_end_of_results_are_kept(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = True
        cursor.changelog_compressor.return_value.get_current_snapshot.return_value = [("a", 1)]
        type(cursor).may_have_results = property(lambda self: False)

        assert read_until_complete(
            completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener
        ) == [("a", 1)]

    def test_the_deadline_stops_the_statement_and_raises_the_time_limit_error(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = mocker.MagicMock()
        cursor.returns_changelog = False
        cursor.statement.name = "dbt-unit-1"
        type(cursor).may_have_results = property(lambda self: True)

        with pytest.raises(StatementTimeLimitExceeded) as excinfo:
            read_until_complete(
                completed_connection,
                cursor,
                deadline=0.0,
                limit_secs=LIMIT_SECS,
                open_connection=unused_opener,
            )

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

    def test_waits_for_a_running_statement_to_complete(
        self, mocker: Any, unused_opener: MagicMock
    ) -> None:
        connection = connection_reporting([Phase.RUNNING, Phase.COMPLETED])
        cursor = append_only_cursor([[(1,)]], mocker)

        assert read_until_complete(connection, cursor, NEVER, LIMIT_SECS, unused_opener) == [(1,)]
        assert connection.get_statement.call_count == 2

    @pytest.mark.parametrize("phase", [Phase.STOPPED, Phase.FAILED])
    def test_a_statement_that_ended_otherwise_is_an_error_not_a_verdict(
        self, phase: Phase, mocker: Any, unused_opener: MagicMock
    ) -> None:
        detail = "Statement was stopped by the system"
        connection = connection_reporting([phase], detail=detail)
        cursor = append_only_cursor([[(1,)]], mocker)

        with pytest.raises(StatementDidNotComplete) as excinfo:
            read_until_complete(connection, cursor, NEVER, LIMIT_SECS, unused_opener)

        message = str(excinfo.value)
        assert STATEMENT_NAME in message
        assert phase.value in message
        assert detail in message

    def test_retries_a_status_request_timeout(self, mocker: Any, unused_opener: MagicMock) -> None:
        connection = connection_reporting([RequestTimeoutError("slow status"), Phase.COMPLETED])
        cursor = append_only_cursor([[(1,)]], mocker)

        assert read_until_complete(connection, cursor, NEVER, LIMIT_SECS, unused_opener) == [(1,)]

    def test_a_statement_still_running_at_the_deadline_is_stopped_and_times_out(
        self, mocker: Any, unused_opener: MagicMock
    ) -> None:
        connection = connection_reporting([Phase.RUNNING])
        cursor = append_only_cursor([], mocker)

        with pytest.raises(StatementTimeLimitExceeded):
            read_until_complete(
                connection,
                cursor,
                deadline=0.0,
                limit_secs=LIMIT_SECS,
                open_connection=unused_opener,
            )

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)

    def test_the_error_is_a_database_error_so_dbt_reports_an_error_not_a_failure(self) -> None:
        assert issubclass(StatementDidNotComplete, DbtDatabaseError)


# Long enough for a test that is working to never wait it out.
WAIT_SECS = 5


def snapshot_cursor(mocker: Any) -> MagicMock:
    cursor = mocker.MagicMock()
    cursor.is_streaming = False
    cursor.returns_changelog = False
    cursor.statement.name = STATEMENT_NAME
    return cursor


def other_connection(stopped: threading.Event) -> MagicMock:
    """The connection stop_at_deadline opens, which sets `stopped` once it has stopped."""
    other = MagicMock()
    other.stop_statement.side_effect = lambda *args, **kwargs: stopped.set()
    return other


class TestStopAtDeadline:
    def test_stops_the_statement_through_a_new_connection_at_the_deadline(
        self, mocker: Any
    ) -> None:
        stopped = threading.Event()
        other = other_connection(stopped)

        with stop_at_deadline(snapshot_cursor(mocker), time.monotonic(), lambda: other):
            assert stopped.wait(WAIT_SECS)

        other.stop_statement.assert_called_once_with(STATEMENT_NAME, wait_for_stopped=False)
        other.close.assert_called_once()

    def test_opens_no_connection_if_the_block_ends_before_the_deadline(
        self, mocker: Any, unused_opener: MagicMock
    ) -> None:
        with stop_at_deadline(snapshot_cursor(mocker), NEVER, unused_opener):
            pass

        unused_opener.assert_not_called()

    def test_a_failing_stop_is_swallowed(self, mocker: Any) -> None:
        tried = threading.Event()

        def failing_open() -> Any:
            tried.set()
            raise OperationalError("no connection")

        with stop_at_deadline(snapshot_cursor(mocker), time.monotonic(), failing_open):
            assert tried.wait(WAIT_SECS)


class TestSnapshotReadStopsAtTheDeadline:
    """A snapshot fetch blocks until the results end, so the deadline stops the statement under
    it; the stopped fetch then ends with an error (probe P15: a 409, results not ready)."""

    def test_a_blocking_fetch_stopped_at_the_deadline_is_a_time_limit_error(
        self, completed_connection: MagicMock, mocker: Any
    ) -> None:
        stopped = threading.Event()
        cursor = snapshot_cursor(mocker)
        type(cursor).may_have_results = property(lambda self: True)

        def fetchmany(size: int) -> list:
            # Blocks, as the driver's does, until the statement is stopped.
            assert stopped.wait(WAIT_SECS)
            raise OperationalError("Results for Statement not ready")

        cursor.fetchmany.side_effect = fetchmany
        other = other_connection(stopped)

        with pytest.raises(StatementTimeLimitExceeded):
            read_until_complete(
                completed_connection, cursor, time.monotonic() + 0.05, LIMIT_SECS, lambda: other
            )

        other.stop_statement.assert_called_once_with(STATEMENT_NAME, wait_for_stopped=False)

    def test_reads_rows_as_they_arrive_and_opens_no_connection_within_the_limit(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = append_only_cursor([[(1,)]], mocker)
        cursor.is_streaming = False

        assert read_until_complete(
            completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener
        ) == [(1,)]
        unused_opener.assert_not_called()

    def test_a_driver_error_before_the_deadline_is_raised_as_it_is(
        self, completed_connection: MagicMock, mocker: Any, unused_opener: MagicMock
    ) -> None:
        cursor = append_only_cursor([OperationalError("broken"), [(1,)]], mocker)
        cursor.is_streaming = False

        with pytest.raises(OperationalError, match="broken"):
            read_until_complete(completed_connection, cursor, NEVER, LIMIT_SECS, unused_opener)

    def test_a_statement_found_stopped_after_the_deadline_is_a_time_limit_error(
        self, mocker: Any
    ) -> None:
        # The fetch can also end normally once the statement is stopped: its phase then says so.
        cursor = snapshot_cursor(mocker)

        with pytest.raises(StatementTimeLimitExceeded):
            wait_until_completed(connection_reporting([Phase.STOPPED]), cursor, 0.0, LIMIT_SECS)


class TestStopStatementBestEffort:
    def test_asks_for_a_stop_without_waiting(self) -> None:
        cursor = MagicMock()

        stop_statement_best_effort(cursor)

        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)

    def test_swallows_a_failing_stop(self) -> None:
        cursor = MagicMock()
        cursor.stop_statement.side_effect = InterfaceError("no statement")

        stop_statement_best_effort(cursor)  # does not raise
