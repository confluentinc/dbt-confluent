"""Unit tests for the per-statement time limit: how it reaches the driver, what a timed-out
`execute` becomes, and how `ConfluentConnectionManager.execute` applies it."""

import time
from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.exceptions import ComputePoolExhaustedError, OperationalError
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.confluent.connections import (
    ConfluentConnectionManager,
    _execute_query_with_retry,
    _NoTimeLeftToRetry,
)
from dbt.adapters.confluent.utils import StatementTimeLimitExceeded
from dbt.adapters.contracts.connection import AdapterResponse
from tests.unit._helpers import make_credentials

TIMED_OUT = OperationalError("Statement submission timed out after 30 seconds")
LIMIT_SECS = 42
# The backoff before the first retry of a compute-pool exhaustion or a 409.
FIRST_BACKOFF_SECS = 3


class FakeClock:
    """`time.monotonic` and `time.sleep` for the code under test: sleeping advances the clock
    instead of waiting."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.now += secs


@pytest.fixture(autouse=True)
def clock(mocker: Any) -> FakeClock:
    fake = FakeClock()
    mocker.patch("dbt.adapters.confluent.connections.time.monotonic", side_effect=fake.monotonic)
    mocker.patch("dbt.adapters.confluent.connections.time.sleep", side_effect=fake.sleep)
    return fake


def pool_exhausted() -> ComputePoolExhaustedError:
    return ComputePoolExhaustedError("full", "dbt-test-stmt", True)


def run(cursor: MagicMock, **overrides: Any) -> Any:
    kwargs: dict[str, Any] = {
        "cursor": cursor,
        "sql": "SELECT 1",
        "bindings": None,
        "retryable_exceptions": (ComputePoolExhaustedError,),
        "retry_limit": 5,
        "attempt": 1,
        "statement_name": "dbt-test-stmt",
        "statement_labels": ["dbt-confluent"],
    }
    kwargs.update(overrides)
    return _execute_query_with_retry(**kwargs)


class TestExecuteTimeout:
    def test_without_a_timeout_the_drivers_default_is_kept(self) -> None:
        cursor = MagicMock()

        run(cursor)

        assert "timeout" not in cursor.execute.call_args.kwargs

    def test_the_time_left_reaches_the_driver_in_whole_seconds(self, clock: FakeClock) -> None:
        cursor = MagicMock()

        run(cursor, deadline=clock.now + 29.6)

        assert cursor.execute.call_args.kwargs["timeout"] == 29

    def test_a_submission_timeout_is_not_retried(self, clock: FakeClock) -> None:
        cursor = MagicMock()
        cursor.execute.side_effect = TIMED_OUT

        with pytest.raises(OperationalError, match="timed out"):
            run(cursor, deadline=clock.now + 30)

        assert cursor.execute.call_count == 1
        cursor.delete_statement.assert_not_called()

    def test_a_retry_gets_only_the_time_the_failed_attempt_and_backoff_left(
        self, clock: FakeClock
    ) -> None:
        limit_secs, attempt_secs = 30, 10

        def first_attempt_slowly_finds_the_pool_exhausted(*_: Any, **__: Any) -> None:
            if cursor.execute.call_count == 1:
                clock.now += attempt_secs
                raise pool_exhausted()

        cursor = MagicMock()
        cursor.execute.side_effect = first_attempt_slowly_finds_the_pool_exhausted

        run(cursor, deadline=clock.now + limit_secs)

        assert [c.kwargs["timeout"] for c in cursor.execute.call_args_list] == [
            limit_secs,
            limit_secs - attempt_secs - FIRST_BACKOFF_SECS,
        ]

    @pytest.mark.parametrize(
        "retryable",
        [pool_exhausted(), OperationalError("name in use", http_status_code=409)],
        ids=["compute-pool-exhausted", "409"],
    )
    def test_a_retry_whose_backoff_would_reach_the_deadline_is_given_up(
        self, clock: FakeClock, retryable: Exception
    ) -> None:
        cursor = MagicMock()
        cursor.execute.side_effect = retryable

        with pytest.raises(_NoTimeLeftToRetry) as excinfo:
            run(cursor, deadline=clock.now + FIRST_BACKOFF_SECS)

        assert cursor.execute.call_count == 1
        assert excinfo.value.__cause__ is retryable
        # As on exhausting the retry budget, a FAILED statement is left in place.
        cursor.delete_statement.assert_not_called()


def manager_with_cursor(cursor: MagicMock) -> ConfluentConnectionManager:
    """A manager whose thread connection hands out `cursor`, with real credentials."""
    manager = ConfluentConnectionManager.__new__(ConfluentConnectionManager)
    connection = MagicMock()
    connection.name = "test-connection"
    connection.transaction_open = True
    connection.credentials = make_credentials(test_statement_timeout_secs=LIMIT_SECS)
    connection.handle.cursor.return_value = cursor
    manager.get_thread_connection = MagicMock(return_value=connection)  # type: ignore[method-assign]
    manager._add_query_comment = lambda sql: sql  # type: ignore[method-assign]
    manager.get_response = MagicMock(  # type: ignore[method-assign]
        return_value=AdapterResponse(_message="OK", query_id="dbt-stmt")
    )
    return manager


class TestAddQueryDeadline:
    def test_a_timed_out_statement_is_stopped_and_raises_the_time_limit_error(self) -> None:
        cursor = MagicMock()
        cursor.execute.side_effect = TIMED_OUT
        manager = manager_with_cursor(cursor)

        with pytest.raises(StatementTimeLimitExceeded, match="dbt-stmt") as excinfo:
            manager.add_query(
                "SELECT 1",
                statement_name="dbt-stmt",
                deadline=time.monotonic() + LIMIT_SECS,
                limit_secs=LIMIT_SECS,
            )

        assert cursor.execute.call_count == 1  # never retried
        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)
        assert f"{LIMIT_SECS} s" in str(excinfo.value)

    def test_a_failing_stop_is_swallowed(self) -> None:
        cursor = MagicMock()
        cursor.execute.side_effect = TIMED_OUT
        cursor.stop_statement.side_effect = RuntimeError("gone")
        manager = manager_with_cursor(cursor)

        with pytest.raises(StatementTimeLimitExceeded):
            manager.add_query(
                "SELECT 1", statement_name="s", deadline=time.monotonic() + 1, limit_secs=1
            )

    def test_running_out_of_time_to_retry_raises_the_time_limit_error(
        self, clock: FakeClock
    ) -> None:
        cursor = MagicMock()
        exhausted = pool_exhausted()
        cursor.execute.side_effect = exhausted
        manager = manager_with_cursor(cursor)

        with pytest.raises(StatementTimeLimitExceeded, match="dbt-stmt") as excinfo:
            manager.add_query(
                "SELECT 1",
                statement_name="dbt-stmt",
                deadline=clock.now + FIRST_BACKOFF_SECS,
                limit_secs=LIMIT_SECS,
            )

        assert excinfo.value.__cause__ is exhausted
        # The failed attempt left nothing running.
        cursor.stop_statement.assert_not_called()

    def test_the_remaining_time_is_the_drivers_timeout(self) -> None:
        cursor = MagicMock()
        manager = manager_with_cursor(cursor)

        manager.add_query("SELECT 1", deadline=time.monotonic() + 100, limit_secs=100)

        assert cursor.execute.call_args.kwargs["timeout"] == 100

    def test_an_unrelated_operational_error_is_not_a_time_limit_error(self) -> None:
        cursor = MagicMock()
        cursor.execute.side_effect = OperationalError("table already exists")
        manager = manager_with_cursor(cursor)

        with pytest.raises(DbtRuntimeError) as excinfo:
            manager.add_query("SELECT 1", deadline=time.monotonic() + 100, limit_secs=100)

        assert not isinstance(excinfo.value, StatementTimeLimitExceeded)


class TestExecuteTimeLimit:
    def execute(self, **kwargs: Any) -> MagicMock:
        """Run `execute` on a manager whose add_query is mocked; return that mock."""
        manager = manager_with_cursor(MagicMock())
        manager.add_query = MagicMock(return_value=(MagicMock(), MagicMock()))  # type: ignore[method-assign]
        manager.get_result_from_cursor = MagicMock()  # type: ignore[method-assign]
        manager.execute("SELECT 1", **kwargs)
        self.manager = manager
        return manager.add_query

    def test_has_no_limit_by_default(self) -> None:
        add_query = self.execute()

        assert add_query.call_args.kwargs["deadline"] is None
        assert add_query.call_args.kwargs["limit_secs"] is None

    @pytest.mark.parametrize("flag", ["time_limited", "read_to_completion"])
    def test_the_profiles_limit_applies_when_asked(self, flag: str) -> None:
        add_query = self.execute(**{flag: True})

        assert add_query.call_args.kwargs["limit_secs"] == LIMIT_SECS
        assert add_query.call_args.kwargs["deadline"] > time.monotonic()

    def test_reading_to_completion_reads_against_the_same_deadline(self) -> None:
        add_query = self.execute(fetch=True, read_to_completion=True)

        deadline = add_query.call_args.kwargs["deadline"]
        self.manager.get_result_from_cursor.assert_called_once()
        assert self.manager.get_result_from_cursor.call_args.args[2:] == (deadline, LIMIT_SECS)

    def test_a_time_limited_fetch_without_read_to_completion_uses_the_polling_fetch(self) -> None:
        self.execute(fetch=True, time_limited=True)

        assert self.manager.get_result_from_cursor.call_args.args[2] is None

    def test_read_to_completion_cant_have_a_limit(self) -> None:
        with pytest.raises(DbtRuntimeError, match="limit"):
            self.execute(fetch=True, read_to_completion=True, limit=5)


def test_the_limit_setting_defaults_to_600_seconds_and_must_be_positive() -> None:
    assert make_credentials().test_statement_timeout_secs == 600
    with pytest.raises(DbtRuntimeError, match="test_statement_timeout_secs"):
        make_credentials(test_statement_timeout_secs=0)
