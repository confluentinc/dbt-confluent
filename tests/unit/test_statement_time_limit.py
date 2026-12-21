"""Unit tests for the per-statement time limit: how it reaches the driver, what a timed-out
`execute` becomes, and how `ConfluentConnectionManager.execute` applies it."""

import time
from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.exceptions import ComputePoolExhaustedError, OperationalError
from confluent_sql.statement import Phase
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.confluent.connections import (
    ConfluentConnectionManager,
    _execute_query_with_retry,
    _NoTimeLeftToRetry,
)
from dbt.adapters.confluent.utils import StatementTimeLimitExceeded
from dbt.adapters.contracts.connection import AdapterResponse
from tests.unit._helpers import make_credentials

LIMIT_SECS = 42
# The backoff before the first retry of a compute-pool exhaustion or a 409.
FIRST_BACKOFF_SECS = 3
# A statement's own limit, in place of the profile's.
OVERRIDE_SECS = 7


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

    @pytest.mark.parametrize(("time_left", "timeout"), [(29.6, 30), (29.0, 29)])
    def test_the_time_left_reaches_the_driver_rounded_up_so_it_never_stops_early(
        self, clock: FakeClock, time_left: float, timeout: int
    ) -> None:
        cursor = MagicMock()

        run(cursor, deadline=clock.now + time_left)

        assert cursor.execute.call_args.kwargs["timeout"] == timeout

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


# Deliberately not the driver's timeout message: telling a timeout apart mustn't depend on it.
EXECUTE_ERROR = "the readiness wait ended"


def cursor_failing_at(clock: FakeClock, when: float, phase: Phase | None) -> MagicMock:
    """A cursor whose `execute` raises an OperationalError at time `when`, the driver having last
    seen the statement in `phase` (None: the submission failed, so there is no statement)."""
    cursor = MagicMock()
    cursor.statement = None if phase is None else MagicMock(phase=phase)

    def fail(*_: Any, **__: Any) -> None:
        clock.now = when
        raise OperationalError(EXECUTE_ERROR)

    cursor.execute.side_effect = fail
    return cursor


class TestAddQueryDeadline:
    @pytest.mark.parametrize("phase", [Phase.PENDING, Phase.RUNNING])
    def test_a_statement_not_ready_by_the_deadline_is_stopped_and_raises_the_time_limit_error(
        self, clock: FakeClock, phase: Phase
    ) -> None:
        deadline = clock.now + LIMIT_SECS
        cursor = cursor_failing_at(clock, deadline, phase)
        manager = manager_with_cursor(cursor)

        with pytest.raises(StatementTimeLimitExceeded, match="dbt-stmt") as excinfo:
            manager.add_query(
                "SELECT 1", statement_name="dbt-stmt", deadline=deadline, limit_secs=LIMIT_SECS
            )

        assert cursor.execute.call_count == 1  # never retried
        cursor.stop_statement.assert_called_once_with(wait_for_stopped=False)
        assert f"{LIMIT_SECS} s" in str(excinfo.value)

    @pytest.mark.parametrize("phase", [Phase.FAILED, Phase.DEGRADED])
    def test_a_statement_found_broken_after_the_deadline_is_not_a_time_limit_error(
        self, clock: FakeClock, phase: Phase
    ) -> None:
        deadline = clock.now + LIMIT_SECS
        cursor = cursor_failing_at(clock, deadline + 0.5, phase)
        manager = manager_with_cursor(cursor)

        with pytest.raises(DbtRuntimeError) as excinfo:
            manager.add_query("SELECT 1", deadline=deadline, limit_secs=LIMIT_SECS)

        assert not isinstance(excinfo.value, StatementTimeLimitExceeded)
        assert EXECUTE_ERROR in str(excinfo.value)
        cursor.stop_statement.assert_not_called()

    def test_an_error_before_the_deadline_is_not_a_time_limit_error(
        self, clock: FakeClock
    ) -> None:
        deadline = clock.now + LIMIT_SECS
        cursor = cursor_failing_at(clock, deadline - 1, Phase.PENDING)
        manager = manager_with_cursor(cursor)

        with pytest.raises(DbtRuntimeError) as excinfo:
            manager.add_query("SELECT 1", deadline=deadline, limit_secs=LIMIT_SECS)

        assert not isinstance(excinfo.value, StatementTimeLimitExceeded)
        assert EXECUTE_ERROR in str(excinfo.value)

    def test_a_submission_that_failed_at_the_deadline_is_not_a_time_limit_error(
        self, clock: FakeClock
    ) -> None:
        deadline = clock.now + LIMIT_SECS
        cursor = cursor_failing_at(clock, deadline, phase=None)
        manager = manager_with_cursor(cursor)

        with pytest.raises(DbtRuntimeError) as excinfo:
            manager.add_query("SELECT 1", deadline=deadline, limit_secs=LIMIT_SECS)

        assert not isinstance(excinfo.value, StatementTimeLimitExceeded)
        assert EXECUTE_ERROR in str(excinfo.value)

    def test_a_failing_stop_is_swallowed(self, clock: FakeClock) -> None:
        deadline = clock.now + 1
        cursor = cursor_failing_at(clock, deadline, Phase.PENDING)
        cursor.stop_statement.side_effect = RuntimeError("gone")
        manager = manager_with_cursor(cursor)

        with pytest.raises(StatementTimeLimitExceeded):
            manager.add_query("SELECT 1", statement_name="s", deadline=deadline, limit_secs=1)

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

    def test_the_remaining_time_is_the_drivers_timeout(self, clock: FakeClock) -> None:
        cursor = MagicMock()
        manager = manager_with_cursor(cursor)

        manager.add_query("SELECT 1", deadline=clock.now + 100, limit_secs=100)

        assert cursor.execute.call_args.kwargs["timeout"] == 100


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

    def test_the_read_can_open_another_connection_from_this_threads_credentials(
        self, mocker: Any
    ) -> None:
        # The deadline's stop runs on a thread of its own, where dbt's per-thread connection
        # isn't there, so the credentials are bound before the read starts.
        self.execute(fetch=True, read_to_completion=True)
        connect = mocker.patch("dbt.adapters.confluent.connections.confluent_sql.connect")

        opened = self.manager.get_result_from_cursor.call_args.kwargs["open_connection"]()

        assert opened is connect.return_value
        credentials = self.manager.get_thread_connection().credentials
        assert connect.call_args.kwargs["environment_id"] == credentials.database
        assert connect.call_args.kwargs["compute_pool_id"] == credentials.compute_pool_id

    def test_a_time_limited_fetch_without_read_to_completion_uses_the_polling_fetch(self) -> None:
        self.execute(fetch=True, time_limited=True)

        assert self.manager.get_result_from_cursor.call_args.args[2] is None

    @pytest.mark.parametrize("flag", ["time_limited", "read_to_completion"])
    def test_a_statements_own_limit_replaces_the_profiles(self, flag: str) -> None:
        add_query = self.execute(time_limit_secs=OVERRIDE_SECS, **{flag: True})

        assert add_query.call_args.kwargs["limit_secs"] == OVERRIDE_SECS
        deadline = add_query.call_args.kwargs["deadline"]
        assert time.monotonic() < deadline <= time.monotonic() + OVERRIDE_SECS

    def test_the_own_limit_is_the_one_read_against(self) -> None:
        self.execute(fetch=True, read_to_completion=True, time_limit_secs=OVERRIDE_SECS)

        assert self.manager.get_result_from_cursor.call_args.args[3] == OVERRIDE_SECS

    @pytest.mark.parametrize("bad", [0, -5, "ten", True, float("nan"), float("inf")])
    def test_an_invalid_own_limit_raises_before_any_statement_runs(self, bad: Any) -> None:
        manager = manager_with_cursor(MagicMock())
        manager.add_query = MagicMock()  # type: ignore[method-assign]

        with pytest.raises(DbtRuntimeError, match="test_statement_timeout_secs"):
            manager.execute("SELECT 1", time_limited=True, time_limit_secs=bad)

        manager.add_query.assert_not_called()

    def test_an_own_limit_without_a_time_limited_statement_raises(self) -> None:
        with pytest.raises(DbtRuntimeError, match="isn't time limited"):
            self.execute(time_limit_secs=OVERRIDE_SECS)

    def test_read_to_completion_cant_have_a_limit(self) -> None:
        with pytest.raises(DbtRuntimeError, match="limit"):
            self.execute(fetch=True, read_to_completion=True, limit=5)


def test_the_limit_setting_defaults_to_600_seconds_and_must_be_positive() -> None:
    assert make_credentials().test_statement_timeout_secs == 600
    with pytest.raises(DbtRuntimeError, match="test_statement_timeout_secs"):
        make_credentials(test_statement_timeout_secs=0)


def test_the_time_limit_error_names_both_places_to_raise_the_limit() -> None:
    message = str(StatementTimeLimitExceeded("stmt", LIMIT_SECS))

    assert "`test_statement_timeout_secs` profile setting" in message
    assert "data test" in message
