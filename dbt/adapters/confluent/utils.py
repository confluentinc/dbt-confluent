import logging
import math
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from typing import NoReturn

import agate
from confluent_sql import Connection, Cursor
from confluent_sql.exceptions import Error as DriverError
from confluent_sql.exceptions import RequestTimeoutError
from confluent_sql.statement import Phase, Statement
from dbt_common.exceptions import CompilationError, DbtDatabaseError, DbtRuntimeError

logger = logging.getLogger(__name__)

_BATCH_SIZE = 1000


_FEATURE_LABELS = {"tableflow": "Tableflow", "lightning_table": "lightning tables"}


def require_positive_feature_config(feature: str, value: object) -> None:
    """Reject a `tableflow` / `lightning_table` config that reads as "off".

    dbt-confluent can currently only turn these features on, never off, so a model's config for
    each is either absent (`None`, which callers skip before getting here) or a positive block.
    `false` is reserved for turning the feature off in a future release, so it is refused now
    rather than accepted as a silent no-op that would change meaning later. `{}` configures
    nothing and is just as misleading.

    Only these two shapes are checked here; whether a remaining value is a *valid* config is
    the feature's own `from_spec`.
    """
    label = _FEATURE_LABELS[feature]
    if value is False:
        raise CompilationError(
            f"'{feature}=false' is not supported yet: dbt-confluent can currently only turn "
            f"{label} on, not off, and `false` is reserved for turning it off in a future "
            f"release. If you don't want {label} on this model, remove `{feature}` from its "
            f"config."
        )
    if isinstance(value, dict) and not value:
        raise CompilationError(
            f"'{feature}' is an empty mapping, which configures nothing and is not a way to "
            f"turn {label} off (dbt-confluent can currently only turn it on). Set its fields, "
            f"or remove `{feature}` from the model's config."
        )


def fetchmany_with_retry(cursor, limit, attempts=4, interval=5):
    """Try to fetch one `limit` rows `attempts` times.

    On a streaming cursor, this will return the first batch of results received,
    even if it's less than `limit`.
    You'll need to call this multiple times if you don't get all the results at once.
    """
    results = []
    if cursor.returns_changelog:
        msg = (
            "Calling fetchmany on a non-append-only stream. "
            "Results comes from a snapshot, and they may be partial. "
            "Let us know if this is causing issues!"
        )
        logger.warning(msg)
        compressor = cursor.changelog_compressor()
        for _ in range(attempts):
            results = compressor.get_current_snapshot(limit)
            if len(results) >= limit or not cursor.may_have_results:
                break
            time.sleep(interval)
    else:
        if cursor.statement.is_bounded:
            results = cursor.fetchmany(limit)
        else:
            for _ in range(attempts):
                results += cursor.fetchmany(limit)
                if len(results) >= limit or not cursor.may_have_results:
                    break
                time.sleep(interval)
    return results


def fetchall_with_retry(cursor, attempts=4, interval=5):
    """Try to fetch all rows `attempts` times.

    On a streaming cursor, fetchall won't work, so we revert to call
    fetchmany with a limit of 1000.
    """
    results = []
    if cursor.returns_changelog:
        compressor = cursor.changelog_compressor()
        for _ in range(attempts):
            # Use a batch_size bigger than the default `1`
            results = compressor.get_current_snapshot(10)
            # Early break if we got results to avoid the sleep
            if results or not cursor.may_have_results:
                break
            time.sleep(interval)
    else:
        if cursor.statement.is_bounded:
            results = cursor.fetchall()
        else:
            # Try to fetch a high number of results.
            # This is not exactly correct, but should cover our use cases
            logger.warning(
                "Trying to call fetchall on an unbounded statement. Using fetchmany(1000) instead."
            )
            results = fetchmany_with_retry(cursor, 1000)
    return results


def fetch_from_cursor(
    cursor: Cursor, limit: int | None = None, attempts=4, interval=5
) -> agate.Table:
    if limit is None:
        return fetchall_with_retry(cursor, attempts, interval)
    else:
        return fetchmany_with_retry(cursor, limit, attempts, interval)


# The profile setting that raises the limit, named in the error so a user knows what to change.
TIME_LIMIT_SETTING = "test_statement_timeout_secs"


def validate_time_limit_secs(value: object) -> float:
    """`value` as a time limit in seconds, or a DbtRuntimeError if it isn't a positive, finite
    number. Shared by the profile setting and a test's own `test_statement_timeout_secs` config."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise DbtRuntimeError(
            f"`{TIME_LIMIT_SETTING}` must be a positive, finite number of seconds, got {value!r}"
        )
    return value


class StatementTimeLimitExceeded(DbtDatabaseError):
    """A test statement didn't complete within its time limit and was stopped. A
    DbtDatabaseError, so dbt reports the test as an error, never as a pass or a failure."""

    def __init__(self, statement_name: str | None, limit_secs: float) -> None:
        super().__init__(
            f"Test statement '{statement_name}' did not complete within the time limit of "
            f"{limit_secs:g} s, so it was stopped. Raise the limit with the "
            f"`{TIME_LIMIT_SETTING}` profile setting, or, for a data test, on the test itself, "
            "if the statement is just slow. Otherwise the likely causes are a large table read "
            "by a data test, a source the end bound doesn't cover (a table whose connector "
            "isn't a Confluent-native one, such as `faker`), a table a unit-tested model names "
            "literally instead of through `ref` or `source`, or a UDF's start-up (about 45 s) "
            "on a slow compute pool."
        )
        self.statement_name = statement_name
        self.limit_secs = limit_secs


def stop_statement_best_effort(cursor: Cursor) -> None:
    """Ask Confluent to stop the cursor's statement, without waiting for it to stop. A failure
    (no statement was submitted, it is gone, the API is down) is logged and swallowed: the
    caller is already raising the time-limit error."""
    try:
        cursor.stop_statement(wait_for_stopped=False)
    except Exception as e:  # noqa: BLE001
        logger.warning("Could not stop the timed-out statement: %s", e)


class StatementDidNotComplete(DbtDatabaseError):
    """A test statement's results ended, but the statement ended in a phase other than
    COMPLETED (stopped or failed), so its results may be partial. A DbtDatabaseError, so dbt
    reports the test as an error, never as a pass or a failure."""

    def __init__(self, statement: Statement) -> None:
        detail = statement.status.get("detail") or "no detail given"
        super().__init__(
            f"Test statement '{statement.name}' ended as {statement.phase.value}, not "
            f"COMPLETED, so its results may be partial: {detail}"
        )
        self.statement_name = statement.name
        self.phase = statement.phase


def _raise_time_limit_exceeded(cursor: Cursor, limit_secs: float) -> NoReturn:
    name = cursor.statement.name if cursor.statement else None
    stop_statement_best_effort(cursor)
    raise StatementTimeLimitExceeded(name, limit_secs)


def wait_until_completed(
    connection: Connection,
    cursor: Cursor,
    deadline: float,
    limit_secs: float,
    poll_interval: float = 1.0,
) -> None:
    """Wait for the cursor's statement to reach a terminal phase, and require it be COMPLETED.

    End of results alone doesn't prove the statement completed: a statement that stopped or
    failed part way also stops paging, and its rows would be judged as if they were all of them.

    Raises StatementDidNotComplete for any other terminal phase, and StatementTimeLimitExceeded
    (stopping the statement) if it is still running at `deadline`, or was STOPPED by then.
    """
    statement = cursor.statement
    while True:
        try:
            statement = connection.get_statement(statement)
        except RequestTimeoutError:
            # One slow status request, not a verdict on the statement: ask again.
            logger.debug("A statement status request timed out; retrying")
        else:
            if statement.phase is Phase.COMPLETED:
                return
            if statement.phase is Phase.STOPPED and time.monotonic() >= deadline:
                # Stopped at its time limit (by stop_at_deadline): a timeout, not a failure.
                _raise_time_limit_exceeded(cursor, limit_secs)
            if statement.phase.is_terminal:
                raise StatementDidNotComplete(statement)
        if time.monotonic() >= deadline:
            _raise_time_limit_exceeded(cursor, limit_secs)
        time.sleep(poll_interval)


@contextmanager
def stop_at_deadline(
    cursor: Cursor, deadline: float, open_connection: Callable[[], Connection]
) -> Iterator[None]:
    """Stop the cursor's statement on the server if it is still being read at `deadline`.

    The driver's snapshot fetch blocks until the results end, and no check between fetches can
    interrupt it. A timer thread stops the statement at the deadline instead, and the blocking
    fetch then ends at once with an error. The stop goes through a connection of its own, opened
    only if the timer fires: the driver's connections can't be shared between threads (DB-API
    threadsafety 1).
    """
    name = cursor.statement.name

    def stop() -> None:
        try:
            other = open_connection()
            try:
                other.stop_statement(name, wait_for_stopped=False)
            finally:
                other.close()
        except Exception as e:  # best effort: the read still ends at the statement's own end
            logger.debug(f"Could not stop statement '{name}' at its time limit: {e}")

    timer = threading.Timer(max(0.0, deadline - time.monotonic()), stop)
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()
        timer.join()


def _read_rows(cursor: Cursor, deadline: float, limit_secs: float, poll_interval: float) -> list:
    """Every result row, read until end of results; a changelog compressed to its final rows."""
    compressor = cursor.changelog_compressor() if cursor.returns_changelog else None
    rows: list = []
    while cursor.may_have_results:
        if time.monotonic() >= deadline:
            _raise_time_limit_exceeded(cursor, limit_secs)
        try:
            if compressor is not None:
                rows = compressor.get_current_snapshot(_BATCH_SIZE)
            else:
                batch = cursor.fetchmany(_BATCH_SIZE)
                rows.extend(batch)
                if batch:
                    continue
        except RequestTimeoutError:
            if not cursor.is_streaming:
                # A snapshot fetch blocks across pages and has already retried timeouts for a
                # while before raising. The rows it took from the reader before the timeout
                # are lost with the exception, so asking again would judge a partial result.
                raise
            # A streaming fetch makes one page request and leaves the cursor untouched when
            # it times out: one slow page, not a verdict on the statement. Ask again.
            logger.debug("A results request timed out; retrying")
        time.sleep(poll_interval)
    if compressor is not None:
        # Results may have arrived between the last snapshot and the end of results.
        rows = compressor.get_current_snapshot(_BATCH_SIZE)
    return rows


def read_until_complete(
    connection: Connection,
    cursor: Cursor,
    deadline: float,
    limit_secs: float,
    open_connection: Callable[[], Connection],
    poll_interval: float = 1.0,
) -> list:
    """Read every result row of a bounded statement, and return them once it has COMPLETED.

    Works whether the driver returned from `execute` before or after the statement completed:
    it reads results as they arrive until end of results, then checks the statement completed
    (see wait_until_completed). A changelog result is returned compressed to its final rows.

    `deadline` is a `time.monotonic()` time; reaching it stops the statement and raises
    StatementTimeLimitExceeded (`limit_secs` is only named in the error). A streaming fetch
    returns at once, so the deadline is checked between fetches. A snapshot fetch blocks until
    the results end, so stop_at_deadline stops the statement under it, through a connection
    from `open_connection`.
    """
    blocking = not cursor.is_streaming
    try:
        with stop_at_deadline(cursor, deadline, open_connection) if blocking else nullcontext():
            rows = _read_rows(cursor, deadline, limit_secs, poll_interval)
    except DriverError:
        if time.monotonic() >= deadline:
            # The fetch ended because the statement was stopped at its time limit.
            _raise_time_limit_exceeded(cursor, limit_secs)
        raise
    wait_until_completed(connection, cursor, deadline, limit_secs, poll_interval)
    return rows
