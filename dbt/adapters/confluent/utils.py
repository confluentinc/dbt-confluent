import logging
import time

import agate
from confluent_sql import Cursor
from confluent_sql.exceptions import RequestTimeoutError
from dbt_common.exceptions import DbtDatabaseError

logger = logging.getLogger(__name__)

_BATCH_SIZE = 1000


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


class StatementTimeLimitExceeded(DbtDatabaseError):
    """A test statement didn't complete within the profile's time limit and was stopped. A
    DbtDatabaseError, so dbt reports the test as an error, never as a pass or a failure."""

    def __init__(self, statement_name: str | None, limit_secs: float) -> None:
        super().__init__(
            f"Test statement '{statement_name}' did not complete within the time limit of "
            f"{limit_secs:g} s, so it was stopped. Raise the limit with the "
            f"`{TIME_LIMIT_SETTING}` profile setting if the statement is just slow. Otherwise "
            "the likely causes are a source the end bound doesn't cover (a table whose "
            "connector isn't a Confluent-native one, such as `faker`), a table the model names "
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


def read_until_complete(
    cursor: Cursor, deadline: float, limit_secs: float, poll_interval: float = 1.0
) -> list:
    """Read every result row of a bounded statement: until the driver reports end of results.

    Works whether the driver returned from `execute` before or after the statement completed:
    it polls until `may_have_results` turns False, which is only at end of results. A changelog
    result is returned compressed to its final rows.

    `deadline` is a `time.monotonic()` time; reaching it stops the statement and raises
    StatementTimeLimitExceeded (`limit_secs` is only named in the error).
    """
    compressor = cursor.changelog_compressor() if cursor.returns_changelog else None
    rows: list = []
    while cursor.may_have_results:
        if time.monotonic() >= deadline:
            name = cursor.statement.name if cursor.statement else None
            stop_statement_best_effort(cursor)
            raise StatementTimeLimitExceeded(name, limit_secs)
        try:
            if compressor is not None:
                rows = compressor.get_current_snapshot(_BATCH_SIZE)
            else:
                batch = cursor.fetchmany(_BATCH_SIZE)
                rows.extend(batch)
                if batch:
                    continue
        except RequestTimeoutError:
            # One slow page, not a verdict on the statement: ask again.
            logger.debug("A results request timed out; retrying")
        time.sleep(poll_interval)
    if compressor is not None:
        # Results may have arrived between the last snapshot and the end of results.
        rows = compressor.get_current_snapshot(_BATCH_SIZE)
    return rows
