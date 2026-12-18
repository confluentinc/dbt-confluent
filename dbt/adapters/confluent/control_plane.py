"""Helpers shared by the control-plane features that enable something on a Kafka topic
(Tableflow, lightning tables), whose create calls answer "already exists" the same way."""

import time
from collections.abc import Callable
from typing import TypeVar

from confluent_sql.exceptions import OperationalError
from confluent_sql.polling import sleep_with_backoff

from dbt.adapters.base import BaseRelation
from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("Confluent")

T = TypeVar("T")

# How long `retry_enable_while_exists` keeps retrying a create that the server rejects as
# "already exists". Every create follows a check (or a confirmed removal) that the feature is
# absent, so that rejection means a stale record is still being torn down server-side (its removal
# can lag the 404 the driver's `disable` waits for) or something else is changing this topic.
CREATE_ALREADY_EXISTS_TIMEOUT_SECS = 300


def retry_enable_while_exists(
    enable: Callable[[], T],
    already_exists: type[OperationalError],
    describe_current: Callable[[], str],
    label: str,
    relation: BaseRelation,
) -> T:
    """Call `enable`, retrying for up to `CREATE_ALREADY_EXISTS_TIMEOUT_SECS` while the server
    answers with `already_exists`; raises that error if it never clears.

    Safe to retry: that answer means nothing was created. Deliberately not treated as success:
    the record may be a stale one still being deleted, or a concurrent enable with a different
    config.

    `describe_current` returns a short diagnostic of what the server says exists, logged so a
    stale record can be told apart from a live one. It must not raise: a failing diagnostic GET
    must never mask the conflict being handled. `label` ("Tableflow", "Lightning table") only
    words the log line.
    """

    started_at = time.monotonic()

    def log_conflict(attempt: int, error: OperationalError) -> None:
        logger.info(
            f"{label} create for {relation} hit 'already exists' (attempt {attempt}, "
            f"{time.monotonic() - started_at:.1f}s in): {error}. "
            f"Current state: {describe_current()}. "
            f"Retrying for up to {CREATE_ALREADY_EXISTS_TIMEOUT_SECS}s; if this dbt build "
            f"times out, retry it later."
        )

    attempt = 1
    try:
        return enable()
    except already_exists as e:
        last_error = e
    log_conflict(attempt, last_error)
    for _ in sleep_with_backoff(CREATE_ALREADY_EXISTS_TIMEOUT_SECS, started_at=started_at):
        attempt += 1
        try:
            return enable()
        except already_exists as e:
            last_error = e
            log_conflict(attempt, e)
    raise last_error
