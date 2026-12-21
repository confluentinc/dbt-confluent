"""Unit tests for the warning about a time-limited statement still running after
SLOW_STATEMENT_WARNING_SECS. The threshold is shrunk so the real timer fires in milliseconds."""

import threading
from typing import Any
from unittest.mock import MagicMock

import pytest
from dbt_common.events.contextvars import log_contextvars

from dbt.adapters.confluent import connections
from dbt.adapters.confluent.connections import ConfluentConnectionManager, _warn_if_slow
from dbt.adapters.events.types import AdapterEventWarning
from tests.unit._helpers import make_credentials

WARN_AFTER_SECS = 0.05
# Long enough for a timer due after WARN_AFTER_SECS to have fired.
SETTLE_SECS = 1.0
LIMIT_SECS = 600
TESTED_NODE_ID = "unit_test.my_project.my_model.my_test"


class Warnings:
    """The adapter warnings fired, with an event set at the first."""

    def __init__(self) -> None:
        self.fired: list[AdapterEventWarning] = []
        self.first = threading.Event()

    def __call__(self, event: Any) -> None:
        if isinstance(event, AdapterEventWarning):
            self.fired.append(event)
            self.first.set()


@pytest.fixture
def warnings(mocker: Any) -> Warnings:
    mocker.patch.object(connections, "SLOW_STATEMENT_WARNING_SECS", WARN_AFTER_SECS)
    recorder = Warnings()
    mocker.patch.object(connections, "fire_event", side_effect=recorder)
    return recorder


def test_a_statement_still_running_is_warned_about_naming_the_node(warnings: Warnings) -> None:
    with log_contextvars(node_info={"unique_id": TESTED_NODE_ID}):
        with _warn_if_slow(LIMIT_SECS):
            assert warnings.first.wait(SETTLE_SECS)

    [warning] = warnings.fired
    assert TESTED_NODE_ID in warning.base_msg
    assert f"{LIMIT_SECS} s" in warning.base_msg
    assert "test_statement_timeout_secs" in warning.base_msg
    assert warning.node_info.unique_id == TESTED_NODE_ID


def test_a_statement_that_finishes_first_is_not_warned_about(warnings: Warnings) -> None:
    with _warn_if_slow(LIMIT_SECS):
        pass

    assert not warnings.first.wait(SETTLE_SECS)


@pytest.mark.parametrize("limit_secs", [None, WARN_AFTER_SECS], ids=["no-limit", "short-limit"])
def test_no_warning_without_a_limit_longer_than_the_threshold(
    warnings: Warnings, limit_secs: float | None
) -> None:
    release = threading.Event()
    with _warn_if_slow(limit_secs):
        release.wait(SETTLE_SECS)

    assert warnings.fired == []


def test_execute_warns_while_a_time_limited_statement_runs(warnings: Warnings) -> None:
    manager = ConfluentConnectionManager.__new__(ConfluentConnectionManager)
    connection = MagicMock()
    connection.credentials = make_credentials(test_statement_timeout_secs=LIMIT_SECS)
    manager.get_thread_connection = MagicMock(return_value=connection)  # type: ignore[method-assign]
    manager._add_query_comment = lambda sql: sql  # type: ignore[method-assign]
    manager.get_response = MagicMock()  # type: ignore[method-assign]
    # The statement runs until the warning has been seen.
    manager.add_query = MagicMock(  # type: ignore[method-assign]
        side_effect=lambda *_, **__: (warnings.first.wait(SETTLE_SECS), MagicMock())
    )

    manager.execute("SELECT 1", time_limited=True)

    assert len(warnings.fired) == 1


def test_a_warning_without_a_node_says_a_test_not_a_unit_test(warnings: Warnings) -> None:
    with _warn_if_slow(LIMIT_SECS):
        assert warnings.first.wait(SETTLE_SECS)

    assert warnings.fired[0].base_msg.startswith("A statement of a test ")
