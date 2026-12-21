import contextvars
import dataclasses
import functools
import logging
import math
import re
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

import confluent_sql
from confluent_sql import DEFAULT_TIMEOUTS, HIDDEN_LABEL, Cursor
from confluent_sql.exceptions import (
    AmbiguousClusterError,
    AmbiguousOrganizationError,
    ClusterMismatchError,
    ComputePoolExhaustedError,
    OperationalError,
    StatementNotFoundError,
)
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.statement import Phase, Schema
from dbt_common.events.contextvars import get_node_info
from dbt_common.events.functions import fire_event
from dbt_common.exceptions import (
    DbtDatabaseError,
    DbtRuntimeError,
)
from dbt_common.utils import cast_to_str

from dbt.adapters.contracts.connection import (
    AdapterResponse,
    Connection,
    ConnectionState,
    Credentials,
)
from dbt.adapters.events.types import (
    AdapterEventDebug,
    AdapterEventWarning,
    ConnectionUsed,
    SQLQuery,
    SQLQueryStatus,
)
from dbt.adapters.exceptions import FailedToConnectError
from dbt.adapters.sql import SQLConnectionManager

from .__version__ import version
from .naming import sanitize_statement_name, validate_name_prefix
from .utils import (
    TIME_LIMIT_SETTING,
    StatementTimeLimitExceeded,
    fetch_from_cursor,
    read_until_complete,
    stop_statement_best_effort,
    validate_time_limit_secs,
)

if TYPE_CHECKING:
    import agate

logger = logging.getLogger(__name__)

_HTTP_REQUEST_TIMEOUT_SECS = 60.0
_TIMEOUTS = dataclasses.replace(
    DEFAULT_TIMEOUTS,
    httpx_request_timeout_secs=_HTTP_REQUEST_TIMEOUT_SECS,
    statement_results_response_wallclock_secs=2 * _HTTP_REQUEST_TIMEOUT_SECS,
)


@dataclass
class ConfluentCredentials(Credentials):
    """
    Defines database specific credentials that get added to
    profiles.yml to connect to new adapter
    """

    # Optional with `auth: oauth`, a Global API key or a Cloud resource management key
    # (`cloud_api_key`), where the driver infers it (and, if it is supplied, verifies the
    # credential can reach that organization). Required with a Flink-region or Tableflow key
    # alone, which can't discover it: see `_validate_inferable`. An empty string (what
    # `dbt init` writes for a blank prompt) means omitted.
    organization_id: str | None = None
    # Authentication mode passed straight through to confluent_sql.connect()'s own `auth`
    # parameter. "api_key" (default) uses the key pairs below; "oauth" opens a browser for
    # interactive Confluent Cloud sign-in instead, and no key pair should be configured.
    auth: Literal["api_key", "oauth"] = "api_key"
    # API credentials: supply either a Global key pair (works against every
    # Confluent Cloud route) or a Flink-region key pair. confluent_sql.connect()
    # validates that at least one complete pair is present, rejects half-supplied
    # pairs, and prefers the Global pair when both are given — so we pass these
    # straight through without re-validating here. Not used when auth="oauth".
    global_api_key: str | None = None
    global_api_secret: str | None = None
    flink_api_key: str | None = None
    flink_api_secret: str | None = None
    # Scoped key pairs for control-plane routes, used by the driver only when no Global pair
    # is set: `cloud_*` (Cloud resource management) for Flink artifacts (`function`), lightning
    # tables, and the organization and Kafka cluster lookups; `tableflow_*` for Tableflow.
    cloud_api_key: str | None = None
    cloud_api_secret: str | None = None
    tableflow_api_key: str | None = None
    tableflow_api_secret: str | None = None
    # `lkc-...` id of the Kafka cluster backing `schema`; skips the driver's lookup, which
    # needs OAuth, a Global key or a `cloud_*` key (#105).
    database_kafka_cluster_id: str | None = None
    # Optional ("poolless"): when omitted, Confluent Cloud Flink runs statements
    # in the environment+region default compute pool (provisioning if necessary).
    compute_pool_id: str | None = None
    # Optional with `auth: oauth`, a Global API key or a `cloud_*` key: the driver infers whichever is omitted
    # from the Kafka cluster named by `dbname` (or `database_kafka_cluster_id`), and checks the
    # one that is supplied against it. Not derivable for private networking: pass `endpoint`.
    cloud_provider: str | None = None
    cloud_region: str | None = None
    endpoint: str | None = None
    execution_mode: ExecutionMode = ExecutionMode.STREAMING_QUERY
    statement_name_prefix: str = "dbt-"
    statement_label: str = "dbt-confluent"
    # Isolates statements and tables in a shared environment.
    name_prefix: str = ""
    # The wall-clock limit, in seconds, on each statement a test runs: a unit test's fixture
    # INSERTs and test query, a data test's query (and failures table). Reaching it stops the
    # statement and errors the test. A data test can override it with its own config.
    test_statement_timeout_secs: int = 600

    _ALIASES = {"environment_id": "database", "dbname": "schema"}

    @property
    def type(self):
        """Return name of adapter."""
        return "confluent"

    @property
    def can_use_artifact_api(self) -> bool:
        """Whether these credentials can call Flink artifact routes."""
        return self.auth == "oauth" or bool(self.global_api_key or self.cloud_api_key)

    @property
    def can_use_tableflow(self) -> bool:
        """Whether these credentials can call Tableflow routes. A Tableflow key can't look up
        the Kafka cluster id itself, so it also needs `database_kafka_cluster_id` or a `cloud_*`
        key, which can (#105)."""
        return self.auth == "oauth" or bool(
            self.global_api_key
            or (self.tableflow_api_key and (self.database_kafka_cluster_id or self.cloud_api_key))
        )

    @property
    def can_use_lightning_table(self) -> bool:
        """Whether these credentials can call the lightning table (RTCE) routes: OAuth, a Global
        key or a `cloud_*` key. The same credential also resolves the Kafka cluster id."""
        return self.auth == "oauth" or bool(self.global_api_key or self.cloud_api_key)

    @property
    def unique_field(self):
        """
        Hashed and included in anonymous telemetry to track adapter adoption.
        Pick a field that can uniquely identify one team/organization building with this adapter
        """
        if self.endpoint:
            return self.endpoint
        # The organization and cloud settings may all be omitted, to be inferred by the driver,
        # which needs the network (or a browser login): no business of a telemetry hash computed
        # before any connection exists. So when the organization is omitted, fall back to the
        # environment id, which is globally unique (`environment_id` is an alias of `database`:
        # see `_ALIASES`), and leave out whatever else is missing.
        account = self.organization_id or self.database
        return "-".join(part for part in (self.cloud_provider, self.cloud_region, account) if part)

    def _connection_keys(self):
        """
        List of keys to display in the `dbt debug` output.

        Whichever of the organization and the cloud settings are omitted (to be inferred) are
        left out, rather than shown as `None`.
        """
        keys = ["database", "schema", "compute_pool_id", "name_prefix", "auth"]
        if self.organization_id:
            keys.insert(0, "organization_id")
        if self.endpoint:
            keys.append("endpoint")
        else:
            keys.extend(k for k in ("cloud_provider", "cloud_region") if getattr(self, k))
        return tuple(keys)

    @property
    def can_infer_from_control_plane(self) -> bool:
        """Whether the driver can look up the organization and cloud settings itself: only
        with `auth: oauth`, a Global API key or a `cloud_*` key, the credentials that reach the
        control plane organization and cluster lookups. (A Flink-region or `tableflow_*` key
        can't.) Either half of a pair counts; the driver rejects a half-supplied pair itself."""
        return self.auth == "oauth" or bool(
            self.global_api_key
            or self.global_api_secret
            or self.cloud_api_key
            or self.cloud_api_secret
        )

    def __post_init__(self):
        """Reject an invalid `name_prefix`, or omissions the driver can't make up for, when the
        profile loads."""
        try:
            validate_name_prefix(self.name_prefix)
        except ValueError as e:
            raise DbtRuntimeError(str(e)) from e
        validate_time_limit_secs(self.test_statement_timeout_secs)
        self._validate_inferable()

    def _validate_inferable(self) -> None:
        """With only a Flink-region or Tableflow key (not `auth: oauth`, a Global API key or a
        Cloud resource management key) nothing can be inferred, so the organization, and the cloud settings or an `endpoint`, must be
        in the profile. The driver would refuse these too, but only at connect time with a
        message that doesn't name profile fields. A profile with no credentials at all is left
        for the driver to reject: that's the real problem to report."""
        any_key = any(
            (
                self.flink_api_key,
                self.flink_api_secret,
                self.cloud_api_key,
                self.cloud_api_secret,
                self.tableflow_api_key,
                self.tableflow_api_secret,
            )
        )
        if self.can_infer_from_control_plane or not any_key:
            return
        if not self.organization_id:
            raise DbtRuntimeError(
                "`organization_id` is required in your profile with a Flink-region API key: "
                "it can only be inferred with `auth: oauth`, a Global API key "
                "(`global_api_key`/`global_api_secret`), or a Cloud resource management key "
                "(`cloud_api_key`/`cloud_api_secret`)."
            )
        if not self.endpoint and not (self.cloud_provider and self.cloud_region):
            raise DbtRuntimeError(
                "Set `cloud_provider` and `cloud_region` (or `endpoint`) in your profile: with a "
                "Flink-region API key they can't be inferred. They can be inferred from the "
                "Kafka cluster named by `dbname` with `auth: oauth`, a Global API key "
                "(`global_api_key`/`global_api_secret`), or a Cloud resource management key "
                "(`cloud_api_key`/`cloud_api_secret`)."
            )


# `ClusterMismatchError` names the driver's parameters; these are the profile fields behind them.
_PROFILE_FIELD_FOR_DRIVER_PARAMETER = {"database": "dbname"}


def _mismatch_remedies(parameters: list[str]) -> str:
    """How to fix a `ClusterMismatchError`, which depends on what mismatched: omitting a cloud
    setting takes the cluster's value, but a `dbname` that doesn't match can only be corrected
    (the cluster was picked by `database_kafka_cluster_id`, so the id or the name is wrong)."""
    remedies = []
    cloud_settings = [p for p in parameters if p in ("cloud_provider", "cloud_region")]
    if cloud_settings:
        omit = " / ".join(f"`{p}`" for p in cloud_settings)
        remedies.append(f"correct or omit {omit} to use the cluster's")
    if "database" in parameters:
        remedies.append(
            "make `dbname` the name of the cluster `database_kafka_cluster_id` selects, "
            "or correct that id"
        )
    return "To fix this: " + "; ".join(remedies) + "."


def _explain_connect_failure(e: Exception) -> FailedToConnectError | None:
    """Re-word the driver's inference failures from `connect()` as guidance naming the profile
    fields to set, or None if `e` isn't one of them. The driver's own messages speak of
    `connect()` arguments, which a dbt user never sees."""
    if isinstance(e, AmbiguousOrganizationError):
        candidates = "\n".join(
            f"  {org_id}" + (f" ({name})" if name else "") for org_id, name in e.organizations
        )
        return FailedToConnectError(
            "Your credentials can reach several Confluent Cloud organizations, so "
            "`organization_id` must be set in your profile to choose one:\n" + candidates
        )
    if isinstance(e, AmbiguousClusterError):
        candidates = "\n".join(
            f"  {cluster_id} ({cloud}, {region})" for cluster_id, cloud, region in e.clusters
        )
        return FailedToConnectError(
            "Several Kafka clusters in your environment are named as your profile's `dbname` "
            "says, so the cloud settings can't be inferred. Set `database_kafka_cluster_id` "
            "in your profile to the cluster you mean:\n" + candidates
        )
    if isinstance(e, ClusterMismatchError):
        details = "\n".join(
            f"  `{_PROFILE_FIELD_FOR_DRIVER_PARAMETER.get(parameter, parameter)}` is "
            f"'{supplied}' in your profile, but the cluster's is '{actual}'"
            for parameter, supplied, actual in e.mismatches
        )
        return FailedToConnectError(
            f"Your profile disagrees with Kafka cluster {e.cluster_id}:\n{details}\n"
            + _mismatch_remedies(e.parameters)
        )
    return None


# A bare `commit` / `begin`, which dbt-core's `run_hooks` emits as SQL text (`commit;`) before the
# hooks configured with `transaction: false`. Flink SQL has neither statement.
_TRANSACTION_CONTROL_SQL = re.compile(r"\s*(?:commit|begin)\s*;?\s*", re.IGNORECASE)


# How long a time-limited statement runs before a warning that it is slow, if its limit is longer.
SLOW_STATEMENT_WARNING_SECS = 300


def _warn_slow_statement(limit_secs: float) -> None:
    node = get_node_info().get("unique_id") or "a test"
    fire_event(
        AdapterEventWarning(
            base_msg=f"A statement of {node} has run for {SLOW_STATEMENT_WARNING_SECS:g} s. It "
            f"will be stopped at the time limit of {limit_secs:g} s (`{TIME_LIMIT_SETTING}`).",
            node_info=get_node_info(),
        )
    )


@contextmanager
def _warn_if_slow(limit_secs: float | None) -> Iterator[None]:
    """Warn once, while the block is still running, when it has run for
    SLOW_STATEMENT_WARNING_SECS; only for a time limit longer than that. The warning names the
    node being run, from dbt's context, which is copied to the timer's thread."""
    if limit_secs is None or limit_secs <= SLOW_STATEMENT_WARNING_SECS:
        yield
        return
    timer = threading.Timer(
        SLOW_STATEMENT_WARNING_SECS,
        contextvars.copy_context().run,
        args=(_warn_slow_statement, limit_secs),
    )
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()


class _NoTimeLeftToRetry(Exception):
    """A retryable failure came too close to the statement's deadline for the retry's backoff,
    so the retry was given up. The failure it gave up on is the `__cause__`."""


def _check_time_left_to_retry(deadline: float | None, backoff: float, error: Exception) -> None:
    """Raise _NoTimeLeftToRetry if sleeping `backoff` seconds would reach `deadline`."""
    if deadline is not None and time.monotonic() + backoff >= deadline:
        raise _NoTimeLeftToRetry() from error


def _ran_out_of_time(cursor: Cursor, deadline: float) -> bool:
    """Whether an `execute` that failed did so by running out of time: `deadline` has passed and
    the statement, as the driver last saw it, was still on its way to being ready.

    The driver's readiness wait ends no earlier than `deadline` (its timeout is rounded up), so
    its timing out always passes the first check. The phase tells a timeout from a statement
    the driver found FAILED or DEGRADED after the deadline, which raises the same type of error.
    No statement means the submission itself failed.
    """
    statement = cursor.statement
    return (
        time.monotonic() >= deadline
        and statement is not None
        and statement.phase in (Phase.PENDING, Phase.RUNNING)
    )


def _execute_query_with_retry(
    cursor: "confluent_sql.Cursor",
    sql: str,
    bindings: Any | None,
    retryable_exceptions: tuple[type[Exception], ...],
    retry_limit: int,
    attempt: int,
    statement_name: str | None = None,
    statement_labels: list[str] | None = None,
    compute_pool_id: str | None = None,
    statement_properties: dict[str, str | int | bool] | None = None,
    deadline: float | None = None,
):
    """Execute the cursor and retry on transient failures.

    A success sees the try exit cleanly and avoid any recursive retries.
    Failure begins a sleep and retry routine.

    Lives at module scope (not as a closure inside add_query) so it can
    be unit-tested in isolation.

    compute_pool_id: if provided, overrides the connection-default compute pool
    for this statement (per-model `compute_pool_id` config). If None, the
    connection's default compute pool is used.

    statement_properties: if provided (per-model `statement_properties` config),
    passed through to the driver as Flink SET-style statement properties.

    deadline: if provided (a `time.monotonic()` time), it bounds every attempt and the backoffs
    between them: each attempt's readiness wait in the driver is capped at the time left,
    rounded up to whole seconds so it never ends before the deadline (the driver's own default
    otherwise). Running out of it raises an OperationalError, which isn't one this retries. A
    retryable failure whose backoff would reach the deadline raises _NoTimeLeftToRetry instead
    of retrying.
    """
    # The driver's own default for the wait, kept when no limit is given.
    timeout_kwargs = (
        {} if deadline is None else {"timeout": max(1, math.ceil(deadline - time.monotonic()))}
    )
    try:
        cursor.execute(
            sql,
            bindings,
            **timeout_kwargs,
            statement_name=statement_name,
            statement_labels=statement_labels,
            compute_pool_id=compute_pool_id,
            properties=statement_properties,
        )
    except retryable_exceptions as e:
        # Cease retries and fail when limit is hit.
        if attempt >= retry_limit:
            raise e

        backoff = min(attempt * 3, 15)
        retries_left = retry_limit - attempt
        _check_time_left_to_retry(deadline, backoff, e)

        if isinstance(e, ComputePoolExhaustedError):
            fire_event(
                AdapterEventWarning(
                    base_msg=f"Compute pool exhausted. {retries_left} retries left. "
                    f"Retrying in {backoff} seconds."
                )
            )
        else:
            fire_event(
                AdapterEventDebug(
                    base_msg=f"Got a retryable error {type(e)}. {retries_left} retries left. "
                    f"Retrying in {backoff} seconds.\nError:\n{e}"
                )
            )
        time.sleep(backoff)

        # Reuse the same statement name on retry. ComputePoolExhaustedError
        # cleans up the failed statement, so the name is available for reuse.
        return _execute_query_with_retry(
            cursor=cursor,
            sql=sql,
            bindings=bindings,
            retryable_exceptions=retryable_exceptions,
            retry_limit=retry_limit,
            attempt=attempt + 1,
            statement_labels=statement_labels,
            statement_name=statement_name,
            compute_pool_id=compute_pool_id,
            statement_properties=statement_properties,
            deadline=deadline,
        )
    except OperationalError as e:
        # Three transient conditions we wait out by retrying:
        #  - "being modified": a materialized table's prior CREATE OR ALTER is
        #    still establishing/evolving; it always settles on its own.
        #  - "kafka topic does not exist": a recreate found the dying catalog
        #    entry of a recently dropped relation; it clears within tens of
        #    seconds.
        #  - 409: a prior statement with the same name is still tearing down
        #    asynchronously after a DELETE.
        # "table already exists" is deliberately NOT retried: it never clears
        # by waiting, and retrying would delay every genuine name conflict by
        # the whole budget.
        # Message matches are checked before the status: Confluent may surface
        # them with a 409 too, and keying off the status would misreport (and
        # mis-budget) them as a name-reuse race.
        msg = str(e).lower()
        if "table already exists" in msg:
            raise
        if "schema registry subject" in msg and (
            "doesn't match" in msg or "does not match" in msg
        ):
            # Not retried: a dropped relation's Schema Registry subjects are
            # not deleted with it, so this never clears by waiting. Typical
            # cause: recreating a dropped relation under the same name with a
            # differently-shaped schema — e.g. replacing a materialized table
            # (keyed schema) with a `table` model's snapshot CTAS (keyless).
            # The raw server message is cryptic, so append recovery guidance.
            raise OperationalError(
                f"{e}\nA Schema Registry subject registered by a previously "
                f"dropped relation with this name still exists and is "
                f"incompatible with the schema this statement would register "
                f"(subjects are not deleted when a relation is dropped). "
                f"Either delete the lingering subject(s) in Schema Registry "
                f"and re-run, or give the model a different relation name "
                f"(e.g. via an alias)."
            ) from e
        is_being_modified = "being modified" in msg
        is_topic_gone = "kafka topic does not exist" in msg
        is_409 = getattr(e, "http_status_code", None) == 409
        if not (is_being_modified or is_topic_gone or is_409):
            raise

        # The message-matched conditions are slow and variable to clear, so
        # they get a generous dedicated budget; the 409 name-reuse race is
        # quick and keeps the smaller default one.
        if is_being_modified:
            limit, backoff = max(retry_limit, 12), 10
            reason = (
                "Materialized table is still being modified by a prior statement "
                "(still establishing/evolving)"
            )
        elif is_topic_gone:
            limit, backoff = max(retry_limit, 12), 10
            reason = (
                "A recently dropped relation with this name has not finished "
                "tearing down (its Kafka topic is already gone)"
            )
        else:
            limit, backoff = retry_limit, min(attempt * 3, 15)
            reason = (
                f"Statement name '{statement_name}' is already in use "
                f"(prior statement may still be tearing down)"
            )
        if attempt >= limit:
            raise
        # Like exhausting the budget, giving up leaves the FAILED statement in place.
        _check_time_left_to_retry(deadline, backoff, e)

        # A rejection that reached the FAILED phase leaves the statement in
        # place, still occupying statement_name — without this delete the
        # retry would bounce off 409 name conflicts instead of seeing the
        # condition clear. Best-effort: after an HTTP-level rejection no
        # statement exists, and on budget exhaustion (raise above) the FAILED
        # statement is left in place for debugging.
        try:
            cursor.delete_statement()
        except Exception as cleanup_error:  # noqa: BLE001
            fire_event(
                AdapterEventDebug(
                    base_msg=f"Could not delete failed statement "
                    f"'{statement_name}' before retrying: {cleanup_error}"
                )
            )

        retries_left = limit - attempt
        fire_event(
            AdapterEventDebug(
                base_msg=f"{reason}. {retries_left} retries left. Retrying in {backoff} seconds."
            )
        )
        time.sleep(backoff)

        return _execute_query_with_retry(
            cursor=cursor,
            sql=sql,
            bindings=bindings,
            retryable_exceptions=retryable_exceptions,
            retry_limit=retry_limit,
            attempt=attempt + 1,
            statement_labels=statement_labels,
            statement_name=statement_name,
            compute_pool_id=compute_pool_id,
            statement_properties=statement_properties,
            deadline=deadline,
        )


class ConfluentConnectionManager(SQLConnectionManager):
    TYPE = "confluent"

    def get_thread_handle(self) -> confluent_sql.Connection:
        """Typed accessor for the current thread's live `confluent_sql.Connection`.

        `Connection.handle` (dbt-adapters) is untyped (`Any`), since it's generic across
        every adapter's own driver -- this is the one place that gets narrowed to
        `confluent_sql`'s actual `Connection`, so callers elsewhere don't each need their
        own annotation on the same untyped attribute access.
        """
        return self.get_thread_connection().handle

    @classmethod
    def get_result_from_cursor(
        cls,
        cursor: Cursor,
        limit: int | None,
        deadline: float | None = None,
        limit_secs: float | None = None,
        connection: confluent_sql.Connection | None = None,
        open_connection: Callable[[], confluent_sql.Connection] | None = None,
    ) -> "agate.Table":
        """The cursor's results as an agate table.

        With a `deadline` (a `time.monotonic()` time) the statement is bounded, and every result
        row is read until it completes, raising StatementTimeLimitExceeded at the deadline
        (`limit_secs` is the limit, for the error). `connection` is then required, to check the
        statement's final phase, and so is `open_connection`, to stop it at the deadline during a
        blocking snapshot fetch (see read_until_complete). Otherwise today's polling fetch is used.
        """
        from dbt_common.clients.agate_helper import table_from_data_flat

        data: Iterable[Any] = []
        column_names: list[str] = []

        if cursor.description is not None:
            column_names = [col[0] for col in cursor.description]
            if deadline is None:
                rows = fetch_from_cursor(cursor, limit)
            else:
                if connection is None or open_connection is None:
                    raise DbtRuntimeError(
                        "Reading a statement to completion needs its connection, and a way to "
                        "open another."
                    )
                rows = read_until_complete(
                    connection, cursor, deadline, limit_secs or 0, open_connection
                )
            data = cls.process_results(column_names, rows)

        return table_from_data_flat(data, column_names)

    def execute(
        self,
        sql: str,
        auto_begin: bool = False,
        fetch: bool = False,
        limit: int | None = None,
        execution_mode: str | None = None,
        hidden: bool = False,
        statement_name: str | None = None,
        compute_pool_id: str | None = None,
        statement_properties: dict[str, str | int | bool] | None = None,
        read_to_completion: bool = False,
        time_limited: bool = False,
        time_limit_secs: float | None = None,
    ) -> tuple[AdapterResponse, "agate.Table"]:
        """This is customized so we can pass execution_mode, hidden, statement_name,
        compute_pool_id and statement_properties down the chain.

        time_limited: the statement gets the profile's `test_statement_timeout_secs`, from now
        until it has completed (and, with `fetch`, been read): exceeding it stops the statement
        and raises StatementTimeLimitExceeded. A statement still running after
        SLOW_STATEMENT_WARNING_SECS, of a longer limit, gets a warning.

        read_to_completion: with `fetch`, reads every row of a bounded statement until the
        driver reports end of results, instead of polling for a fixed time. Implies
        `time_limited`, and can't be combined with `limit`.

        time_limit_secs: a limit to use instead of the profile's, for this statement. It must be
        a positive number, and needs `time_limited` or `read_to_completion`, or it would be
        silently dropped.

        A bare `commit` / `begin` is not submitted: Flink has no transactions, so, like the no-op
        `begin()` / `commit()`, they do nothing. That makes the `commit;` dbt-core's `run_hooks`
        emits before `transaction: false` hooks harmless. It is checked before the query comment
        is added, which would otherwise hide it."""
        from dbt_common.clients.agate_helper import empty_table

        if _TRANSACTION_CONTROL_SQL.fullmatch(sql):
            return AdapterResponse(_message="NOOP"), empty_table()

        if read_to_completion and limit is not None:
            raise DbtRuntimeError("A statement read to completion can't also have a `limit`.")
        if time_limit_secs is not None:
            if not (read_to_completion or time_limited):
                raise DbtRuntimeError(
                    f"`{TIME_LIMIT_SETTING}` was given for a statement that isn't time limited."
                )
            validate_time_limit_secs(time_limit_secs)
        sql = self._add_query_comment(sql)
        limit_secs: float | None = None
        deadline: float | None = None
        if read_to_completion or time_limited:
            limit_secs = (
                time_limit_secs
                if time_limit_secs is not None
                else self.get_thread_connection().credentials.test_statement_timeout_secs
            )
            deadline = time.monotonic() + limit_secs
        with _warn_if_slow(limit_secs):
            _, cursor = self.add_query(
                sql,
                auto_begin,
                execution_mode=execution_mode,
                statement_name=statement_name,
                hidden=hidden,
                compute_pool_id=compute_pool_id,
                statement_properties=statement_properties,
                deadline=deadline,
                limit_secs=limit_secs,
            )
            response = self.get_response(cursor)
            if fetch:
                table = self.get_result_from_cursor(
                    cursor,
                    limit,
                    deadline if read_to_completion else None,
                    limit_secs,
                    connection=self.get_thread_handle(),
                    # Bound here: dbt's connection is per thread, and the deadline's stop runs on
                    # a thread of its own.
                    open_connection=functools.partial(
                        self.connect, self.get_thread_connection().credentials
                    ),
                )
            else:
                cursor.close()
                table = empty_table()
        return response, table

    def dry_run_schema(
        self,
        sql: str,
        execution_mode: str | None = None,
        compute_pool_id: str | None = None,
    ) -> Schema | None:
        """Submit `sql` as a Flink `sql.dry-run` and return the result schema it reports.

        Flink validates and plans a dry-run, then answers in the submission response without
        storing the statement, so nothing runs and nothing needs deleting. Like `execute`, this
        applies dbt's query comment, so the submitted SQL names the model, as the temp-table CTAS
        it replaces did, and it fires the same query events as `add_query`.

        execution_mode defaults to the profile's, as in `add_query`. compute_pool_id defaults to
        the connection's.

        Returns None when the dry-run reports no result schema (DDL statements).

        The dry-run is submitted once, with no retries: none of add_query's retries apply, and
        the driver retries nothing.

        Raises:
            DbtDatabaseError: for any confluent-sql error: Flink rejects the statement ("Dry-run
                failed: <detail>", e.g. invalid SQL), the request fails ("error sending request
                '<status>' - <detail>", e.g. a 429 or 5xx), or the response isn't final
                ("non-terminal phase PENDING", e.g. an exhausted compute pool).
            DbtRuntimeError: for anything else the driver lets escape, such as a response
                body that isn't JSON.
        """
        sql = self._add_query_comment(sql)
        connection = self.get_thread_connection()
        fire_event(
            ConnectionUsed(
                conn_type=self.TYPE,
                conn_name=cast_to_str(connection.name),
                node_info=get_node_info(),
            )
        )
        with self.exception_handler(sql):
            fire_event(
                SQLQuery(
                    conn_name=cast_to_str(connection.name),
                    sql=sql,
                    node_info=get_node_info(),
                )
            )
            pre = time.perf_counter()
            mode = ExecutionMode(execution_mode or connection.credentials.execution_mode)
            statement = self.get_thread_handle().dry_run_statement(
                sql, mode=mode, compute_pool_id=compute_pool_id
            )
            result = AdapterResponse(f"{statement.phase}")
            fire_event(
                SQLQueryStatus(
                    status=str(result),
                    elapsed=time.perf_counter() - pre,
                    node_info=get_node_info(),
                    query_id=result.query_id,
                )
            )
            return statement.schema

    def add_query(
        self,
        sql: str,
        auto_begin: bool = True,
        bindings: Any | None = None,
        abridge_sql_log: bool = False,
        retryable_exceptions: tuple[type[Exception], ...] = (ComputePoolExhaustedError,),
        retry_limit: int = 5,
        execution_mode: str | None = None,
        hidden: bool = False,
        statement_name: str | None = None,
        compute_pool_id: str | None = None,
        statement_properties: dict[str, str | int | bool] | None = None,
        deadline: float | None = None,
        limit_secs: float | None = None,
    ) -> tuple[Connection, Any]:
        """
        Copied from upstream (in SqlConnectionManager) with handling of cursor's
        execution_mode, hidden label and statement_name. ExecutionMode can be specified at
        the project level in credentials, or as a node info in config blocks.

        statement_name: if provided, used as the Flink statement name (deterministic).
        If None, a UUID-based name is generated (for metadata/schema queries).

        compute_pool_id: if provided (per-model `compute_pool_id` config), overrides the
        connection-default compute pool for this statement. If None, the connection's
        default compute pool (from credentials) is used.

        statement_properties: if provided (per-model `statement_properties` config),
        passed through to the driver as Flink SET-style statement properties.

        deadline: if provided (a `time.monotonic()` time, with `limit_secs` the limit it came
        from), the statement must be ready by then, retries and their backoffs included. If it
        isn't, the statement is stopped and StatementTimeLimitExceeded is raised, without a
        retry; so it is if a retry's backoff would reach the deadline.
        """
        connection = self.get_thread_connection()
        if auto_begin and connection.transaction_open is False:
            self.begin()
        fire_event(
            ConnectionUsed(
                conn_type=self.TYPE,
                conn_name=cast_to_str(connection.name),
                node_info=get_node_info(),
            )
        )

        with self.exception_handler(sql):
            if abridge_sql_log:
                log_sql = f"{sql[:512]}..."
            else:
                log_sql = sql

            fire_event(
                SQLQuery(
                    conn_name=cast_to_str(connection.name),
                    sql=log_sql,
                    node_info=get_node_info(),
                )
            )

            pre = time.perf_counter()

            if execution_mode:
                resolved_mode = ExecutionMode(execution_mode)
            else:
                resolved_mode = ExecutionMode(connection.credentials.execution_mode)

            labels = [connection.credentials.statement_label]
            if hidden:
                labels.append(HIDDEN_LABEL)

            # Use deterministic name if provided, otherwise fall back to UUID.
            # statement_name_prefix is not validated on its own, only the whole built
            # name can be checked, so the fallback is sanitized here, as in
            # get_statement_name().
            if statement_name is None:
                creds = connection.credentials
                prefix = f"{creds.name_prefix}{creds.statement_name_prefix}"
                statement_name = sanitize_statement_name(f"{prefix}{uuid.uuid4()}")

            cursor = connection.handle.cursor(mode=resolved_mode)
            try:
                _execute_query_with_retry(
                    cursor=cursor,
                    sql=sql,
                    bindings=bindings,
                    retryable_exceptions=retryable_exceptions,
                    retry_limit=retry_limit,
                    attempt=1,
                    statement_name=statement_name,
                    statement_labels=labels,
                    compute_pool_id=compute_pool_id,
                    statement_properties=statement_properties,
                    deadline=deadline,
                )
            except _NoTimeLeftToRetry as e:
                # The attempt that failed left nothing running to stop.
                raise StatementTimeLimitExceeded(statement_name, limit_secs or 0) from e.__cause__
            except OperationalError as e:
                if deadline is None or not _ran_out_of_time(cursor, deadline):
                    raise
                stop_statement_best_effort(cursor)
                raise StatementTimeLimitExceeded(statement_name, limit_secs or 0) from e

            result = self.get_response(cursor)

            fire_event(
                SQLQueryStatus(
                    status=str(result),
                    elapsed=time.perf_counter() - pre,
                    node_info=get_node_info(),
                    query_id=result.query_id,
                )
            )

            return connection, cursor

    @contextmanager
    def exception_handler(self, sql: str):
        """
        Returns a context manager, that will handle exceptions raised
        from queries, catch, log, and raise dbt exceptions it knows how to handle.
        """
        try:
            yield
        except StatementTimeLimitExceeded:
            # Already the error to report: don't wrap it in a DbtRuntimeError.
            raise
        except StatementNotFoundError as e:
            msg = f"Statement '{e.statement_name}' not found for '{sql}': {e}"
            logger.debug(msg)
            raise DbtDatabaseError(msg) from e
        except confluent_sql.Error as e:
            # TODO: Use logger, or fire a dbt event? Or both?
            msg = f"confluent_sql error for '{sql}': {e}"
            logger.debug(msg)
            raise DbtDatabaseError(msg) from e
        except Exception as e:
            msg = f"Error running SQL '{sql}': {e}"
            logger.debug(msg)
            raise DbtRuntimeError(msg) from e

    @classmethod
    def connect(cls, credentials: ConfluentCredentials) -> confluent_sql.Connection:
        """A new driver connection for `credentials`."""
        # This is hardcoded here as we don't want this to be customizable
        user_agent = f"Confluent-dbt/v{version}"

        return confluent_sql.connect(
            auth=credentials.auth,
            global_api_key=credentials.global_api_key,
            global_api_secret=credentials.global_api_secret,
            flink_api_key=credentials.flink_api_key,
            flink_api_secret=credentials.flink_api_secret,
            cloud_api_key=credentials.cloud_api_key,
            cloud_api_secret=credentials.cloud_api_secret,
            tableflow_api_key=credentials.tableflow_api_key,
            tableflow_api_secret=credentials.tableflow_api_secret,
            database_kafka_cluster_id=credentials.database_kafka_cluster_id,
            environment_id=credentials.database,
            compute_pool_id=credentials.compute_pool_id,
            # "" = omitted: the driver infers it (oauth / Global / cloud key), or rejects it. A supplied
            # value makes the driver verify the credential can reach that organization.
            organization_id=credentials.organization_id or "",
            cloud_provider=credentials.cloud_provider,
            cloud_region=credentials.cloud_region,
            endpoint=credentials.endpoint,
            database=credentials.schema,
            http_user_agent=user_agent,
            # INFORMATION_SCHEMA queries (especially the drift check's UNION ALL
            # queries) routinely take longer than the default 5s timeout on cold
            # metadata lookups, surfacing as a "read operation timed out". The results
            # wallclock window must exceed the per-request timeout, or the driver warns
            # that it leaves no room to retry a timed-out results fetch.
            timeouts=_TIMEOUTS,
        )

    @classmethod
    def open(cls, connection):
        """
        Receives a connection object and a Credentials object
        and moves it to the "open" state.
        """
        if connection.state is ConnectionState.OPEN:
            # TODO: Use logger, or fire a dbt event? Or both?
            logger.debug("Connection is already open, skipping open.")
            return connection

        credentials = connection.credentials

        try:
            handle = cls.connect(credentials)
            connection.state = "open"
            connection.handle = handle
            return connection
        except Exception as e:
            connection.state = "fail"
            connection.handle = None
            explained = _explain_connect_failure(e)
            if explained is not None:
                raise explained from e
            raise

    @classmethod
    def get_response(cls, cursor):
        """
        Gets a cursor object and returns adapter-specific information
        about the last executed command generally a AdapterResponse object
        that has items such as code, rows_affected,etc. can also just be a string ex. "OK"
        if your cursor does not offer rich metadata.
        """
        assert cursor.statement is not None, "Cursor has no active statement"
        return AdapterResponse(f"{cursor._statement.phase}")

    def cancel(self, connection):
        """
        Gets a connection object and attempts to cancel any ongoing queries.
        """
        connection.handle.close()

    def commit(self):
        # Confluent cloud SQL does not support transactions, so commit is a noop here.
        # TODO: Should we raise an exception if a non supported feature is used instead?
        pass

    def begin(self):
        # Confluent cloud SQL does not support transactions, so begin is a noop here.
        # TODO: Should we raise an exception if a non supported feature is used instead?
        pass

    @classmethod
    def data_type_code_to_name(cls, type_code: int | str) -> str:
        """
        Get the string representation of the data type from the type code.

        Flink SQL returns type names like:
        - ARRAY<STRING> → ARRAY
        - MAP<INT, STRING> → MAP
        - DECIMAL(10, 2) → DECIMAL
        - ROW<field1 INT, field2 STRING> → ROW

        This method extracts the base type name by removing type parameters.
        """
        if isinstance(type_code, int):
            # Confluent SQL library returns string type names, not numeric codes
            # If we somehow get a numeric code, convert it to string
            type_code = str(type_code)

        # Remove generic type parameters (e.g., ARRAY<STRING> → ARRAY)
        # and precision/scale parameters (e.g., DECIMAL(10,2) → DECIMAL)
        base_type = type_code.split("(")[0].split("<")[0].strip().upper()

        return base_type
