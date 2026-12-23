import re
import sys
import textwrap
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal, NamedTuple, TypeVar, cast

import agate
from confluent_sql import ArtifactNotFoundError, Connection
from confluent_sql.exceptions import (
    OperationalError,
    StatementNotFoundError,
)
from confluent_sql.types import ColumnTypeDefinition
from dbt_common.contracts.constraints import ConstraintType, ModelLevelConstraint
from dbt_common.events.contextvars import get_node_info
from dbt_common.exceptions import CompilationError, DbtDatabaseError, DbtRuntimeError
from dbt_common.ui import warning_tag

from dbt.adapters.base import BaseRelation, available
from dbt.adapters.base.impl import InformationSchema, _parse_callback_empty_table
from dbt.adapters.capability import Capability, CapabilityDict, CapabilitySupport, Support
from dbt.adapters.confluent import ConfluentColumn, ConfluentConnectionManager
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.relation import Policy, RelationConfig
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.sql import SQLAdapter

from . import function_artifacts, functions, lightning_table, tableflow
from .catalog import query_catalog_rows
from .column_types import castable_type, reject_supplied_constructed_columns
from .cte import ParsedUnitTestCtes, parse_unit_test_ctes
from .dry_run_types import FIXED_LENGTH_FITS, MAX_LENGTH, display_type, fitted_type
from .execution_mode import (
    data_test_execution_mode,
    query_execution_mode,
    select_query_execution_mode,
)
from .function_artifacts_repo import FunctionArtifactsRepo
from .naming import sanitize_statement_name
from .option_values import option_values_match
from .statement_sql import same_sql
from .utils import (
    fetch_from_cursor,
    require_positive_feature_config,
    validate_time_limit_secs,
)

logger = AdapterLogger("Confluent")

# The value type of the two column maps _check_column_drift compares.
_T = TypeVar("_T")

# Every dbt-confluent-specific config key, keyed by which materializations
# consume it. This is a closed set we own completely -- validate_materialization_config
# only ever inspects keys listed here, so a user's own custom config (read by
# their own hooks/macros) is never touched or second-guessed, no matter which
# materialization or key name they pick. Keep in sync with what each
# materialization's Jinja actually reads (grep `config.get` under
# macros/materializations/models/).
_UNIVERSAL_CONFIG_KEYS = frozenset(
    {"statement_name", "compute_pool_id", "ignore_unsupported_config"}
)

# Config keys that only make sense for a materialization backed by a real
# Kafka topic -- a live topic to distribute across partitions, or to enable
# Tableflow or a lightning table on. Every materialization except `view` owns
# one, and every one of them supports all of these keys identically -- there
# is no case where one applies but not another.
_KAFKA_BACKED_CONFIG_KEYS = frozenset({"distributed_by", "tableflow", "lightning_table"})

MATERIALIZATION_CONFIG_KEYS: dict[str, frozenset[str]] = {
    "table": _UNIVERSAL_CONFIG_KEYS | _KAFKA_BACKED_CONFIG_KEYS | {"on_schema_drift"},
    "view": _UNIVERSAL_CONFIG_KEYS,
    # A function is pure metadata (like a view) with no Kafka topic or long-running statement.
    "function": _UNIVERSAL_CONFIG_KEYS
    | {
        "language",
        "artifact_id",
        "artifact_path",
        "path",
        "connections",
    },
    "streaming_source": _UNIVERSAL_CONFIG_KEYS
    | _KAFKA_BACKED_CONFIG_KEYS
    | {"connector", "with", "on_schema_drift"},
    "streaming_table": _UNIVERSAL_CONFIG_KEYS
    | _KAFKA_BACKED_CONFIG_KEYS
    | {"with", "on_schema_drift", "statement_properties"},
    "materialized_table": _UNIVERSAL_CONFIG_KEYS
    | _KAFKA_BACKED_CONFIG_KEYS
    | {"with", "start_mode", "statement_properties"},
}

_ALL_CONFIG_KEYS: frozenset[str] = frozenset().union(*MATERIALIZATION_CONFIG_KEYS.values())

# start_mode keyword → argument arity. Confluent documents eight forms: four
# bare keywords, plus *_TIMESTAMP with a required argument and *_NOW with an
# optional one (FROM_NOW doubles as bare "now" and parameterized "now minus
# interval").
_START_MODE_ARITY = {
    "FROM_BEGINNING": "none",
    "RESUME_OR_FROM_BEGINNING": "none",
    "FROM_NOW": "optional",
    "RESUME_OR_FROM_NOW": "optional",
    "FROM_TIMESTAMP": "required",
    "RESUME_OR_FROM_TIMESTAMP": "required",
}

_START_MODE_FORMS = (
    "FROM_BEGINNING, FROM_NOW, FROM_NOW(INTERVAL '<n>' <unit>), "
    "FROM_TIMESTAMP('<timestamp>'), RESUME_OR_FROM_BEGINNING, RESUME_OR_FROM_NOW, "
    "RESUME_OR_FROM_NOW(INTERVAL '<n>' <unit>), RESUME_OR_FROM_TIMESTAMP('<timestamp>')"
)

# A start_mode string: a keyword, optionally followed by a parenthesized
# argument. The argument is checked lexically, not structurally: any mix of
# well-formed single-quoted SQL literals (quotes escaped by doubling) and bare
# word/space characters, so an interval literal like INTERVAL '7' DAY passes
# through while a stray quote, paren, or operator — anything that could
# terminate the rendered DDL early — fails the match. The server is the
# authority on the argument's structure (see render_start_mode).
_START_MODE_RE = re.compile(
    r"\s*(?P<kw>[A-Za-z_]+)\s*"
    r"(?:\((?P<arg>(?:'(?:[^']|'')*'|[\w \t])*)\)\s*)?"
)


@dataclass(frozen=True, eq=False, repr=False)
class ConfluentRelation(BaseRelation):
    quote_character: str = "`"
    include_policy: Policy = field(
        default_factory=lambda: Policy(database=True, schema=True, identifier=True)
    )
    # Flink doesn't require subquery aliases. With the default (True), `--empty` renders
    # `(select ... limit 0) _dbt_limit_subq_<t>` right after the user's own alias on a ref
    # (`{{ ref('x') }} alpha`), which is invalid SQL (#282).
    require_alias: bool = False

    def quoted(self, identifier):
        # Flink SQL does not support backticks in identifiers, so raise an error instead
        # of trying to escape the identifier.
        if self.quote_character in identifier:
            # TODO: Is this the right error?
            raise CompilationError(
                f"Quote character '{self.quote_character}' can't be used in identifiers!",
                get_node_info(),
            )
        return f"{self.quote_character}{identifier}{self.quote_character}"

    def make_confluent_fqn(self):
        return ".".join([f"`{p}`" for p in [self.database, self.schema, self.identifier] if p])


class _CleanupRegistry(threading.local):
    """Thread-local registry of temp relations to drop in post_model_hook.

    Subclassing threading.local runs __init__ once per thread, so every worker
    thread dbt spins up starts with its own empty list. A bare threading.local()
    with `.relations` assigned on the main thread (where the adapter is
    constructed) would be invisible to dbt's worker threads, which is where the
    model hooks actually run.
    """

    def __init__(self) -> None:
        self.relations: list = []


class DryRunColumns(NamedTuple):
    """The column types `get_columns_from_dry_run` resolves, keyed by name in query order."""

    existing: dict[str, ColumnTypeDefinition]  # from a dry-run of SELECT * FROM the table
    expected: dict[str, ColumnTypeDefinition]  # from a dry-run of the model's SELECT


class StatementInspection(NamedTuple):
    """What `inspect_statement` reads from one `get_statement` call."""

    needs_restart: bool  # missing (404, or 403 under pool-scoped roles) or in a terminal phase
    sql: str | None  # the SQL Confluent stores for the statement; None when there's none to read


class DriftMetadata(NamedTuple):
    """The existing relation's metadata, from `_get_drift_metadata`'s result."""

    found: bool  # INFORMATION_SCHEMA.TABLES has a row for it
    is_materialized: bool  # IS_MATERIALIZED='YES': a Flink materialized table
    options: dict[str, str]  # {option_key: option_value}, from TABLE_OPTIONS
    distribution: dict | None  # {buckets, columns}, or None when IS_DISTRIBUTED isn't 'YES'


class ConfluentAdapter(SQLAdapter):
    """
    Controls actual implementation of adapter, and ability to override certain methods.
    """

    ConnectionManager: type[ConfluentConnectionManager] = ConfluentConnectionManager
    connections: ConfluentConnectionManager
    Relation: type[ConfluentRelation] = ConfluentRelation
    Column: type[ConfluentColumn] = ConfluentColumn

    _capabilities = CapabilityDict(
        {Capability.SchemaMetadataByRelations: CapabilitySupport(support=Support.Full)}
    )
    # Scoped catalog queries are chunked, so there's no relation count at which the unscoped
    # whole-environment catalog (which times out) is the better choice.
    MAX_SCHEMA_METADATA_RELATIONS = sys.maxsize

    def __init__(self, config, mp_context) -> None:
        super().__init__(config, mp_context)
        # Deferred-cleanup registry, consumed by post_model_hook. Thread-local
        # because dbt runs each node — and both its model hooks — on its own
        # worker thread; _CleanupRegistry.__init__ gives each of those threads
        # its own empty list on first access.
        self._deferred_cleanups = _CleanupRegistry()
        # Unlike the registry above, shared by every thread on purpose: it is how threads
        # building functions from one package hash, list and upload it once between them.
        self._artifacts_repo = FunctionArtifactsRepo()

    @available
    def require_artifact_credentials(self) -> None:
        """Raise before any artifact API call if the profile can't make one."""
        if not self.config.credentials.can_use_artifact_api:
            raise CompilationError(
                "The `function` materialization needs credentials that can use the artifact "
                "API. Set `auth: oauth`, or add `global_api_key`/`global_api_secret` or "
                "`cloud_api_key`/`cloud_api_secret` to your profile -- see "
                "README.md#fine-grained-credentials."
            )

    @available
    def require_tableflow_credentials(self) -> None:
        """Raise before any Tableflow call if the profile can't make one."""
        if not self.config.credentials.can_use_tableflow:
            raise CompilationError(
                "`tableflow` needs credentials that can use the Tableflow API. Set "
                "`auth: oauth`, or add `global_api_key`/`global_api_secret`, or add "
                "`tableflow_api_key`/`tableflow_api_secret` together with either "
                "`database_kafka_cluster_id` (the `lkc-...` id of the `schema` cluster) or "
                "`cloud_api_key`/`cloud_api_secret` (so the cluster id can be looked up) to "
                "your profile -- see README.md#fine-grained-credentials."
            )

    @available
    def require_lightning_table_credentials(self) -> None:
        """Raise before any lightning table call if the profile can't make one."""
        if not self.config.credentials.can_use_lightning_table:
            raise CompilationError(
                "`lightning_table` needs credentials that can use the lightning table API. Set "
                "`auth: oauth`, or add `global_api_key`/`global_api_secret` or "
                "`cloud_api_key`/`cloud_api_secret` to your profile -- see "
                "README.md#fine-grained-credentials."
            )

    @available
    def require_profile_relation(self, feature: str, database: str, schema: str) -> None:
        """Raise before any `feature` (`tableflow` / `lightning_table`) call if the model isn't
        in the profile's `database` (environment) and `schema` (Kafka cluster).

        The driver aims every such call at the connection's environment and the Kafka cluster
        behind the profile's `schema`, so a model with a `+database` or `+schema` override would
        enable, update or disable the feature on another environment's or cluster's topic.
        """
        credentials = self.config.credentials
        mismatches = [
            f"{field} is '{actual}', not the profile's `{field}` ('{expected}')"
            for field, actual, expected in (
                ("database", database, credentials.database),
                ("schema", schema, credentials.schema),
            )
            if actual != expected
        ]
        if mismatches:
            raise CompilationError(
                f"`{feature}` is only supported on models in the profile's `database` and "
                f"`schema`, but this model's {' and its '.join(mismatches)}. {feature} calls "
                f"always target the environment and Kafka cluster the profile names -- see "
                f"README.md#fine-grained-credentials."
            )

    @available
    def require_positive_feature_config(self, feature: str, value: object) -> None:
        """Jinja-facing `utils.require_positive_feature_config`: called first, before any
        credential check or DDL, for a `tableflow` / `lightning_table` that is set. dbt can only
        turn these on, so `false` (reserved for turning them off later) and `{}` are errors."""
        require_positive_feature_config(feature, value)

    @available
    def materialization_consumes(self, materialization: str, key: str) -> bool:
        """Whether `materialization` consumes the dbt-confluent config `key`.

        Gates the feature checks in `validate_materialization_config()` (Jinja), so a key a model
        opted out with `ignore_unsupported_config` (belonging to the user's own macros) is never
        validated as ours. A materialization dbt-confluent doesn't define is assumed to consume
        it: `validate_materialization_config` doesn't police those either.
        """
        allowed = MATERIALIZATION_CONFIG_KEYS.get(materialization)
        return allowed is None or key in allowed

    @classmethod
    def quote(cls, identifier: str) -> str:
        """
        Quotes identifiers (table names, column names, schemas) with backticks.
        """
        return f"`{identifier}`"

    def check_schema_exists(self, database, schema) -> bool:
        schemas = self.list_schemas(self.quote(database))
        # Remove duplicates here since we can't use a DISTINCT on INFORMATION_SCHEMA
        return schema in schemas

    def create_schema(self, relation: BaseRelation) -> None:
        """
        Check if schema exists; if it does, do nothing (schemas are managed externally).
        If it doesn't exist, raise an error requiring pre-creation.
        """
        relation = relation.without_identifier()

        # Check if schema already exists
        if self.check_schema_exists(relation.database, relation.schema):
            # Schema exists, no need to create - this is expected
            return

        # Schema doesn't exist - raise error
        raise DbtDatabaseError(
            f"Schema '{relation.schema}' does not exist in Confluent Cloud. "
            f"Schemas (Kafka clusters) must be created in Confluent Cloud before use. "
            f"This adapter does not support schema creation."
        )

    def drop_schema(self, relation: BaseRelation) -> None:
        """
        Schemas cannot be dropped via dbt - they must be managed in Confluent Cloud.
        """
        raise DbtDatabaseError(
            f"Cannot drop schema '{relation.schema}'. "
            f"Schemas (Kafka clusters) must be managed in Confluent Cloud. "
            f"This adapter does not support schema deletion."
        )

    @classmethod
    def date_function(cls):
        """
        Returns canonical date func
        """
        return "CURRENT_TIMESTAMP"

    @classmethod
    def render_model_constraint(cls, constraint: ModelLevelConstraint) -> str | None:
        # Flink expects `PRIMARY KEY (cols) NOT ENFORCED`, but the base adapter
        # renders the expression before the column list (`PRIMARY KEY NOT ENFORCED (cols)`),
        # which Flink rejects with a parse error.
        if constraint.type == ConstraintType.primary_key:
            prefix = f"constraint {constraint.name} " if constraint.name else ""
            column_list = ", ".join(constraint.columns)
            expression = f" {constraint.expression}" if constraint.expression else ""
            return f"{prefix}primary key ({column_list}){expression}"
        return super().render_model_constraint(constraint)

    @available.parse(lambda *a, **k: [])
    def get_column_schema_from_query(self, sql: str) -> list[ConfluentColumn]:
        """Get the result columns of the given sql, with names and data types as dbt-adapters gets
        them, plus each column's length in `char_size` (None for a type without one).

        dbt-adapters reads cursor.description, which carries no lengths. The contract check needs a
        yml column's length to tell STRING or BYTES from a shorter VARCHAR or VARBINARY
        (`fit_contract_columns`), and the statement's result schema has it.

        The schema comes from a `sql.dry-run`, not a real query: Flink plans the statement and
        reports its result schema without starting it, which takes a fraction of the time a
        submitted statement takes to reach RUNNING, and leaves no statement behind.
        """
        schema = self.connections.dry_run_schema(sql)
        columns = schema.columns if schema is not None else []
        return [
            cast(
                ConfluentColumn,
                replace(
                    self.Column.create(
                        column.name, self.connections.data_type_code_to_name(column.type.type)
                    ),
                    char_size=column.type.length,
                ),
            )
            for column in columns
        ]

    @available
    def fit_contract_columns(
        self, sql_columns: list[ConfluentColumn], yml_columns: list[ConfluentColumn]
    ) -> list[ConfluentColumn]:
        """Return sql_columns, the model SELECT's columns for dbt's contract check, with each
        CHAR(n) or BINARY(n) column given the type of the yml column of the same name when that's
        STRING or BYTES.

        The contract check compares base type names, so it rejects a string literal, which Flink
        types as CHAR(n), for a STRING column, and a binary literal, BINARY(n), for a BYTES column,
        though Flink writes either. Only into STRING or BYTES: lengths aren't compared, and Flink
        silently truncates a value longer than a VARCHAR(m) or VARBINARY(m) column. A CHAR(m) or
        BINARY(m) yml column fed by a VARCHAR or VARBINARY is rejected by Flink. Every other column
        is returned as it is.
        """
        yml_by_name = {column.name: column for column in yml_columns}
        fitted = []
        for column in sql_columns:
            yml_column = yml_by_name.get(column.name)
            if (
                yml_column is not None
                and FIXED_LENGTH_FITS.get(column.dtype) == yml_column.dtype
                and yml_column.char_size == MAX_LENGTH
            ):
                column = replace(column, dtype=yml_column.dtype, char_size=yml_column.char_size)
            fitted.append(column)
        return fitted

    @available.parse(_parse_callback_empty_table)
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
        return self.connections.execute(
            sql=sql,
            auto_begin=auto_begin,
            fetch=fetch,
            limit=limit,
            execution_mode=execution_mode,
            hidden=hidden,
            statement_name=statement_name,
            compute_pool_id=compute_pool_id,
            statement_properties=statement_properties,
            read_to_completion=read_to_completion,
            time_limited=time_limited,
            time_limit_secs=time_limit_secs,
        )

    @available
    def select_query_execution_mode(
        self, materialized: str | None, execution_mode: str | None
    ) -> str | None:
        """The execution mode the SELECT of a model of this `materialized` runs in, or
        `execution_mode` (the model's config, or None for the profile's) for a materialization
        that doesn't decide it. See `execution_mode.select_query_execution_mode`."""
        return select_query_execution_mode(materialized, execution_mode)

    @available
    def get_unit_test_execution_mode(self, tested_node_unique_id: str) -> str:
        """The execution mode a unit test of the model `tested_node_unique_id` runs in: the one
        its materialization runs its SELECT in, else the model's `execution_mode` config, else the
        profile's. Always a query mode: a DDL mode maps to its query mode.

        The unit test node is built with a fresh config and a cut-down manifest, so the tested
        model comes from the full manifest dbt registers on the adapter as its macro resolver.

        Raises:
            DbtRuntimeError: if the full manifest isn't available, or has no such node. The
                profile's mode is not a safe guess: the two modes give different answers.
        """
        nodes = getattr(self.get_macro_resolver(), "nodes", None)
        node = nodes.get(tested_node_unique_id) if nodes is not None else None
        if node is None:
            raise DbtRuntimeError(
                f"Couldn't find the tested model '{tested_node_unique_id}' in the manifest, so "
                "its materialization, which decides the unit test's execution mode, is unknown."
            )
        mode = select_query_execution_mode(
            node.config.get("materialized"), node.config.get("execution_mode")
        )
        return query_execution_mode(mode or self.config.credentials.execution_mode)

    @available
    def get_data_test_execution_mode(self, execution_mode: str | None) -> str:
        """The execution mode a data test runs in: always `snapshot`. See
        `execution_mode.data_test_execution_mode`."""
        return data_test_execution_mode(execution_mode)

    @available
    def get_data_test_time_limit_secs(self, time_limit_secs: object) -> float | None:
        """A data test's own `test_statement_timeout_secs`, or None to use the profile's. Raises
        a DbtRuntimeError if it isn't a positive, finite number of seconds: the materialization
        calls this before any statement, so a bad limit doesn't first drop stored failures."""
        if time_limit_secs is None:
            return None
        return validate_time_limit_secs(time_limit_secs)

    @available
    def drop_materialized_table(self, relation: BaseRelation) -> None:
        """DROP MATERIALIZED TABLE IF EXISTS, then wait for the catalog to agree.

        MTs need this dedicated drop — a regular DROP TABLE phantom-drops
        them (see drop_relation). IF EXISTS keeps a stale relation cache or
        an externally-dropped table from failing the run; the cache is
        evicted first, mirroring SQLAdapter.drop_relation.

        Unlike a regular DROP TABLE, the MT drop removes its catalog entry
        asynchronously. Every caller immediately recreates the name, and
        racing that teardown fails ("table already exists") or, worse — on
        the CREATE OR ALTER path — silently binds to the dying table. So poll
        until the entry is gone; on timeout raise a retriable DbtDatabaseError
        (`dbt retry` picks it up once the teardown finishes).
        """
        self.cache_dropped(relation)
        self.execute(
            f"DROP MATERIALIZED TABLE IF EXISTS {relation}", execution_mode="streaming_ddl"
        )
        self._wait_for_catalog_absence(relation)

    def _wait_for_catalog_absence(self, relation: BaseRelation, timeout: float = 120.0) -> None:
        """Poll INFORMATION_SCHEMA until `relation` no longer appears."""
        deadline = time.monotonic() + timeout
        backoff = 1.0
        while True:
            if self.get_relation_kind(relation) == "absent":
                return
            if time.monotonic() >= deadline:
                raise DbtDatabaseError(
                    f"Dropped materialized table {relation} is still listed in the "
                    f"catalog after {timeout:.0f}s; its asynchronous teardown is "
                    f"lagging. Retry with `dbt retry` once it completes."
                )
            time.sleep(backoff)
            backoff = min(backoff * 2, 10.0)

    @available
    def get_relation_kind(self, relation: BaseRelation) -> str:
        """Classify what `relation` currently is in the live catalog.

        Returns 'materialized_table', 'regular' (table or view), or 'absent'
        (no catalog entry). Deliberately a live probe rather than a relation
        cache lookup: the cache can't tell an MT from a regular table (see
        drop_relation) and may be stale.
        """
        _, table = self.execute(
            "SELECT IS_MATERIALIZED FROM INFORMATION_SCHEMA.`TABLES` "
            f"WHERE TABLE_CATALOG_ID = '{relation.database}' "
            f"AND TABLE_SCHEMA = '{relation.schema}' "
            f"AND TABLE_NAME = '{relation.identifier}'",
            fetch=True,
        )
        if len(table.rows) == 0:
            return "absent"
        if any(str(row[0]).upper() == "YES" for row in table.rows):
            return "materialized_table"
        return "regular"

    def drop_relation(self, relation: BaseRelation) -> None:
        """Drop a relation, routing Flink materialized tables to the MT drop.

        A Flink materialized table reports TABLE_TYPE='BASE TABLE', so dbt's
        relation cache types it as a regular table and the drop macro renders
        DROP TABLE. The server does NOT reject that: it silently accepts DROP
        TABLE against an MT and phantom-drops it — the catalog entry
        disappears transiently, but the table's backing resources survive,
        same-name creates keep failing with "table already exists", and the
        MT later resurfaces in the catalog. Because the failed drop raises no
        error, no fallback can catch it: materialized tables must be detected
        *before* the drop — one IS_MATERIALIZED lookup, skipped for views,
        which can't be MTs — and routed to drop_materialized_table. This is
        what lets --full-refresh replace a materialized table after a model
        switches away from the materialized_table materialization.
        """
        # RelationType subclasses str, so this compares the enum's value; a
        # None type (unknown) conservatively still gets the pre-check.
        if relation.type != "view" and self.get_relation_kind(relation) == "materialized_table":
            self.drop_materialized_table(relation)
            return
        super().drop_relation(relation)

    @available
    def get_statement_name(
        self,
        model_name: str,
        project_name: str,
        suffix: str = "",
        statement_name_override: str | None = None,
    ) -> str:
        """Build a deterministic, sanitized Flink statement name.

        Called from Jinja macros via adapter.get_statement_name().
        Returns the final name ready for the Flink API. `name_prefix` is
        prepended to every name, while `statement_name_prefix` is prepended only when no
        `statement_name_override` is provided.
        """
        creds = self.config.credentials
        if statement_name_override:
            name = f"{creds.name_prefix}{statement_name_override}{suffix}"
        else:
            prefix = f"{creds.name_prefix}{creds.statement_name_prefix}"
            name = f"{prefix}{project_name}-{model_name}{suffix}"
        return sanitize_statement_name(name)

    def _handle_pool_scoped_403(
        self,
        e: OperationalError,
        statement_name: str,
        *,
        action: str,
        expect_exists: bool = True,
    ) -> bool:
        """Decide how to treat an OperationalError from a statement API call.

        Compute-pool-scoped FlinkDeveloper roles return 403 — not 404 — when
        the target statement does not exist or lives on a different compute
        pool than the one in config (Confluent Cloud intentionally hides
        existence across pool boundaries). We can't disambiguate "missing"
        from "no permission" from the response, so we treat 403 as missing and
        let any genuine permission problem surface on a subsequent operation
        that runs on the same scope.

        Returns True if `e` was a handled 403 (the caller should treat the
        statement as missing); returns False if it's any other error (the
        caller must re-raise).

        action: noun describing the call ("deletion", "inspection"), used in
            the message. expect_exists: if True (default), the 403 is
            surprising — the caller had reason to believe the statement
            existed — so we log a loud warning. If False (e.g.
            orphan-cleanup paths), the 403 is expected and we log at debug.
        """
        if getattr(e, "http_status_code", None) != 403:
            return False
        if expect_exists:
            logger.warning(
                f"Got 403 during {action} of Flink statement "
                f"'{statement_name}'. Under compute-pool-scoped roles this "
                f"is the expected response for a statement that is missing "
                f"or lives on a different compute pool, so we are treating "
                f"it as missing. If subsequent operations fail "
                f"unexpectedly, verify that the API key can manage "
                f"statements in this compute pool."
            )
        else:
            logger.debug(
                f"Got 403 on opportunistic {action} of statement "
                f"'{statement_name}' (no orphan present)."
            )
        return True

    @available
    def statement_needs_restart(self, statement_name: str) -> bool:
        """Return True if the long-running statement should be re-submitted.

        Kept for macros that call it; `decide_action` uses inspect_statement, which returns the
        same answer and the statement's SQL from one lookup.
        """
        return self.inspect_statement(statement_name).needs_restart

    @available
    def inspect_statement(self, statement_name: str) -> StatementInspection:
        """Look up the long-running statement once, for `decide_action` (Jinja).

        Returns `needs_restart`: True when the statement is missing (404, or 403 under
        pool-scoped roles — see _handle_pool_scoped_403) or in a terminal phase (COMPLETED,
        STOPPED, FAILED, DELETED); False for healthy phases, including in-flight transitions
        (PENDING, RUNNING, DEGRADED, STOPPING, DELETING) which we must not interrupt. And `sql`:
        the SQL Confluent stores for the statement, exactly as submitted, or None when there's no
        statement to read. No side effects.

        `decide_action` uses `needs_restart` to recover a streaming_table whose INSERT died
        without the table being dropped, and `sql` for the SQL logic check.
        """
        handle = self.connections.get_thread_handle()
        try:
            statement = handle.get_statement(statement_name)
        except StatementNotFoundError:
            return StatementInspection(needs_restart=True, sql=None)
        except OperationalError as e:
            if not self._handle_pool_scoped_403(e, statement_name, action="inspection"):
                raise
            return StatementInspection(needs_restart=True, sql=None)
        return StatementInspection(
            needs_restart=statement.phase.is_terminal, sql=statement.spec.get("statement")
        )

    @available
    def delete_statement(self, statement_name: str, expect_exists: bool = True) -> None:
        """Delete a Flink statement by name. No-op if it doesn't exist.

        See _handle_pool_scoped_403 for how the 403 that pool-scoped roles
        return for a missing statement is treated. expect_exists controls
        whether that 403 warns loudly (default) or logs quietly (e.g.
        orphan-cleanup paths where the statement is opportunistically deleted).

        Async deletion is not awaited here: the connection manager retries
        CREATE on 409 to handle the in-flight teardown race against the
        next statement that reuses this name.
        """
        handle = self.connections.get_thread_handle()
        try:
            handle.delete_statement(statement_name)
        except StatementNotFoundError:
            return  # Already gone (either deleted instantly or never existed)
        except OperationalError as e:
            if not self._handle_pool_scoped_403(
                e, statement_name, action="deletion", expect_exists=expect_exists
            ):
                raise

    @available
    def ensure_tableflow_config(
        self, relation: BaseRelation, tableflow_config: dict | None
    ) -> None:
        """Ensure `relation`'s backing Kafka topic reflects `config(tableflow={...})`.

        See `tableflow.reconcile_tableflow_config` for the shape/behavior --
        this is a thin wrapper providing the live driver connection, since
        that module has no notion of a dbt connection or thread state.
        """
        handle = self.connections.get_thread_handle()
        tableflow.reconcile_tableflow_config(handle, relation, tableflow_config)

    @available
    def disable_tableflow_if_enabled(self, relation: BaseRelation) -> None:
        """Disable Tableflow on `relation`'s backing Kafka topic if currently enabled.

        Only ever called by a Jinja caller that has already checked its own
        `tableflow` config is set (see `disable_old_enablements_before_drop` in
        helpers.sql) -- this method itself takes no config, on purpose: it
        can't know why it's being called, only what's true on the server
        right now, which is exactly what it's here to check.

        confluent_sql recommends disabling Tableflow -- and waiting for the
        removal to be confirmed -- before a DROP TABLE, so the drop doesn't
        race an active materialization. A silent no-op if Tableflow was
        never enabled.

        Calls the driver's `Connection` directly (no SQL statement, no
        cursor), bypassing `exception_handler`'s usual confluent_sql ->
        DbtDatabaseError wrapping -- so any error other than "not enabled"
        is wrapped here instead.
        """
        handle = self.connections.get_thread_handle()
        if tableflow.probe_tableflow_state(handle, relation) is None:
            return
        # Blocks (by default) until the topic is confirmed gone
        logger.info(f"Disabling Tableflow on {relation} before drop.")
        tableflow.disable_tableflow_topic(handle, relation)

    @available
    def validate_tableflow_config(self, tableflow_config: object) -> None:
        """Raise `CompilationError` if a set `tableflow` config is malformed. Validation only: it
        parses the config into the driver's types and makes no driver or network calls, so it
        runs before any DDL, and a bad config can't leave a table behind (or, on
        `--full-refresh`, replace one) before the run fails."""
        if tableflow_config is None:
            return
        tableflow.TableflowDesiredState.from_spec(tableflow_config)

    @available
    def validate_lightning_table_config(
        self,
        identifier: str | None,
        lightning_table_config: object,
        model_description: str | None,
    ) -> None:
        """Raise `CompilationError` if a set `lightning_table` config, or the model's name,
        would be rejected by the lightning table API. Validation only, with no driver calls; it
        runs before any DDL so a bad name or description can't leave a table behind."""
        if lightning_table_config is None:
            return
        lightning_table.validate_lightning_table_name(identifier)
        lightning_table.LightningTableDesiredState.from_spec(
            lightning_table_config, model_description
        )

    @available
    def ensure_lightning_table_config(
        self,
        relation: BaseRelation,
        lightning_table_config: object,
        model_description: str | None,
    ) -> None:
        """Ensure `relation`'s backing Kafka topic reflects `config(lightning_table=...)`.

        See `lightning_table.reconcile_lightning_table_config`; a thin wrapper providing the
        live driver connection.
        """
        handle = self.connections.get_thread_handle()
        lightning_table.reconcile_lightning_table_config(
            handle, relation, lightning_table_config, model_description
        )

    @available
    def require_lightning_table_scope(self) -> None:
        """Raise before any DDL if the connection's cloud and region, which enabling a lightning
        table needs, can't be determined. See `lightning_table.require_lightning_table_scope`."""
        lightning_table.require_lightning_table_scope(self.connections.get_thread_handle())

    @available
    def disable_lightning_table_if_enabled(self, relation: BaseRelation) -> None:
        """Disable the lightning table on `relation`'s backing Kafka topic if enabled.

        Like `disable_tableflow_if_enabled`, takes no config on purpose: the Jinja caller has
        already checked `lightning_table` is configured (`disable_old_enablements_before_drop`),
        and this only checks what's true on the server. A silent no-op if never enabled.
        """
        handle = self.connections.get_thread_handle()
        if lightning_table.probe_lightning_table_state(handle, relation) is None:
            return
        # Blocks (by default) until the table is confirmed gone
        logger.info(f"Disabling lightning table on {relation} before drop.")
        lightning_table.disable_lightning_table(handle, relation)

    def pre_model_hook(self, config: Mapping[str, Any]) -> None:
        """Reset this thread's deferred-cleanup registry.

        Worker threads are reused across nodes, so entries left behind by a
        node that died without reaching its post-hook (e.g. SIGKILL mid-run)
        must not leak into the next node's cleanup.

        Deliberately ignores `config`: dbt-core's test task passes the whole
        context dict here instead of the config, so the argument can't be
        relied on across node types.
        """
        self._deferred_cleanups.relations.clear()

    @available
    def defer_drop(self, relation) -> None:
        """Register a relation for post_model_hook to drop.

        dbt calls post_model_hook in a try/finally around the materialization,
        so registered relations are dropped even when the materialization
        raises — the closest thing to try/finally that Jinja macros can get.
        Register temp relations *before* creating them: the drop goes through
        `drop_relation` (IF EXISTS), so a failure before creation is a no-op.

        Statements are intentionally not registered for deletion here: the temp
        objects are created by bounded statements (drift check appends
        `WHERE FALSE`; unit-test fixtures are bounded INSERTs), which reach a
        terminal phase immediately and are reaped by the cursor.close() in
        ConfluentConnectionManager.execute(). DROP also succeeds without first
        stopping any dependent statement.
        """
        if relation not in self._deferred_cleanups.relations:
            self._deferred_cleanups.relations.append(relation)

    def post_model_hook(self, config: Mapping[str, Any], context: Any) -> None:
        """Drop the temp relations registered by this node.

        Uses `drop_relation` so cleanup is relation-type aware (table, view,
        materialized view — each `drop ... if exists`) and keeps dbt's relation
        cache consistent, rather than hardcoding DROP TABLE.

        dbt calls this in a try/finally around the materialization, so it also
        runs when the materialization failed. Cleanup failures are demoted to
        warnings: raising here would mask the materialization's own error, and
        a leaked temp object is reclaimed by the next run's preemptive drop.

        Like pre_model_hook, ignores its arguments and relies only on the
        thread-local registry.
        """
        relations = self._deferred_cleanups.relations
        for relation in relations:
            try:
                self.drop_relation(relation)
            except Exception as e:
                logger.warning(
                    f"Failed to drop {relation} during post-model cleanup: {e}. "
                    f"It will be reclaimed by the next run."
                )
        self._deferred_cleanups.relations.clear()

    @classmethod
    def convert_text_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "STRING"

    @classmethod
    def convert_number_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        decimals = agate_table.aggregate(agate.MaxPrecision(col_idx))
        return "FLOAT" if decimals else "INT"

    @classmethod
    def convert_integer_type(cls, agate_table, col_idx):
        return "INT"

    @classmethod
    def convert_datetime_type(cls, agate_table, col_idx) -> str:
        return "TIMESTAMP"

    def rename_relation(self, from_relation, to_relation):
        """Custom rename_relation routine.

        `ALTER TABLE` is not supported, so we raise an exception if a user tries.
        `ALTER VIEW ... RENAME TO` should be supported, but the server gives an
        error if we try to use it. I confirmed that it's a bug, it should be supported,
        but it doesn't work. For now, fall back to creating a clone, and then dropping
        the original view.
        Link to jira issue: https://confluentinc.atlassian.net/browse/FSE-878
        """
        if not from_relation.is_view:
            raise DbtDatabaseError(
                f"Renaming is only supported in views, got {from_relation.type}"
            )

        self.cache_renamed(from_relation, to_relation)

        # Now, to manually duplicate a view, we first need to get its definition using a SHOW
        _, res = self.execute(f"SHOW CREATE VIEW {from_relation.identifier}", fetch=True)
        ddl = res[0].values()[0]

        # Fully quote the entire relation, regardless of include policies.
        old_fqn = from_relation.make_confluent_fqn()
        new_fqn = to_relation.make_confluent_fqn()

        # I don't like this, but it's a temporary workaround hopefully.
        # Use regexp to extract the definition of the view we want to clone.
        pattern = re.compile(
            rf"(CREATE\s+VIEW\s+){re.escape(old_fqn)}(?=(\s|\(|\\n|$))",
            re.IGNORECASE | re.MULTILINE,
        )

        # Create the cloned view
        new_ddl = pattern.sub(rf"\1{new_fqn}", ddl, count=1)
        self.execute(new_ddl)

        # Drop the original one
        self.execute(f"DROP VIEW {old_fqn}")

    def get_catalog(
        self,
        relation_configs: Iterable[RelationConfig],
        used_schemas: frozenset[tuple[str, str]],
    ) -> tuple["agate.Table", list[Exception]]:
        """
        Catalog for the project's own relations, taken from its DAG.

        dbt only scopes the catalog to selected relations when it compiled first; otherwise
        (e.g. `docs generate --no-compile`) it falls back to this method, whose default reads
        the whole schema. That times out on Confluent Cloud and depends on every other relation
        in the environment, so scope it to `relation_configs` (every relational node and source
        in the manifest) and use the same chunked path as a selected catalog.
        """
        relations: set[BaseRelation] = {
            self.Relation.create_from(self.config, node) for node in relation_configs
        }
        return self.get_catalog_by_relations(used_schemas, relations)

    def _get_one_catalog_by_relations(
        self,
        information_schema: InformationSchema,
        relations: list[BaseRelation],
        used_schemas: frozenset[tuple[str, str]],
    ) -> "agate.Table":
        """Catalog for exactly `relations`; `catalog.query_catalog_rows` describes the querying."""
        catalog = list(query_catalog_rows(self.execute_macro, information_schema, relations))
        return self._assemble_catalog(catalog, used_schemas)

    def _assemble_catalog(
        self, catalog: list[dict[str, Any]], used_schemas: frozenset[tuple[str, str]]
    ) -> "agate.Table":
        """Fold the table rows and column rows from the catalog macros into catalog rows."""
        # Sort by database.schema.name first, so we get all the rows (table and columns) for
        # any given table in the right order.
        # Then sort based on whether table_type is None.
        # This sorts the list so that we get the table definition first, then all the
        # columns for that table.
        # Finally, sort by column_index so we can build the catalog table by simply
        # iterating over this list in order.
        catalog.sort(
            key=lambda x: (
                x["table_database"],
                x["table_schema"],
                x["table_name"],
                x["table_type"] is None,
                x["column_index"],
            )
        )
        rows = []
        table_type = None
        for row in catalog:
            if row["table_type"] is not None:
                table_type = row["table_type"]
                continue
            row["table_type"] = table_type
            rows.append(row)

        # Create agate table
        table = agate.Table.from_object(rows)

        # Filter using the base adapter's method
        return self._catalog_filter_table(table, used_schemas)

    @available
    def validate_fixture_rows(
        self, input_relation: BaseRelation, rows: list[dict[str, Any]]
    ) -> None:
        """Refuse a `dict` or `csv` fixture's `rows` that supply a value for a CONSTRUCTED-type
        column of `input_relation`, the live relation the fixture stands in for: no YAML or CSV
        value can be cast into such a column.

        Called through dbt-core's `validate_fixture_rows` hook, which only fixtures built from rows
        reach: a `format: sql` fixture is the user's own SQL and is never checked. A column counts
        as supplied when some row gives it a value other than null. With none supplied, no dry run
        is made.

        Raises:
            UnsupportedColumnTypeError: naming the column and its type.
        """
        supplied = {column for row in rows for column, value in row.items() if value is not None}
        if not supplied:
            return
        # The profile's mode, like the INSERT that loads the fixture.
        schema = self.connections.dry_run_schema(f"select * from {input_relation}")
        if schema is not None:
            reject_supplied_constructed_columns(schema.columns, supplied)

    @available
    def get_tested_model_columns(
        self, main_sql: str, expect_columns: list[str], execution_mode: str | None = None
    ) -> list[ConfluentColumn]:
        """The tested model's columns, from one dry run of the unit test's `main_sql`.

        Run after the fixture temp tables exist, since `main_sql` reads them. Nothing about the
        deployed model, its alias or its contract is consulted, so the model needn't be built.
        Only a column named in `expect_columns` (matched case-insensitively) is strict: its
        `data_type` is a type `CAST` accepts (`column_types.castable_type`). Any other column is
        display-only: its `data_type` is `display_type`'s label, not a CAST target, and its type
        isn't checked, so the unit test macro must only cast `expect_columns`. With empty
        `expect_columns` no column is strict and nothing is cast.

        Raises:
            UnsupportedColumnTypeError, NoDdlSpellingError, UnknownColumnTypeError: for an
                `expect_columns` column whose type can't be cast to.
            DbtDatabaseError: if the dry run fails, for example on invalid SQL.
        """
        # The mode unit.sql runs `main_sql` in (`execution_mode`; the profile's if None): a model
        # that only works in streaming mode (a UDF call, for example) can't be planned as a
        # snapshot.
        schema = self.connections.dry_run_schema(main_sql, execution_mode=execution_mode)
        if schema is None:
            raise DbtDatabaseError(
                f"The dry run of the unit test's query reported no columns: {main_sql}"
            )
        strict = {name.lower() for name in expect_columns}
        return [
            cast(
                ConfluentColumn,
                ConfluentColumn.create(
                    column.name,
                    castable_type(column.name, column.type)
                    if column.name.lower() in strict
                    else display_type(column.type),
                ),
            )
            for column in schema.columns
        ]

    @available
    def parse_unit_test_ctes(
        self, extra_ctes: Iterable[Mapping[str, Any]], compiled_sql: str
    ) -> ParsedUnitTestCtes:
        """Parse the CTE information injected by dbt-core for unit tests.

        dbt-core compiles unit test fixtures as CTEs with the format:
            " __dbt__cte__<name> as (\n<fixture_sql>\n)"
        and injects them at the start of the compiled SQL's WITH clause (ahead
        of any CTEs the model defines itself).

        Returns a ParsedUnitTestCtes with each fixture CTE's name, body, and
        original model identifier, and the compiled SQL with only those fixture
        CTEs removed to recover the main query (the model's own CTEs are kept).
        """
        return parse_unit_test_ctes(extra_ctes, compiled_sql)

    @available
    def generate_schema_check_temp_name(self, identifier: str) -> str:
        """Generate the temporary table name for a model's schema drift check.

        Deterministic per model, on purpose: the temp table is normally
        dropped by post_model_hook (which runs even when the materialization
        fails), but a hard-killed process or a cleanup drop that fails leaks
        it as a real Kafka-backed topic. With a stable name, the next drift
        check reclaims the leak: the temp-table path drops it with DROP TABLE
        IF EXISTS before recreating, and the dry-run path finds it with
        get_relation and defers its drop to post_model_hook. (Concurrent runs
        of the same project would collide on this name, but they already
        collide on the deterministic Flink statement names, so this adds no
        new hazard.)
        """
        return "__dbt_tmp_schema_check_" + identifier

    @available
    def escape_string_literal(self, value: object) -> str:
        """Escape a value for embedding in a Flink SQL string literal ('...').

        Flink SQL escapes a single quote inside a string literal by doubling
        it. Used when rendering user-supplied config (WITH option keys/values,
        `connector`) into DDL, where an unescaped quote would break the
        statement — or terminate the literal and inject arbitrary clauses.
        """
        return str(value).replace("'", "''")

    @available
    def all_confluent_config_keys(self) -> list[str]:
        """Every dbt-confluent-specific config key any materialization recognizes.

        The Jinja caller (`validate_materialization_config` in helpers.sql)
        probes exactly these keys via `config.get(...)` -- and no others --
        so a user's own custom config keys (read by their own hooks/macros)
        are never inspected or second-guessed by this adapter, regardless of
        which key name they happen to pick.
        """
        return sorted(_ALL_CONFIG_KEYS)

    @available
    def validate_materialization_config(
        self, materialization: str, observed_config: dict[str, Any]
    ) -> None:
        """Raise CompilationError for a dbt-confluent config key set on a
        materialization that doesn't consume it.

        observed_config: every key from `all_confluent_config_keys()` that
        this model actually set (`config.get(key) is not none`), gathered by
        the calling Jinja macro, mapped to its configured value.

        `ignore_unsupported_config` (a `config(...)` list of key name
        strings) lets a model opt specific keys out of this check -- e.g. if
        a key name coincidentally collides with the user's own unrelated
        custom config read by their own hooks/macros. Deliberately list-based
        rather than a blanket on/off switch, so opting out of one false
        positive can't also silently swallow a real future mistake on a
        different key in the same model.
        """
        allowed = MATERIALIZATION_CONFIG_KEYS.get(materialization)
        if allowed is None:
            return

        ignore_list = observed_config.get("ignore_unsupported_config") or []
        if not isinstance(ignore_list, list) or not all(isinstance(k, str) for k in ignore_list):
            raise CompilationError(
                "'ignore_unsupported_config' config must be a list of config key name strings."
            )
        ignored = set(ignore_list)

        unsupported = sorted(
            key for key in observed_config if key not in allowed and key not in ignored
        )
        if not unsupported:
            return

        violations = []
        for key in unsupported:
            supported_on = sorted(
                mat for mat, keys in MATERIALIZATION_CONFIG_KEYS.items() if key in keys
            )
            supported_str = (
                ", ".join(f"'{mat}'" for mat in supported_on)
                if supported_on
                else "no materialization"
            )
            violations.append(
                f"  - '{key}' is not supported for the '{materialization}' materialization "
                f"(supported on: {supported_str})."
            )
        raise CompilationError(
            "Unsupported config:\n"
            + "\n".join(violations)
            + "\nIf this is intentional (e.g. a coincidental name collision with your own "
            "custom config read by another macro), add the key to "
            "config(ignore_unsupported_config=[...])."
        )

    @available
    def validate_distributed_by_config(self, dist: object) -> None:
        """Raise CompilationError if the `distributed_by` config is malformed.

        Called once per materialization run so downstream consumers
        (`get_distributed_by_clause`, `check_for_schema_drift`) can read the
        config directly without re-validating.

        Allowed shape: a dict with a non-empty list/tuple of non-empty
        strings under `columns`, an optional positive int under `buckets`,
        and no other keys. `bool` is a subclass of `int` in Python, so it's
        excluded explicitly to keep `True`/`False` from slipping through.
        """
        if dist is None:
            return
        if not isinstance(dist, dict):
            raise CompilationError(
                "'distributed_by' config must be a mapping with a non-empty "
                "'columns' list of column names"
            )
        columns = dist.get("columns")
        if not columns or isinstance(columns, str) or not isinstance(columns, (list, tuple)):
            raise CompilationError(
                "'distributed_by' config must be a mapping with a non-empty "
                "'columns' list of column names"
            )
        for col in columns:
            if not isinstance(col, str) or not col:
                raise CompilationError(
                    "'distributed_by.columns' must contain only non-empty strings"
                )
            if "`" in col:
                raise CompilationError(
                    f"'distributed_by.columns' must not contain backtick characters; got: {col}"
                )
        buckets = dist.get("buckets")
        if buckets is not None:
            if isinstance(buckets, bool) or not isinstance(buckets, int) or buckets <= 0:
                raise CompilationError(
                    f"'distributed_by.buckets' must be a positive integer; got: {buckets}"
                )
        unknown = set(dist.keys()) - {"columns", "buckets"}
        if unknown:
            # Sort for stable messages; mention the first to mirror the
            # previous Jinja behavior of failing on the first unknown key.
            key = sorted(unknown)[0]
            raise CompilationError(
                f"'distributed_by' has unknown key '{key}'. Allowed keys: 'columns', 'buckets'"
            )

    @available
    def validate_materialized_table_config(self, model_config: Any) -> None:
        """Reject configs Confluent's MT dialect doesn't support.

        `freshness_interval`, `refresh_mode`, and `partition_by` exist in
        open-source Flink materialized tables but not in Confluent's dialect.
        Collects every offending key into one error. `model_config` is the
        Jinja config object (anything with `.get`); distributed_by and
        start_mode are validated by their own helpers.
        """
        unsupported = [
            key
            for key in ("freshness_interval", "refresh_mode", "partition_by")
            if model_config.get(key) is not None
        ]
        if unsupported:
            keys = "', '".join(unsupported)
            verb = "is" if len(unsupported) == 1 else "are"
            # "contract" is a dbt-core built-in, not one of our own keys, so it isn't
            # in MATERIALIZATION_CONFIG_KEYS -- listed separately here.
            supported = sorted(MATERIALIZATION_CONFIG_KEYS["materialized_table"] | {"contract"})
            raise CompilationError(
                f"'{keys}' {verb} not supported by the 'materialized_table' "
                f"materialization for Confluent Flink.\n"
                f"Supported config options include: {', '.join(supported)}."
            )

    @available
    def validate_function_config(
        self, model_config: Any, relation: BaseRelation
    ) -> functions.FunctionConfig:
        """Validate a `function` node's config; see `functions.validate_function_config`.

        Unqualified connection names resolve against the function's own catalog and database,
        and a relative `artifact_path` against the dbt project root. An `artifact_path` is named
        after this dbt project and the function.
        """
        return functions.validate_function_config(
            model_config,
            relation.database,
            relation.schema,
            project_root=Path(self.config.project_root),
            project=self.config.project_name,
            function=relation.identifier,
            digest=self._artifacts_repo.digest,
        )

    @available
    def describe_function(
        self, relation: BaseRelation, compute_pool_id: str | None = None
    ) -> functions.FunctionState | None:
        """The live function at `relation`, or None if it doesn't exist.

        The lookup runs on the function's `compute_pool_id` override (the connection default if
        None), like the statements that create or drop it. See `functions.describe_function`.
        This is the one `DESCRIBE`: pass its result to `plan_function_change` and
        `apply_function`.
        """
        return functions.describe_function(self._function_executor(compute_pool_id), relation)

    @available
    def plan_function_change(
        self, existing: functions.FunctionState | None, udf: functions.FunctionConfig
    ) -> list[str] | None:
        """Compare the live function (`describe_function`'s result) to the validated config `udf`.

        See `functions.plan_function_change`. A function from an `artifact_path` is compared
        against the artifact already uploaded for that content, if any.
        """
        if udf.artifact_config:
            artifact = self._artifacts_repo.find(
                self.connections.get_thread_handle(), udf.artifact_config.key
            )
            udf = udf._replace(artifact_id=artifact.id if artifact else None)
        return functions.plan_function_change(existing, udf)

    def _function_executor(self, compute_pool_id: str | None) -> functions.FunctionExecutor:
        """`self.execute` bound to a function's `compute_pool_id` override."""

        def execute(sql: str, **kwargs: Any) -> tuple[AdapterResponse, "agate.Table"]:
            return self.execute(sql, compute_pool_id=compute_pool_id, **kwargs)

        return execute

    @available
    def plan_function_action(
        self,
        relation: BaseRelation,
        changes: list[str] | None,
        on_configuration_change: str | None,
        full_refresh: bool,
    ) -> dict[str, str | None]:
        """Decide what to do with a function given its changes, `on_configuration_change` and
        whether this is a `--full-refresh`.

        See `functions.plan_function_action`; returns its `action` and `message` as a dict.
        An unset `on_configuration_change` means dbt's default, `apply`.
        """
        plan = functions.plan_function_action(
            relation.render(),
            changes,
            str(on_configuration_change or "apply").lower(),
            bool(full_refresh),
        )
        return plan._asdict()

    @available
    def apply_function(
        self,
        relation: BaseRelation,
        udf: functions.FunctionConfig,
        existing: functions.FunctionState | None,
        compute_pool_id: str | None,
        create_statement_name: str,
        drop_statement_name: str,
    ) -> AdapterResponse:
        """Create the function at `relation`, first dropping `existing` (its live state, from
        `describe_function`) if there is one.

        The artifact is sorted out *before* anything is dropped: an `artifact_path` is uploaded
        (see `function_artifacts`) and a configured `artifact_id` is checked to exist, so a bad
        artifact fails the run with the existing function untouched. If the create then fails
        after the drop, the function that was dropped is re-created from `existing`, which is
        held in memory only. A process that dies between the drop and the create leaves no
        function behind and nothing to restore it from. The artifact the function replaced is
        left in place, since statements may still be bound to it (see
        `sweep_function_artifacts`). Returns the create statement's response.
        """
        conn = self.connections.get_thread_handle()
        execute = self._function_executor(compute_pool_id)
        if udf.artifact_config:
            artifact_id = self._artifacts_repo.ensure(conn, udf.artifact_config).id
        else:
            assert udf.artifact_id  # validation guarantees one or the other
            artifact_id = udf.artifact_id
            if existing is not None:
                # Eagerly check that the newly specified artifact exists before we drop anything
                self._require_artifact_exists(conn, artifact_id)
        create_sql = functions.render_create_function(
            relation, udf.class_name, udf.language, artifact_id, udf.connections
        )
        if existing is not None:
            # A failed drop leaves the function in place, so there is nothing to restore.
            execute(f"drop function {relation.render()}", statement_name=drop_statement_name)
        try:
            response, _ = execute(create_sql, statement_name=create_statement_name)
        except Exception:
            if existing is not None:
                self._restore_function(relation, existing, execute, create_statement_name)
            raise
        if existing is not None and existing.artifact_id != artifact_id:
            logger.warning(
                warning_tag(
                    f"Function {relation.render()} now uses artifact {artifact_id}. Statements "
                    f"started before this change stay on the old artifact {existing.artifact_id} "
                    "until they are recreated; it is not deleted. Once they are, "
                    "`dbt run-operation sweep_function_artifacts` lists unused artifacts."
                )
            )
        return response

    def _require_artifact_exists(self, conn: Connection, artifact_id: str) -> None:
        """Fail if the artifact doesn't exist, rather than dropping a function we can't recreate.

        Any failure to look it up blocks too (e.g. a key that can't use the artifact API): a
        config that names an artifact needs the credentials to check it.
        """
        try:
            conn.get_artifacts_api().get(artifact_id)
        except ArtifactNotFoundError as e:
            raise CompilationError(
                f"Artifact '{artifact_id}' doesn't exist in this environment, cloud and region."
            ) from e

    def _restore_function(
        self,
        relation: BaseRelation,
        previous: functions.FunctionState,
        execute: functions.FunctionExecutor,
        statement_name: str,
    ) -> None:
        """Best-effort: re-create the previous function after a failed create."""
        try:
            sql = functions.render_create_function(
                relation,
                previous.class_name,
                previous.language,
                previous.artifact_id,
                sorted(previous.connections),
            )
            execute(sql, statement_name=sanitize_statement_name(f"{statement_name}-restore"))
            logger.warning(
                warning_tag(
                    f"Changing function {relation.render()} failed; restored the previous one."
                )
            )
        except Exception as e:
            logger.error(f"Could not restore the previous function {relation.render()} ({e}).")

    @available
    def list_function_artifacts(self, list_file: str | None = None) -> None:
        """The `list_function_artifacts` run-operation (see `ArtifactSweeper.write_listing`)."""
        self._artifact_sweeper().write_listing(self.config.target_path, list_file)

    @available
    def sweep_function_artifacts(self, delete: bool = False, list_file: str | None = None) -> None:
        """The `sweep_function_artifacts` run-operation (see `ArtifactSweeper.sweep`)."""
        self._artifact_sweeper().sweep(delete, list_file)

    def _artifact_sweeper(self) -> function_artifacts.ArtifactSweeper:
        return function_artifacts.ArtifactSweeper(
            self.connections.get_thread_handle(),
            self.config.project_name,
            self.config.credentials.database,
            self.config.credentials.schema,
            self.config.project_root,
        )

    @available
    def warn_function_change(self, message: str) -> None:
        """Log a function-config-change warning, tagged so it stands out in the terminal."""
        logger.warning(warning_tag(message))

    @available
    def noop_response(self, message: str) -> AdapterResponse:
        """A response for a materialization step that deliberately submitted no statement."""
        return AdapterResponse(_message=message)

    @available
    def render_start_mode(self, value: object) -> str:
        """Validate the `start_mode` config and render the START_MODE value.

        Accepts the eight documented Confluent forms as a plain string (what
        users paste from the docs): FROM_BEGINNING / RESUME_OR_FROM_BEGINNING
        (no argument), FROM_TIMESTAMP / RESUME_OR_FROM_TIMESTAMP (argument
        required), FROM_NOW / RESUME_OR_FROM_NOW (argument optional). The
        keyword is normalized to uppercase and its arity enforced; the
        argument is only checked lexically (see _START_MODE_RE) and passed
        through verbatim, because the server accepts more than a plain string
        literal there — FROM_NOW takes an interval literal such as
        INTERVAL '7' DAY — and is the authority on its structure. Validation
        is eager on purpose: a bad start_mode must fail before the
        full-refresh path drops the existing table. Returns '' when the
        config is unset; raises CompilationError on anything else.
        """
        if value is None:
            return ""
        match = _START_MODE_RE.fullmatch(str(value))
        keyword = match.group("kw").upper() if match else ""
        arity = _START_MODE_ARITY.get(keyword)
        if not match or arity is None:
            raise CompilationError(
                f"'{value}' is not a valid value for 'start_mode'.\n"
                f"Accepted forms are: {_START_MODE_FORMS}."
            )
        arg = (match.group("arg") or "").strip()
        if arg in ("", "''"):  # no parens, empty parens, or empty literal
            if arity == "required":
                raise CompilationError(
                    f"'start_mode' {keyword} requires an argument, e.g. {keyword}('...')."
                )
            return keyword
        if arity == "none":
            raise CompilationError(f"'start_mode' {keyword} does not take an argument.")
        return f"{keyword}({arg})"

    @available
    def partition_drift_metadata(self, drift_metadata: "agate.Table") -> DriftMetadata:
        """Split `_get_drift_metadata`'s result into the existing relation's DriftMetadata.

        `check_for_schema_drift` calls this once, right after the metadata query, and hands the
        result to `get_columns_from_dry_run` and `check_schema_drift`. Plain `@available` like the
        other drift helpers: only materializations call it, at run time.
        """
        return self._partition_drift_metadata(drift_metadata)

    @available
    def check_schema_drift(
        self,
        existing_relation: ConfluentRelation,
        temp_relation: ConfluentRelation | None,
        drift_metadata: DriftMetadata,
        expected_with: dict[str, str],
        expected_distribution: dict | None = None,
        enforce: Literal["all", "columns"] = "all",
        expected_connector: str | None = None,
        dry_run_columns: DryRunColumns | None = None,
        drift_columns: "agate.Table | None" = None,
        built_from_yml: bool = False,
    ) -> None:
        """Compare existing vs expected schema and raise CompilationError on drift.

        drift_metadata is the existing relation's DriftMetadata, from `partition_drift_metadata`
        on `_get_drift_metadata`'s result: its TABLES row, its TABLE_OPTIONS and, when the
        distribution check will run, its distribution columns.

        The columns come from exactly one of:
            dry_run_columns  — from `get_columns_from_dry_run` (SELECT models): the model's SELECT
                               (expected; the yml's columns, for a table built from yml) and the
                               existing table (existing), each dry-run. Its
                               expected map must be non-empty. They're compared as Flink types,
                               with the model's fitted to the table's by `fitted_type` (the table's
                               top-level nullability, and its string MAP keys and MULTISET elements
                               where the model's fit). get_columns_from_dry_run has already run the
                               materialized-table and metadata-lag guards on drift_metadata, which
                               pass again here.
            temp_relation    — the temp-table fallback (streaming_source, or a SELECT the dry-runs
                               can't stand in for). drift_columns, the agate.Table returned by
                               `_get_drift_columns`, holds its columns and the existing table's,
                               compared as FULL_DATA_TYPE strings. drift_columns is required
                               exactly when temp_relation is given.

        Each helper returns a list of one-line violation strings; we collect
        them all and raise a single error so the user sees every drift in one
        run rather than fixing them one at a time.

        `enforce` controls which concerns can produce violations:
            "all"     — columns + options + distribution (default).
            "columns" — only column drift raises. Used by the streaming restart path under
                        `on_schema_drift='ignore'`, where options/distribution drift is fine but
                        a column mismatch would cause Flink to reject the INSERT.

        `expected_connector` is streaming_source's mandatory `connector`
        config. The materialization renders it into the DDL's WITH clause
        (where the existing table's INFORMATION_SCHEMA options report it),
        but it lives outside the `with` config — so it's merged into the
        expected options here to participate in options drift like any
        other option. None for materializations without a connector.

        `built_from_yml` says the table was built from yml columns (a `streaming_table`, or a
        `table` with an enforced contract), so the table is compared with the yml, not the SELECT.
        On the dry-run path, `fitted_type` then lets a CHAR(n) or BINARY(n) column match the
        table's STRING or BYTES.
        """
        assert existing_relation.identifier is not None
        if (temp_relation is None) == (dry_run_columns is None):
            raise DbtRuntimeError(
                "dbt-confluent bug: check_schema_drift needs exactly one of "
                "temp_relation or dry_run_columns. Please report it at "
                "https://github.com/confluentinc/dbt-confluent/issues."
            )
        if (temp_relation is None) != (drift_columns is None):
            raise DbtRuntimeError(
                "dbt-confluent bug: check_schema_drift needs drift_columns exactly "
                "when it's given temp_relation. Please report it at "
                "https://github.com/confluentinc/dbt-confluent/issues."
            )
        if dry_run_columns is not None and not dry_run_columns.expected:
            raise DbtRuntimeError(
                "dbt-confluent bug: check_schema_drift got dry_run_columns with no "
                "expected columns; the dry-run resolver returns None, not an empty "
                "map, when it can't resolve them. Please report it at "
                "https://github.com/confluentinc/dbt-confluent/issues."
            )
        self._raise_if_materialized(existing_relation, drift_metadata.is_materialized)
        self._raise_if_existing_missing(existing_relation, drift_metadata.found)

        violations: list[str] = []
        if dry_run_columns is not None:
            # Two dry-runs: compare Flink's own types, with fitted_type taking the table's
            # top-level nullability, its string MAP keys and MULTISET elements where the model's
            # fit, and, on a table built from yml columns, its STRING or BYTES for a CHAR(n) or
            # BINARY(n) (dry_run_types).
            violations.extend(
                self._check_column_drift(
                    dry_run_columns.existing,
                    dry_run_columns.expected,
                    display=display_type,
                    fit=lambda existing, expected: fitted_type(existing, expected, built_from_yml),
                )
            )
        else:
            assert temp_relation is not None and temp_relation.identifier is not None
            assert drift_columns is not None
            existing_columns, expected_columns = self._partition_drift_columns(
                drift_columns, existing_relation.identifier, temp_relation.identifier
            )
            self._raise_if_expected_unreadable(existing_relation, expected_columns)
            self._raise_if_existing_unreadable(existing_relation, existing_columns)
            violations.extend(self._check_column_drift(existing_columns, expected_columns))
        if enforce == "all":
            expected_options = dict(expected_with)
            if expected_connector is not None:
                expected_options["connector"] = expected_connector
            violations.extend(self._check_options_drift(expected_options, drift_metadata.options))
            violations.extend(
                self._check_distribution_drift(expected_distribution, drift_metadata.distribution)
            )
        if violations:
            bullets = "\n".join(f"  - {v}" for v in violations)
            raise CompilationError(
                f"Schema drift detected for {existing_relation}:\n"
                f"{bullets}\n"
                f"Use --full-refresh to recreate the table."
            )

    @available
    def check_logic_drift(
        self,
        relation: ConfluentRelation,
        statement_name: str,
        statement_sql: str | None,
        current_sql: str,
    ) -> None:
        """Raise CompilationError if the statement doesn't run the model's current SQL.

        `statement_sql` is the SQL Confluent stores for the statement (see inspect_statement), or
        None when there was none to read, and `current_sql` the SQL the materialization would
        submit for it now. See statement_sql.same_sql for what counts as a match.
        """
        if statement_sql is None or same_sql(statement_sql, current_sql):
            return

        def shown(sql: str) -> str:
            """`sql` indented for the message, cut at 10,000 characters."""
            text = sql.strip()
            if len(text) > 10_000:
                text = f"{text[:10_000]}\n... ({len(text) - 10_000} more characters)"
            return textwrap.indent(text, "    ")

        raise CompilationError(
            f"SQL logic drift detected for {relation}: statement '{statement_name}' isn't "
            "running the model's current SQL. Only comments and whitespace are ignored when "
            "comparing.\n\n"
            f"The running statement's SQL:\n{shown(statement_sql)}\n\n"
            f"The model's current SQL, as dbt would submit it:\n{shown(current_sql)}\n\n"
            "A running statement can't be changed in place. To apply the model's SQL, run with "
            "--full-refresh. This recreates the table and its statement, and permanently deletes "
            "the table's Kafka topic and its data, so models that read from this table should be "
            "rebuilt too."
        )

    @available
    def get_columns_from_dry_run(
        self,
        relation: ConfluentRelation,
        drift_metadata: DriftMetadata,
        sql: str,
        execution_mode: str | None = None,
        compute_pool_id: str | None = None,
    ) -> DryRunColumns | None:
        """Resolve the expected and the existing table's columns with two dry-runs.

        Dry-runs `sql`, then `SELECT * FROM <relation>`, in the same mode and on the same compute
        pool, and returns both result schemas' column types, keyed by name in query order. `sql`
        is the SQL that stands for the table's columns: the model's SELECT, or, for a table built
        from yml columns, the yml's columns as `SELECT CAST(NULL AS <data_type>) AS <name>, ...`.
        `check_for_schema_drift` hands the result to `check_schema_drift`, as `dry_run_columns`,
        in place of creating and introspecting a temp table. Both sides are Flink's own types, so
        nothing has to be rendered to INFORMATION_SCHEMA spelling.

        drift_metadata is the existing relation's DriftMetadata (see `check_schema_drift`). Before
        any dry-run, it's checked the way `check_schema_drift` checks it, so a materialized table,
        or a table missing from INFORMATION_SCHEMA (metadata lag, or dropped outside dbt), gets
        its dedicated error instead of paying for two dry-runs first.

        Returns None, and logs why at debug level, when a dry-run can't stand in for the temp
        table: no result schema, or duplicate output column names. The caller then falls back
        to the temp-table check. The existing table isn't dry-run when the model's SELECT
        already can't stand in.

        relation is the model's existing relation. It also names the model in the debug lines,
        since text logs carry no node info when threads > 1.

        Plain `@available` like the other drift helpers: only materializations call it, and
        they render at run time, never at parse time.

        Raises:
            CompilationError: if drift_metadata shows the existing relation is a Flink
                materialized table.
            DbtDatabaseError: if drift_metadata has no INFORMATION_SCHEMA.TABLES row for the
                existing relation (metadata propagation lag, or the table was dropped outside
                dbt), or if a dry-run fails, for example on invalid SQL, or because the existing
                table was dropped after the metadata query. The temp-table CTAS it replaces
                failed the same way.
        """
        self._raise_if_materialized(relation, drift_metadata.is_materialized)
        self._raise_if_existing_missing(relation, drift_metadata.found)

        expected = self._dry_run_columns(
            relation,
            sql,
            "the model's columns",
            execution_mode=execution_mode,
            compute_pool_id=compute_pool_id,
        )
        if expected is None:
            return None
        existing = self._dry_run_columns(
            relation,
            f"SELECT * FROM {relation.render()}",
            "the existing table",
            execution_mode=execution_mode,
            compute_pool_id=compute_pool_id,
        )
        if existing is None:
            return None
        return DryRunColumns(existing=existing, expected=expected)

    def _dry_run_columns(
        self,
        relation: ConfluentRelation,
        sql: str,
        what: str,
        *,
        execution_mode: str | None,
        compute_pool_id: str | None,
    ) -> dict[str, ColumnTypeDefinition] | None:
        """Dry-run `sql` and return its result column types keyed by name, or None when the
        dry-run reports no result schema or a duplicate column name. `what` names the dry-run
        in the debug line logged when it's None."""
        schema = self.connections.dry_run_schema(
            sql, execution_mode=execution_mode, compute_pool_id=compute_pool_id
        )
        if schema is None or not schema.columns:
            logger.debug(
                f"Schema drift check for {relation}: the dry-run of {what} reported no result "
                f"schema; falling back to a temp table."
            )
            return None

        counts = Counter(column.name for column in schema.columns)
        duplicates = sorted(name for name, count in counts.items() if count > 1)
        if duplicates:
            logger.debug(
                f"Schema drift check for {relation}: the dry-run of {what} reported duplicate "
                f"column names {duplicates}; falling back to a temp table."
            )
            return None
        return {column.name: column.type for column in schema.columns}

    @staticmethod
    def _raise_if_materialized(
        existing_relation: ConfluentRelation, existing_is_materialized: bool
    ) -> None:
        """Raise CompilationError if the drift metadata flags the existing relation as a Flink
        materialized table."""
        # A materialized table can't be managed by the drop-and-recreate materializations at all —
        # a skip would silently leave Flink maintaining the old defining query, and a streaming
        # restart would submit an INSERT against it.
        if existing_is_materialized:
            raise CompilationError(
                f"{existing_relation} exists as a Flink materialized table, which "
                f"cannot be managed by this model's materialization. Either set "
                f"materialized='materialized_table' on the model, or run with "
                f"--full-refresh to drop it and recreate the relation (dropping a "
                f"materialized table permanently deletes the backing Kafka topic "
                f"and its data; its Schema Registry subjects are NOT deleted and "
                f"may block the recreate under the same name until removed — see "
                f"'Switching materializations' in MATERIALIZATIONS.md)."
            )

    @staticmethod
    def _raise_if_existing_missing(existing_relation: ConfluentRelation, found: bool) -> None:
        """Raise DbtDatabaseError if the drift metadata has no INFORMATION_SCHEMA.TABLES row for
        the existing relation."""
        # The drift check only runs when dbt's cache says the relation exists, so no TABLES row
        # for it means a metadata propagation lag (or the table was dropped externally mid-run).
        # Without this guard its options and distribution would read as empty and be reported as
        # drift, steering the user toward a needless --full-refresh.
        if not found:
            raise DbtDatabaseError(
                f"Drift check could not find '{existing_relation}' in "
                f"INFORMATION_SCHEMA.TABLES. This usually indicates a transient "
                f"Confluent Cloud metadata propagation lag (or the table was "
                f"dropped outside dbt during the run). Retry with `dbt retry`; "
                f"if it persists, run with `--full-refresh` or file a bug."
            )

    @staticmethod
    def _raise_if_expected_unreadable(
        existing_relation: ConfluentRelation, expected_columns: dict[str, str]
    ) -> None:
        """Raise DbtDatabaseError if `_get_drift_columns`' result has no columns for the temp
        table."""
        # An empty expected_columns means the drift-check temp table came back with zero
        # columns from INFORMATION_SCHEMA. The temp table was just created from the model's
        # column definitions / select query, so it has columns; an empty result almost always
        # means Confluent Cloud's INFORMATION_SCHEMA hasn't yet propagated the freshly-created
        # table. Surface this as a retriable database error rather than letting it cascade
        # into a false "drift detected" message.
        if not expected_columns:
            raise DbtDatabaseError(
                f"Drift check could not introspect the expected schema for "
                f"'{existing_relation}': the temp table created from the model "
                f"definition returned no columns from INFORMATION_SCHEMA. "
                f"This usually indicates a transient Confluent Cloud metadata "
                f"propagation lag. Retry with `dbt retry`; if it persists, "
                f"run with `--full-refresh` or file a bug."
            )

    @staticmethod
    def _raise_if_existing_unreadable(
        existing_relation: ConfluentRelation, existing_columns: dict[str, str]
    ) -> None:
        """Raise DbtDatabaseError if `_get_drift_columns`' result has no columns for the existing
        relation."""
        # The drift check only runs when dbt's cache says the relation exists, so zero COLUMNS
        # rows for it means a metadata propagation lag, as in _raise_if_expected_unreadable (or
        # the table was dropped externally mid-run). Without this guard the check would report
        # every model column as "column added" and steer the user toward a needless --full-refresh.
        if not existing_columns:
            raise DbtDatabaseError(
                f"Drift check could not introspect the existing schema for "
                f"'{existing_relation}': the table returned no columns from "
                f"INFORMATION_SCHEMA. This usually indicates a transient "
                f"Confluent Cloud metadata propagation lag (or the table was "
                f"dropped outside dbt during the run). Retry with `dbt retry`; "
                f"if it persists, run with `--full-refresh` or file a bug."
            )

    @staticmethod
    def _partition_drift_metadata(drift_metadata: "agate.Table") -> DriftMetadata:
        """Split `_get_drift_metadata`'s result into the existing relation's DriftMetadata.

        Distribution columns come only from the DISTRIBUTION section, ordered by
        DISTRIBUTION_ORDINAL_POSITION. A distributed table without DISTRIBUTION rows reports
        `columns=[]`: either it has no distribution columns (a keyless table's default
        `DISTRIBUTED INTO n BUCKETS`), or the macro didn't read them because the distribution
        check won't run.
        """
        found = False
        existing_options: dict[str, str] = {}
        is_distributed = False
        is_materialized = False
        buckets: int | None = None
        positions: list[tuple[int, str]] = []

        for row in drift_metadata:
            section = row["section"]
            if section == "TABLES":
                found = True
                if str(row["is_materialized"]).upper() == "YES":
                    is_materialized = True
                if str(row["is_distributed"]).upper() == "YES":
                    is_distributed = True
                    buckets = row["dist_buckets"]
            elif section == "TABLE_OPTIONS":
                existing_options[row["option_key"]] = row["option_value"]
            elif section == "DISTRIBUTION":
                positions.append((row["dist_position"], row["col_name"]))

        existing_distribution: dict | None = None
        if is_distributed:
            existing_distribution = {
                "buckets": buckets,
                "columns": [col for _, col in sorted(positions)],
            }
        return DriftMetadata(
            found=found,
            is_materialized=is_materialized,
            options=existing_options,
            distribution=existing_distribution,
        )

    @staticmethod
    def _partition_drift_columns(
        drift_columns: "agate.Table",
        existing_identifier: str,
        temp_identifier: str,
    ) -> tuple[dict[str, str], dict[str, str]]:
        """Split `_get_drift_columns`' result into {column_name: data_type} maps for the existing
        table and the temp table, in that order."""
        columns_by_table: dict[str, dict[str, str]] = {
            existing_identifier: {},
            temp_identifier: {},
        }
        for row in drift_columns:
            # Defensive: _get_drift_columns filters TABLE_NAME to existing/temp,
            # so a None target shouldn't happen — but skip rather than crash if
            # INFORMATION_SCHEMA ever returns an unexpected row.
            target = columns_by_table.get(row["table_name"])
            if target is None:
                logger.warning(
                    f"Got empty table during drift check for columns in {row['table_name']}. "
                    "Columns drift detection skipped, this is probably a bug."
                )
                continue
            target[row["col_name"]] = row["data_type"]
        return columns_by_table[existing_identifier], columns_by_table[temp_identifier]

    @staticmethod
    def _check_column_drift(
        existing_map: dict[str, _T],
        expected_map: dict[str, _T],
        display: Callable[[_T], str] = str,
        fit: Callable[[_T, _T], _T] | None = None,
    ) -> list[str]:
        """Return one violation string per added/removed/type-changed column.

        Both maps hold the same kind of type value, shown in messages with `display`. A column both
        have has changed type if the expected value isn't equal to the existing one. If `fit` is
        given, the expected value is `fit(existing, expected)` instead: the expected value with any
        difference the check allows taken from the existing one, which the message then shows. On
        the temp-table path the values are FULL_DATA_TYPE strings from INFORMATION_SCHEMA.COLUMNS,
        compared as they are. On the dry-run path they're the two dry-runs' types, fitted with
        `fitted_type` and shown with `display_type`. Sorted output keeps error messages stable
        across runs.
        """
        violations: list[str] = []
        existing_names = set(existing_map)
        expected_names = set(expected_map)
        for added in sorted(expected_names - existing_names):
            violations.append(f"column added: '{added}'")
        for removed in sorted(existing_names - expected_names):
            violations.append(f"column removed: '{removed}'")
        for col in sorted(existing_names & expected_names):
            existing = existing_map[col]
            expected = expected_map[col] if fit is None else fit(existing, expected_map[col])
            if expected != existing:
                violations.append(
                    f"column type: '{col}' "
                    f"existing='{display(existing)}', "
                    f"expected='{display(expected)}'"
                )
        return violations

    @staticmethod
    def _check_options_drift(
        expected_with: dict[str, str],
        existing_options: dict[str, str],
    ) -> list[str]:
        """Return one violation per WITH option whose value has drifted.

        Coerces the expected value to str before comparing — `INFORMATION_SCHEMA`
        always returns option values as strings, so an `int 1` in the model
        config matches the existing `'1'`. Values are compared by meaning, not as
        strings (`option_values_match`), since Flink doesn't always report a value
        the way the model wrote it.
        """
        violations: list[str] = []
        for key, value in expected_with.items():
            existing_value = existing_options.get(key)
            if existing_value is None or not option_values_match(str(value), existing_value):
                shown = existing_value if existing_value is not None else "<not set>"
                violations.append(f"option: '{key}' existing='{shown}', expected='{str(value)}'")
        return violations

    @staticmethod
    def _check_distribution_drift(
        expected: dict | None,
        existing: dict | None,
    ) -> list[str]:
        """Return violations for `distributed_by` mismatches.

        Confluent assigns a default distribution to every Kafka-backed table
        (typically derived from the primary key), and INFORMATION_SCHEMA does
        not distinguish user-specified from auto-assigned distribution. We
        therefore mirror the WITH-options check: only verify what the user
        explicitly requested via `config(distributed_by=...)`. Detects column
        and bucket-count mismatches when set; cannot detect removal because
        the auto-assigned default would falsely trigger every run.
        """
        if expected is None:
            return []
        if existing is None:
            return [f"distribution: existing=<none>, expected={expected}"]
        violations: list[str] = []
        expected_cols = list(expected["columns"])
        if existing["columns"] != expected_cols:
            violations.append(
                f"distribution columns: existing={existing['columns']}, expected={expected_cols}"
            )
        expected_buckets = expected.get("buckets")
        if expected_buckets is not None and existing["buckets"] != expected_buckets:
            violations.append(
                f"distribution buckets: existing={existing['buckets']}, expected={expected_buckets}"
            )
        return violations

    def run_sql_for_tests(self, sql, fetch, conn):
        cursor = conn.handle.cursor(mode=conn.credentials.execution_mode)
        try:
            cursor.execute(sql)
            if hasattr(conn.handle, "commit"):
                conn.handle.commit()
            if fetch == "one":
                return fetch_from_cursor(cursor, limit=1)
            elif fetch == "all":
                return fetch_from_cursor(cursor)
            else:
                return
        except BaseException as e:
            if conn.handle and not getattr(conn.handle, "closed", True):
                conn.handle.rollback()
            logger.exception(sql)
            raise e
        finally:
            conn.transaction_open = False
            cursor.close()
