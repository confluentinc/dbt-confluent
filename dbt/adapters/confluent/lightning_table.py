"""Lightning tables (RTCE): config validation, and reconciling a model's declared
`lightning_table` config against Confluent Cloud's live state.

A lightning table is enabled on the Kafka topic behind a model, and its only mutable field is a
human-readable description. So, unlike `tableflow`, there's nothing to diff beyond that one
string, and unlike `tableflow` the config is validated *before any DDL* (see
`validate_lightning_table_name` / `LightningTableDesiredState.from_spec`): a name or description
the API will reject should fail before a table is created under that name, not after.

Mirrors `tableflow.py` for error handling and for the shared "already exists" retry loop
(`control_plane.retry_enable_while_exists`).
"""

import json
import re
from dataclasses import dataclass
from typing import NoReturn

from confluent_sql import Connection, InterfaceError, RtcePhase, RtceTopic
from confluent_sql import Error as ConfluentSqlError
from confluent_sql.exceptions import (
    ProgrammingError,
    RtceTopicAlreadyExistsError,
    RtceTopicNotFoundError,
)
from confluent_sql.rtce import MAX_DESCRIPTION_LENGTH, validate_description, validate_table_name
from dbt_common.exceptions import CompilationError, DbtDatabaseError
from dbt_common.ui import warning_tag

from dbt.adapters.base import BaseRelation
from dbt.adapters.confluent.control_plane import (
    CREATE_ALREADY_EXISTS_TIMEOUT_SECS,
    retry_enable_while_exists,
)
from dbt.adapters.confluent.utils import require_positive_feature_config
from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("Confluent")

# The only key a `lightning_table` mapping accepts. Checked explicitly so a misspelled key is
# rejected rather than silently ignored.
_LIGHTNING_TABLE_CONFIG_KEYS = frozenset({"description"})


@dataclass(frozen=True)
class LightningTableDesiredState:
    """The parsed, validated form of a model's `lightning_table` config: the description the
    lightning table should carry."""

    description: str

    @classmethod
    def from_spec(
        cls, config: object, model_description: str | None
    ) -> "LightningTableDesiredState":
        """Validate `config` (`True`, or a mapping whose only key is `description`) and resolve
        the description: an explicit `description` wins, else the model's dbt `description`.

        Raises `CompilationError` on anything malformed. The description is never truncated, but
        leading and trailing whitespace is trimmed, once, here: a YAML block scalar (`>` or `|`)
        ends in a newline, and the server may normalize that away, which would otherwise make the
        live description differ from the desired one and cause an update on every run. The blank
        and length checks, the comparison with the live description and the request all see the
        trimmed text. A missing or whitespace-only description is rejected, which the driver's own
        length check doesn't do.
        """
        require_positive_feature_config("lightning_table", config)
        if config is True:
            description = None
        elif isinstance(config, dict):
            unknown = set(config) - _LIGHTNING_TABLE_CONFIG_KEYS
            if unknown:
                raise CompilationError(
                    f"'lightning_table' has unknown key(s): {', '.join(sorted(unknown))}. "
                    f"Allowed keys: {', '.join(sorted(_LIGHTNING_TABLE_CONFIG_KEYS))}."
                )
            description = config.get("description")
        else:
            raise CompilationError(
                "'lightning_table' config must be true or a mapping "
                f"(allowed keys: {', '.join(sorted(_LIGHTNING_TABLE_CONFIG_KEYS))}); "
                f"got {config!r}."
            )
        explicit = description is not None
        if not explicit:
            description = model_description
        fix = (
            "Add a `description` to the model, or set `lightning_table.description`, of at most "
            f"{MAX_DESCRIPTION_LENGTH} characters."
        )
        if isinstance(description, str):
            description = description.strip()
            if not description and explicit:
                raise CompilationError(
                    "'lightning_table.description' is blank (empty or only whitespace). An "
                    "explicit description is never replaced by the model's: give it text, or "
                    "remove it to use the model's `description`."
                )
            if not description and model_description:
                # A model with no description is "" in dbt, not blank text: that gets the generic
                # message below. This is a description that exists but is only whitespace.
                raise CompilationError(
                    "The model's `description` is blank (only whitespace), so there is no "
                    "description for the lightning table. Give the model a description, or set "
                    f"`lightning_table.description` (at most {MAX_DESCRIPTION_LENGTH} characters)."
                )
        if not isinstance(description, str) or not description:
            raise CompilationError(f"A lightning table needs a non-blank description. {fix}")
        try:
            validate_description(description)
        except InterfaceError as e:
            raise CompilationError(
                f"Invalid lightning table description ({len(description)} characters): {e} {fix}"
            ) from e
        return cls(description=description)


def validate_lightning_table_name(identifier: str | None) -> None:
    """Raise `CompilationError` if `identifier` isn't a name the lightning table API accepts
    (`[a-zA-Z][a-zA-Z0-9_]*`, narrower than a Kafka topic name).

    `get_custom_alias.sql` already turns `name_prefix` hyphens into underscores, so a prefixed
    name is normally fine; otherwise set the model's `alias`.
    """
    if identifier is None:
        raise CompilationError("`lightning_table` requires a relation with an identifier.")
    try:
        validate_table_name(identifier)
    except InterfaceError as e:
        raise CompilationError(
            f"`lightning_table` can't be used on '{identifier}': a lightning table's name must "
            f"start with a letter and contain only letters, digits and underscores. Set the "
            f"model's `alias` to a name that does."
        ) from e


def reconcile_lightning_table_config(
    handle: Connection,
    relation: BaseRelation,
    config: object,
    model_description: str | None,
) -> None:
    """Ensure `relation`'s backing Kafka topic reflects `config(lightning_table=...)`.

    Shape::

        lightning_table=true                                  # description := model description
        lightning_table={'description': 'Orders, lookups'}    # explicit override

    No-op (no API calls at all) if `config` is unset. dbt can only turn a lightning table on, so
    `false` (reserved for turning it off later) and `{}` are errors. Removing the config never
    disables an existing lightning table, same rule as `tableflow`. Otherwise, on every run:

    - Not enabled -> enable it, warning if it is DEGRADED once the enable settles (it exists
      and is queryable). Fails the run if it ends FAILED, or isn't queryable within the
      driver's timeout.
    - Enabled, description differs -> update it (the only mutable field), warning if it is
      DEGRADED once the update settles. Fails the run if it is FAILED: the driver raises,
      and a change we can't confirm was applied isn't reported as success.
    - Enabled, description matches -> nothing to do, except that a FAILED or DEGRADED phase
      is logged as a warning (`warn_lightning_table_unhealthy`), never a failure: we changed
      nothing, so the table's health isn't this run's to fail on.

    Calls the driver's `Connection` directly (no SQL statement, no cursor), bypassing
    `exception_handler`'s usual wrapping, so errors are wrapped here instead.
    """
    if config is None:
        return
    desired = LightningTableDesiredState.from_spec(config, model_description)
    existing = probe_lightning_table_state(handle, relation)
    if existing is None:
        create_lightning_table(handle, relation, desired)
    elif existing.spec.description != desired.description:
        update_lightning_table(handle, relation, desired)
    elif existing.phase in (RtcePhase.FAILED, RtcePhase.DEGRADED):
        warn_lightning_table_unhealthy(relation, existing)


def require_lightning_table_scope(handle: Connection) -> None:
    """Raise if `handle`'s cloud and region can't be determined, before any DDL.

    Only the driver's `enable` needs them; `get`/`disable` don't. Without this check, a
    `--full-refresh` on a profile whose scope can't be resolved (a nonstandard `endpoint`, no
    `cloud_provider`/`cloud_region`, nothing to infer them from) would disable the existing
    lightning table and drop and recreate the table before `enable` failed. `cloud_scope()` makes
    no request, and uses exactly what `enable` will, inferred values included.
    """
    try:
        handle.get_rtce_api().cloud_scope()
    except ProgrammingError as e:
        reraise_lightning_table_auth_error(e)


def warn_lightning_table_unhealthy(relation: BaseRelation, existing: RtceTopic) -> None:
    """Warn, without failing the run, that a lightning table is FAILED/DEGRADED."""
    detail = existing.status.error_message or "no error message available"
    if existing.phase is RtcePhase.DEGRADED:
        message = (
            f"Lightning table for {relation} is DEGRADED (still queryable, but updates may be "
            f"delayed): {detail}."
        )
    else:
        message = f"Lightning table for {relation} has FAILED: {detail}."
    if existing.status.resolution:
        message += f" Suggested resolution: {existing.status.resolution}"
    logger.warning(warning_tag(message))


def probe_lightning_table_state(handle: Connection, relation: BaseRelation) -> RtceTopic | None:
    """GET `relation`'s live lightning table state, or None if not enabled."""
    assert relation.identifier is not None
    try:
        return handle.get_rtce_api().get(relation.identifier)
    except RtceTopicNotFoundError:
        return None
    except ProgrammingError as e:
        reraise_lightning_table_auth_error(e)
    except ConfluentSqlError as e:
        raise DbtDatabaseError(f"Error checking lightning table state for {relation}: {e}") from e


def disable_lightning_table(handle: Connection, relation: BaseRelation) -> None:
    """Disable the lightning table on `relation`, tolerating a narrow "already gone" race."""
    assert relation.identifier is not None
    try:
        handle.get_rtce_api().disable(relation.identifier)
    except RtceTopicNotFoundError:
        return  # Narrow race: already gone.
    except ProgrammingError as e:
        reraise_lightning_table_auth_error(e)
    except ConfluentSqlError as e:
        raise DbtDatabaseError(f"Error disabling lightning table for {relation}: {e}") from e


def create_lightning_table(
    handle: Connection, relation: BaseRelation, desired: LightningTableDesiredState
) -> None:
    """Enable a lightning table on `relation` with `desired`, warning if it is DEGRADED after.

    The driver waits until the table is queryable, which includes DEGRADED (a property of the
    data feed: the table exists and can be queried), and raises on FAILED.
    """
    assert relation.identifier is not None
    table_name = relation.identifier
    # Blocks (by default) until queryable, up to 300s -- worth logging at info, not debug.
    logger.info(f"Enabling lightning table for {relation} -- this can take a few minutes.")

    def enable() -> RtceTopic:
        return handle.get_rtce_api().enable(table_name, description=desired.description)

    def describe_current() -> str:
        try:
            topic = handle.get_rtce_api().get(table_name)
            return json.dumps(
                {"phase": topic.phase.name, "status": topic.status.raw, "spec": topic.spec.raw}
            )
        except RtceTopicNotFoundError:
            return "GET found no lightning table (404)"
        except ConfluentSqlError as e:
            return f"GET failed: {e}"

    try:
        enabled = retry_enable_while_exists(
            enable, RtceTopicAlreadyExistsError, describe_current, "Lightning table", relation
        )
    except RtceTopicAlreadyExistsError as e:
        raise DbtDatabaseError(
            f"Error enabling lightning table for {relation}: the server still reports it as "
            f"enabled after {CREATE_ALREADY_EXISTS_TIMEOUT_SECS}s. Either a previous lightning "
            f"table teardown for this topic hasn't finished server-side, or something else is "
            f"enabling it concurrently. Re-run this model; if it keeps failing, look for "
            f"concurrent changes."
        ) from e
    except ProgrammingError as e:
        reraise_lightning_table_auth_error(e)
    except ConfluentSqlError as e:
        raise DbtDatabaseError(f"Error enabling lightning table for {relation}: {e}") from e
    if enabled.phase is RtcePhase.DEGRADED:
        warn_lightning_table_unhealthy(relation, enabled)


def update_lightning_table(
    handle: Connection, relation: BaseRelation, desired: LightningTableDesiredState
) -> None:
    """Update the description of `relation`'s lightning table, warning if it is DEGRADED after.

    The driver waits until the table is queryable, which includes DEGRADED (a property of the
    data feed, which a description change can't fix), and raises on FAILED.
    """
    assert relation.identifier is not None
    logger.info(
        f"Updating lightning table description for {relation} -- this can take a few minutes."
    )
    try:
        updated = handle.get_rtce_api().update(
            relation.identifier, description=desired.description
        )
    except RtceTopicNotFoundError as e:
        # Disabled between our GET and this call. Returning success would report a model whose
        # lightning table config was never applied, so fail and let the user sort it out.
        raise DbtDatabaseError(
            f"Error updating lightning table for {relation}: it was disabled between checking "
            f"its state and updating it, so something else is changing this topic "
            f"concurrently. Resolve the concurrent change, then re-run this model."
        ) from e
    except ProgrammingError as e:
        reraise_lightning_table_auth_error(e)
    except ConfluentSqlError as e:
        raise DbtDatabaseError(f"Error updating lightning table for {relation}: {e}") from e
    if updated.phase is RtcePhase.DEGRADED:
        warn_lightning_table_unhealthy(relation, updated)


def reraise_lightning_table_auth_error(e: ProgrammingError) -> NoReturn:
    """Translate the two driver `ProgrammingError`s a profile can fix into guidance naming the
    actual profile fields; anything else re-raises unchanged (`ProgrammingError` covers more than
    these, and mislabeling an unrelated one would mislead).

    - No usable credential ("... require(s) a global API key or a ... pair ...").
    - Cloud and region undeterminable ("... scoped to a cloud and region ...").
    """
    text = str(e)
    if re.search(r"\brequires? a global API key\b", text):
        raise DbtDatabaseError(
            "Lightning tables need a credential they can use. Set `auth: oauth`, or add "
            "`global_api_key`/`global_api_secret` or `cloud_api_key`/`cloud_api_secret` to "
            "your profile -- see "
            "README.md#fine-grained-credentials."
        ) from e
    if "scoped to a cloud and region" in text:
        raise DbtDatabaseError(
            "Lightning tables are scoped to a cloud and region, which can't be determined from "
            "this profile. Set `cloud_provider` and `cloud_region` in your profile (a "
            "private-networking `endpoint` can't be parsed for them)."
        ) from e
    raise e
