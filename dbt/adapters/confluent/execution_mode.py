"""Which execution mode a model's SELECT runs in, by materialization."""

from confluent_sql.execution_mode import ExecutionMode

# The mode each materialization evaluates its SELECT in: `table` creates its CTAS in
# `snapshot_ddl` (table.sql), so its SELECT is a snapshot query; `streaming_table` runs its
# INSERT in `streaming_query`, and `materialized_table` creates its table in `streaming_ddl`
# (so its SELECT is a streaming query).
_SELECT_MODES: dict[str, str] = {
    "table": "snapshot",
    "streaming_table": "streaming_query",
    "materialized_table": "streaming_query",
}


def select_query_execution_mode(
    materialized: str | None, execution_mode: str | None
) -> str | None:
    """The execution mode the SELECT of a model of this `materialized` runs in.

    A `table`, `streaming_table` or `materialized_table` model's materialization decides, and
    its `execution_mode` config doesn't apply. Any other materialization keeps `execution_mode`
    (the model's config, or None for the profile's), as it was given.
    """
    return _SELECT_MODES.get(materialized or "", execution_mode)


def query_execution_mode(mode: ExecutionMode | str) -> str:
    """`mode` as the execution mode of a SELECT: a DDL mode maps to its query mode, since a
    SELECT can't run in a DDL mode."""
    resolved = ExecutionMode(mode)
    if resolved.is_snapshot:
        return ExecutionMode.SNAPSHOT.value
    return ExecutionMode.STREAMING_QUERY.value
