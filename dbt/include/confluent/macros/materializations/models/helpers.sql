{% macro validate_materialization_config() %}
  {# Raise a clear compile error early if a dbt-confluent config key is set on
     a materialization that doesn't consume it (e.g. `statement_properties` on
     `table`), instead of silently no-op'ing it. Only ever probes the closed
     set of keys dbt-confluent itself defines (adapter.all_confluent_config_keys()),
     so a user's own custom config -- read by their own hooks/macros -- is
     never inspected, regardless of key name.
     Call this once at the top of each materialization, before other config
     reads, so a mistake here is the first thing a user sees. #}
  {% set observed_config = {} %}
  {% for key in adapter.all_confluent_config_keys() %}
    {% set value = config.get(key) %}
    {% if value is not none %}
      {% do observed_config.update({key: value}) %}
    {% endif %}
  {% endfor %}
  {% set materialized = config.get('materialized') %}
  {% do adapter.validate_materialization_config(materialized, observed_config) %}
  {#- Before any DDL, so a config the API or the parser would reject can't leave a table behind
      (or, on --full-refresh, replace one) before the run fails. Both features get the profile
      checks (credentials, database and schema) and their full config validation, a pure
      function of the config: `tableflow` is parsed into the driver's types, and `lightning_table`
      is validated including the table name and description. ensure_tableflow_config, which runs
      last, after the table exists, parses it again to apply it.
      Each is checked only on a materialization that consumes it: on any other, the key got
      past the check above only via ignore_unsupported_config, so it is the user's own. -#}
  {% if execute and config.get('tableflow') is not none and adapter.materialization_consumes(materialized, 'tableflow') %}
    {% do adapter.require_positive_feature_config('tableflow', config.get('tableflow')) %}
    {% do adapter.require_tableflow_credentials() %}
    {% do adapter.require_profile_relation('tableflow', this.database, this.schema) %}
    {% do adapter.validate_tableflow_config(config.get('tableflow')) %}
  {% endif %}
  {% if execute and config.get('lightning_table') is not none and adapter.materialization_consumes(materialized, 'lightning_table') %}
    {% do adapter.require_positive_feature_config('lightning_table', config.get('lightning_table')) %}
    {% do adapter.require_lightning_table_credentials() %}
    {% do adapter.require_lightning_table_scope() %}
    {% do adapter.require_profile_relation('lightning_table', this.database, this.schema) %}
    {% do adapter.validate_lightning_table_config(this.identifier, config.get('lightning_table'), model.description) %}
  {% endif %}
{% endmacro %}


{% macro get_distributed_by_clause() %}
  {# Render `DISTRIBUTED BY HASH(col1, ...) [INTO N BUCKETS]` from the
     `distributed_by` config, or nothing if the config is unset.
     Flink only supports the HASH strategy today.
     The materialization is responsible for calling
     `adapter.validate_distributed_by_config` once before render — we trust the
     config here. #}
  {%- set dist = config.get('distributed_by') -%}
  {%- if dist is not none -%}
    {%- set columns = dist.get('columns') -%}
    {%- set buckets = dist.get('buckets') -%}
    DISTRIBUTED BY HASH({% for col in columns %}{{ adapter.quote(col) }}{%- if not loop.last %}, {% endif -%}{% endfor %})
    {%- if buckets %} INTO {{ buckets }} BUCKETS{% endif -%}
  {%- endif -%}
{% endmacro %}

{% macro render_contract_columns_and_reproject_sql(sql) %}
  {# When the model has an enforced contract, returns
       {'ddl': <column-definition + constraints block DDL text>,
        'sql': sql, re-projected to select columns in schema.yml's declared
               order>}
     — or {'ddl': '', 'sql': sql} unchanged if the contract isn't enforced.

     Flink binds a `CREATE ... (<column definitions>) AS <select>`
     positionally, so the select's column order must match the *declared*
     column-definition order, not just its names/types — which is all
     get_assert_columns_equivalent checks. get_select_subquery (dbt-core)
     re-projects the select to the declared order to guarantee that.

     Shared by `table` (relations/table/create.sql) and `materialized_table`
     so they can't silently drift apart again — materialized_table's own
     copy of this logic once omitted the get_select_subquery call (see PR
     #84 review). #}
  {%- set contract_config = config.get('contract') -%}
  {%- if not contract_config.enforced -%}
    {{ return({'ddl': '', 'sql': sql}) }}
  {%- endif -%}
  {%- set ddl -%}
    {{ get_assert_columns_equivalent(sql) }}
    {{ get_table_columns_and_constraints() }}
  {%- endset -%}
  {{ return({'ddl': ddl, 'sql': get_select_subquery(sql)}) }}
{% endmacro %}


{% macro render_with_options(with_options) %}
  {#- Render a Flink `WITH ( 'k' = 'v', ... )` clause from a dict, escaping
     single quotes in keys and values. Renders nothing when with_options is
     empty. Shared by every materialization that accepts config(with={...}). -#}
{%- if with_options -%}
WITH (
{%- for key, value in with_options.items() %}
      '{{ adapter.escape_string_literal(key) }}' = '{{ adapter.escape_string_literal(value) }}'{{ "," if not loop.last }}
{%- endfor %}
    )
{%- endif -%}
{% endmacro %}


{% macro delete_statement_if_exists(statement_name, expect_exists=true) %}
  {# Delete an existing Flink statement by name so we can re-create it.
     No-op if the statement doesn't exist (confluent-sql handles 404).
     expect_exists: see adapter.delete_statement — controls whether a 403
     (treated as "missing statement" under pool-scoped roles) emits a loud
     warning or just a debug log. #}
  {% if execute %}
    {% do adapter.delete_statement(statement_name, expect_exists=expect_exists) %}
  {% endif %}
{% endmacro %}


{% macro ensure_tableflow_config(relation) %}
  {# Ensure `relation`'s backing Kafka topic reflects config(tableflow={...}):
     enable it if not already enabled, or warn (v1 does no diffing -- see
     #101) if it's already enabled. No-op if `tableflow` is unset -- that
     decision lives entirely in adapter.ensure_tableflow_config (the config was
     already validated before any DDL, by validate_materialization_config); this
     macro's only job is the `execute` guard, same as every other side-effecting
     call here. Call this on
     every run, regardless of whether the relation was just created,
     already existed, or is being restarted -- it doesn't matter which. #}
  {% if execute %}
    {% do adapter.ensure_tableflow_config(relation, config.get('tableflow')) %}
  {% endif %}
{% endmacro %}


{% macro ensure_lightning_table_config(relation) %}
  {# Ensure `relation`'s backing Kafka topic reflects
     config(lightning_table=...): enable it if absent, update its description
     if that differs. No-op if `lightning_table` is unset. The config was
     already validated before any DDL (validate_materialization_config); like
     ensure_tableflow_config, call this on every run. #}
  {% if execute %}
    {% do adapter.ensure_lightning_table_config(relation, config.get('lightning_table'), model.description) %}
  {% endif %}
{% endmacro %}


{% macro disable_old_enablements_before_drop(relation) %}
  {# Before dropping `relation` for a --full-refresh: if the model's
     *current* config sets `tableflow` and/or `lightning_table`, check whether
     that feature is already enabled on the relation about to be dropped, and
     disable it first so the drop doesn't race an active materialization
     (confluent_sql's own recommendation) -- clearing the way for the upcoming
     recreate to enable a fresh one from a clean slate.

     Deliberately gated on the current config, per feature, not on live state
     alone: checking live state for every drop (including drops on models that
     have never configured the feature) would require every profile to supply
     capable credentials just to run --full-refresh at all. If the *new* model
     doesn't configure a feature, we don't touch it here -- an old,
     no-longer-configured Tableflow topic or lightning table on the relation
     being dropped is left as-is (same "we only ever touch what's configured"
     rule `ensure_tableflow_config` and `ensure_lightning_table_config`
     follow) and may end up racing the drop; see "Turning Tableflow off" and
     "Turning a lightning table off" in MATERIALIZATIONS.md. #}
  {% if execute and config.get('tableflow') is not none %}
    {% do adapter.disable_tableflow_if_enabled(relation) %}
  {% endif %}
  {% if execute and config.get('lightning_table') is not none %}
    {% do adapter.disable_lightning_table_if_enabled(relation) %}
  {% endif %}
{% endmacro %}


{% macro decide_action(existing_relation, has_select_query=true, recoverable=false, current_sql=none) %}
  {# Decide what to do for an existing-relation materialization, perform the
     side effects that decision implies, and return the action so the caller
     can skip its own DDL/INSERT blocks. Returns one of:
       'create'  — build from scratch. `_prepare_create` has already dropped
                   the existing relation (on --full-refresh) or cleared
                   orphaned statements (fresh build); the caller just creates.
       'restart' — the table is intact and matches; only the long-running
                   statement is missing or terminal. `_prepare_restart` has
                   re-verified the columns and deleted the dead statement; the
                   caller skips its DDL and re-submits the statement.
       'skip'    — relation exists, schema matches, statement is healthy.

     `recoverable` opts a materialization into the 'restart' branch. Only
     `streaming_table` is recoverable today; other materializations either
     don't have a long-running statement to restart (`table`, `view`) or
     can't be safely restarted without dropping the table (`streaming_source`).
     `recoverable` also opts into the SQL logic check: the statement is looked up
     once, here, and `_enforce_schema_drift` compares a healthy statement's SQL
     with current_sql, the SQL the caller would submit for it on this run.

     has_select_query: true if the model SQL is a SELECT (table,
     streaming_table), false if it's column definitions (streaming_source). #}
  {% set inspected = none %}
  {% if recoverable and existing_relation and not should_full_refresh() %}
    {% set inspected = adapter.inspect_statement(get_statement_name()) %}
  {% endif %}
  {% set action = _classify_action(existing_relation, inspected) %}
  {% if action == 'create' %}
    {{ _prepare_create(existing_relation) }}
  {% elif action == 'restart' %}
    {{ _prepare_restart(existing_relation, has_select_query) }}
  {% else %}
    {{ _prepare_skip(existing_relation, has_select_query, inspected, current_sql) }}
  {% endif %}
  {{ return(action) }}
{% endmacro %}


{% macro _classify_action(existing_relation, inspected) %}
  {# Pure decision: return the action from state already read, no mutations.
     inspected is decide_action's inspect_statement result, or none when the
     materialization isn't recoverable. The on_schema_drift config does not
     affect the action — it only changes which drift the _prepare_* steps
     enforce — so it is validated there, not here. #}
  {% if not existing_relation %}
    {{ return('create') }}
  {% endif %}
  {% if should_full_refresh() %}
    {{ return('create') }}
  {% endif %}
  {% if inspected and inspected.needs_restart %}
    {{ return('restart') }}
  {% endif %}
  {{ return('skip') }}
{% endmacro %}


{% macro _prepare_create(existing_relation) %}
  {# Side effects for the 'create' action. #}
  {% if existing_relation %}
    {# --full-refresh: drop the existing statements and the relation so the
       caller can recreate from scratch. #}
    {{ delete_statement_if_exists(get_statement_name()) }}
    {{ delete_statement_if_exists(get_statement_name('-ddl')) }}
    {{ disable_old_enablements_before_drop(existing_relation) }}
    {{ drop_relation_if_exists(existing_relation) }}
  {% else %}
    {# Fresh build, but orphaned Flink statements may linger if the table was
       dropped without deleting its statements (e.g. external cleanup). Delete
       them so the materialization can create fresh ones. We don't expect them
       in the common case (first-time run), so suppress the loud warning the
       adapter would otherwise emit for a pool-scoped 403. #}
    {{ delete_statement_if_exists(get_statement_name(), expect_exists=false) }}
    {{ delete_statement_if_exists(get_statement_name('-ddl'), expect_exists=false) }}
  {% endif %}
{% endmacro %}


{% macro _prepare_restart(existing_relation, has_select_query) %}
  {# Side effects for the 'restart' action: re-verify the schema, then delete the dead statement
     so the caller can re-submit it. Re-submitting INSERT against the existing table is only safe
     if the columns still match: the INSERT names the yml columns, so Flink rejects a column the
     table lacks, and fills a table column the model no longer selects with NULL, without an
     error. So we enforce a columns check even under on_schema_drift='ignore'.

     The restart path deliberately runs no SQL logic check: a dead statement, terminal or
     missing, is re-submitted with the model's current SQL. Fixing a FAILED statement's SQL, or
     stopping a statement to change it, must still recover without --full-refresh, and deleting
     the statement would get around a check here anyway. The re-submitted INSERT has no starting
     offset (existing behavior), so it re-reads its sources from the earliest offset, unless a
     source sets scan.startup.mode. #}
  {{ _enforce_schema_drift(existing_relation, has_select_query, restart=true) }}
  {{ log("Statement for " ~ existing_relation ~ " is missing or in a terminal phase. Re-submitting (no full refresh required).", info=True) }}
  {# expect_exists=false: decide_action already inspected this statement (and
     warned if a pool-scoped 403 surfaced there), so a 403 on this delete is a
     duplicate — suppress its loud warning. A terminal statement still exists and
     deletes normally. #}
  {{ delete_statement_if_exists(get_statement_name(), expect_exists=false) }}
{% endmacro %}


{% macro _prepare_skip(existing_relation, has_select_query, inspected=none, current_sql=none) %}
  {# Side effects for the 'skip' action: enforce schema drift (and, given the
     inspected statement and the current SQL, SQL logic drift), then log. #}
  {{ _enforce_schema_drift(existing_relation, has_select_query, restart=false, inspected=inspected, current_sql=current_sql) }}
  {{ log("Relation " ~ existing_relation ~ " already exists. Skipping. Use --full-refresh to recreate.", info=True) }}
{% endmacro %}


{% macro _enforce_schema_drift(existing_relation, has_select_query, restart, inspected=none, current_sql=none) %}
  {# Run the drift check appropriate to the on_schema_drift config:
       'fail'   — full check (columns + options + distribution); raises on any drift. Then,
                  given the inspected statement and the current SQL (the skip path of a
                  recoverable materialization), the SQL logic check: raises if the statement
                  isn't running current_sql. Schema first, so a column change (which changes the
                  SQL too) keeps its more specific error. Not in --empty or --sample runs: they
                  rewrite each ref()/source() in the compiled SQL, so it can't be compared.
                  A skipped model also gets dbt's contract check (the build path runs its own),
                  after the schema check and before the logic check.
       'ignore' — no check, except the restart path still needs a columns-only check (benign
                  options/distribution drift is fine, but a column mismatch would make the
                  re-submitted INSERT fail at Flink, or write NULL into a table column the model
                  no longer selects). No logic check, and no contract check on a skipped
                  model: a healthy skip enforces nothing under 'ignore', so a SELECT that has
                  diverged from the yml is tolerated.
     Validated here, the single place on_schema_drift is consumed. #}
  {% set on_schema_drift = config.get('on_schema_drift', 'fail') %}
  {% if on_schema_drift == 'fail' %}
    {{ check_for_schema_drift(existing_relation, has_select_query) }}
    {% if not restart %}
      {{ _assert_select_matches_contract(has_select_query) }}
    {% endif %}
    {% if inspected and current_sql is not none and not flags.EMPTY and not invocation_args_dict.get('sample') %}
      {% do adapter.check_logic_drift(existing_relation, get_statement_name(), inspected.sql, current_sql) %}
    {% endif %}
  {% elif on_schema_drift == 'ignore' %}
    {% if restart %}
      {{ check_for_schema_drift(existing_relation, has_select_query, enforce='columns') }}
    {% endif %}
  {% else %}
    {% set msg = "Invalid value for on_schema_drift ('%s'). Expected 'ignore' or 'fail'." % on_schema_drift %}
    {% do exceptions.raise_compiler_error(msg) %}
  {% endif %}
{% endmacro %}


{% macro _assert_select_matches_contract(has_select_query) %}
  {# dbt's contract check, for a model that is being skipped. A model that is built runs it in its
     own DDL (see render_contract_columns_and_reproject_sql, and streaming_table.sql, which also
     runs it on 'restart'). A skipped one builds nothing, and the drift check compares the table
     with the yml, not the SELECT, so without this a SELECT that no longer returns the yml's
     columns would pass unnoticed. Only a model built from yml columns has a contract to check;
     any other model's SELECT is what the drift check compares. Not run under
     on_schema_drift='ignore', which enforces nothing on a healthy skip. #}
  {% if has_select_query
        and (config.get('materialized') == 'streaming_table' or config.get('contract').enforced) %}
    {% do get_assert_columns_equivalent(sql) %}
  {% endif %}
{% endmacro %}


{% macro check_for_schema_drift(existing_relation, has_select_query, enforce='all') %}
  {# Compare the existing table against what the model would produce and
     raise a compilation error on any drift (columns, types, WITH options,
     or DISTRIBUTED BY).

     Columns:
       - SELECT models (table, streaming_table): two `sql.dry-run`s, of the
         model's SELECT and of `SELECT * FROM` the existing table, by
         adapter.get_columns_from_dry_run; check_schema_drift compares the
         two as Flink types. Creates nothing.
       - Fallback: a short-lived temp table read back from
         INFORMATION_SCHEMA (_create_schema_check_temp_table). Used for
         streaming_source (a DDL dry-run reports no schema), and when a
         dry-run reports no result schema or duplicate column names (the
         resolver returns none).

     Metadata: _get_drift_metadata runs first on every path, for the existing table's TABLES row,
     WITH options and, when distributed_by is checked, distribution columns, so a materialized
     table, or one INFORMATION_SCHEMA doesn't have yet, gets its dedicated error before any
     dry-run. Only the fallback reads full COLUMNS (_get_drift_columns, after the temp table is
     created), so no path reads TABLES or TABLE_OPTIONS twice. The one overlap: with distributed_by
     checked, the fallback reads the existing table's distribution columns in both queries (a few
     rows). Round-trips to Confluent are expensive, so each query batches its reads into one
     UNION ALL against INFORMATION_SCHEMA.

     has_select_query: true if the model SQL is a SELECT (table,
                       streaming_table); false if it's column definitions
                       (streaming_source).
     enforce: 'all' (default) checks columns + options + distribution.
              'columns' only raises on column drift — used by the streaming
              restart path under on_schema_drift='ignore' to keep restart
              safe without rejecting benign options/distribution drift. #}

  {% set temp_table_name = adapter.generate_schema_check_temp_name(this.identifier) %}
  {% set temp_relation = none %}
  {% set dry_run_columns = none %}
  {% set drift_columns = none %}
  {# Read the distribution columns only where _check_distribution_drift
     uses them. #}
  {% set include_distribution = enforce == 'all' and config.get('distributed_by') is not none %}
  {{ _get_drift_metadata(existing_relation, include_distribution) }}
  {# Partitioned once, here: get_columns_from_dry_run and check_schema_drift
     both take the DriftMetadata. #}
  {% set drift_metadata = adapter.partition_drift_metadata(
    load_result('get_drift_metadata').table
  ) %}
  {# A streaming_table, or a table with an enforced contract, is built from the yml columns, so it
     stores their types rather than the SELECT's (see fitted_type). #}
  {% set built_from_yml = config.get('materialized') == 'streaming_table'
                          or config.get('contract').enforced %}
  {# The SQL that stands for the table's columns in the dry-run. A table built from yml columns is
     exactly the yml's columns, with the yml's types, whatever the SELECT returns, so it's the yml
     as `SELECT CAST(NULL AS <data_type>) AS <name>, ...`. Whether the SELECT fits the yml is dbt's
     contract check's concern. Any other model is its own SELECT. #}
  {% set columns_sql = get_empty_schema_sql(model['columns'])
                       if built_from_yml and model['columns'] else sql %}
  {% if has_select_query %}
    {# Dry-run in the mode that evaluates the SELECT when the model is
       built: `table` creates its CTAS in snapshot_ddl (table.sql), so its
       SELECT runs as a snapshot; streaming_table's INSERT runs in
       streaming_query (streaming_table.sql). This also keeps a DDL-mode
       profile (snapshot_ddl, streaming_ddl) away from the dry-run. Any other
       materialization keeps the temp-table CTAS's old resolution: the
       model's execution_mode config, else the profile's (the mapping is
       adapter.select_query_execution_mode, shared with unit tests). The model's
       statement_properties aren't passed, just as they never were to the
       temp-table CTAS. #}
    {% set dry_run_mode = adapter.select_query_execution_mode(
      config.get('materialized'), config.get('execution_mode', none)
    ) %}
    {% set dry_run_columns = adapter.get_columns_from_dry_run(
      existing_relation,
      drift_metadata,
      columns_sql,
      execution_mode=dry_run_mode,
      compute_pool_id=config.get('compute_pool_id', none)
    ) %}
  {% endif %}

  {% if dry_run_columns is none %}
    {% set temp_relation = adapter.Relation.create(
      database=this.database,
      schema=this.schema,
      identifier=temp_table_name,
      type='table'
    ) %}
    {{ _create_schema_check_temp_table(temp_relation, has_select_query) }}
    {{ _get_drift_columns(existing_relation, temp_relation) }}
    {% set drift_columns = load_result('get_drift_columns').table %}
  {% else %}
    {# The dry-run path creates no temp table, but an earlier run that died
       hard on the fallback path may have leaked one. dbt populated the
       relation cache for this schema at the start of the run, so this lookup
       costs no round-trip; a leak (rare) is dropped by post_model_hook. #}
    {% set leaked_temp_relation = adapter.get_relation(
      this.database, this.schema, temp_table_name
    ) %}
    {% if leaked_temp_relation is not none %}
      {% do adapter.defer_drop(leaked_temp_relation) %}
    {% endif %}
  {% endif %}

  {# `connector` (streaming_source) is rendered into the DDL's WITH clause
     but configured outside `with` — pass it along so a connector change is
     caught as options drift. None for the other materializations. #}
  {% do adapter.check_schema_drift(
    existing_relation,
    temp_relation,
    drift_metadata,
    config.get('with', {}),
    config.get('distributed_by'),
    enforce,
    config.get('connector'),
    dry_run_columns=dry_run_columns,
    drift_columns=drift_columns,
    built_from_yml=built_from_yml
  ) %}
{% endmacro %}


{% macro _create_schema_check_temp_table(temp_relation, has_select_query) %}
  {# Temp-table fallback for check_for_schema_drift: create an empty table
     from the model definition so INFORMATION_SCHEMA reports its canonical
     column types.

     Cleanup happens in the adapter's post_model_hook (see defer_drop below),
     which runs even when the drift check raises. This preemptive drop remains
     as the backstop for the cases the hook can't cover: a hard-killed process,
     or a cleanup drop that failed for the same reason the run died. The name
     is deterministic per model, so any leftover is reclaimed here. #}
  {% call statement('drop_leaked_temp_table', hidden=True) %}
    DROP TABLE IF EXISTS {{ temp_relation }}
  {% endcall %}

  {# Registered before the CREATE: the deferred drop is IF EXISTS, so it
     covers a half-created table (CTAS is not atomic) at no cost when the
     CREATE never ran. #}
  {% do adapter.defer_drop(temp_relation) %}

  {% if has_select_query %}
    {% call statement('create_temp_table', hidden=True) %}
      CREATE TABLE {{ temp_relation }} AS
      SELECT * FROM (
        {{ sql }}
      ) WHERE FALSE
    {% endcall %}
  {% else %}
    {# streaming_source: column definitions are the source of truth. #}
    {% call statement('create_temp_table', hidden=True) %}
      CREATE TABLE {{ temp_relation }} ( {{ sql }} )
    {% endcall %}
  {% endif %}
{% endmacro %}


{% macro _drift_columns_select(existing_relation, table_identifier) %}
{#- One COLUMNS SELECT scoped to a single TABLE_NAME. Kept as its own macro so
   _get_drift_columns can keep the existing and temp tables' SELECTs
   independent, joined by UNION ALL — folding them into one WHERE ... OR ...
   would defeat the server's predicate push-down on TABLE_NAME. -#}
    SELECT
      TABLE_NAME AS table_name,
      COLUMN_NAME AS col_name,
      FULL_DATA_TYPE AS data_type
    FROM INFORMATION_SCHEMA.`COLUMNS`
    WHERE TABLE_CATALOG_ID = '{{ existing_relation.database }}'
      AND TABLE_SCHEMA = '{{ existing_relation.schema }}'
      AND IS_HIDDEN = 'NO'
      AND TABLE_NAME = '{{ table_identifier }}'
{%- endmacro %}


{% macro _get_drift_columns(existing_relation, temp_relation) %}
  {# The temp-table fallback's column read: every column of the existing and
     temp tables, with a `table_name` discriminator. Runs only after the temp
     table is created; the dry-run path never reads full COLUMNS.

     Example rows for a table `my_table`(id BIGINT, v STRING) being compared
     against a temp table `tmp`(id BIGINT, v STRING, x INT). Columns shown
     left-to-right are: table_name, col_name, data_type.

       ('my_table', 'id', 'BIGINT')
       ('my_table', 'v',  'STRING')
       ('tmp',      'id', 'BIGINT')
       ('tmp',      'v',  'STRING')
       ('tmp',      'x',  'INT')

     `_partition_drift_columns` (Python) splits this into per-table dicts. #}
  {% call statement('get_drift_columns', fetch_result=True, hidden=True) %}
{{ _drift_columns_select(existing_relation, existing_relation.identifier) }}
    UNION ALL
{{ _drift_columns_select(existing_relation, temp_relation.identifier) }}
  {% endcall %}
{% endmacro %}


{% macro _get_drift_metadata(existing_relation, include_distribution=false) %}
  {# Fetch the existing relation's metadata for the drift check in one query:
     its TABLES row, its TABLE_OPTIONS rows and, when include_distribution,
     its distribution columns (the COLUMNS rows with a
     DISTRIBUTION_ORDINAL_POSITION). Runs first on every drift-check path.
     The result is a sparse table with a `section` discriminator.
     Confluent's INFORMATION_SCHEMA only supports the primitives we use here:
     SELECT, WHERE with =/<>/IS NULL/IS NOT NULL/AND/OR, UNION ALL, AS,
     and CAST(NULL AS dt).

     Example rows for a table `my_table`(id BIGINT distributed, v STRING)
     with WITH(changelog.mode='upsert'), with include_distribution. Columns
     shown left-to-right are: section, col_name, dist_position, option_key,
     option_value, is_distributed, dist_buckets, is_materialized.

       ('TABLES',        NULL, NULL, NULL,             NULL,     'YES', 4,    'NO')
       ('TABLE_OPTIONS', NULL, NULL, 'changelog.mode', 'upsert', NULL,  NULL, NULL)
       ('DISTRIBUTION',  'id', 1,    NULL,             NULL,     NULL,  NULL, NULL)

     An existing table always has a TABLES row, so its absence means
     INFORMATION_SCHEMA hasn't caught up (or the table was dropped outside
     dbt). is_materialized flags a Flink materialized table under the
     model's name — a reverse materialization switch the drop-and-recreate
     flow must reject rather than skip or restart over. include_distribution
     is set only when the distribution check will run, so otherwise the
     query reads no COLUMNS at all.

     `partition_drift_metadata` (Python) splits this into a DriftMetadata
     before any drift check runs. #}
  {% call statement('get_drift_metadata', fetch_result=True, hidden=True) %}
    SELECT
      'TABLES' AS section,
      CAST(NULL AS STRING) AS col_name,
      CAST(NULL AS INT) AS dist_position,
      CAST(NULL AS STRING) AS option_key,
      CAST(NULL AS STRING) AS option_value,
      IS_DISTRIBUTED AS is_distributed,
      DISTRIBUTION_BUCKETS AS dist_buckets,
      IS_MATERIALIZED AS is_materialized
    FROM INFORMATION_SCHEMA.`TABLES`
    WHERE TABLE_CATALOG_ID = '{{ existing_relation.database }}'
      AND TABLE_SCHEMA = '{{ existing_relation.schema }}'
      AND TABLE_NAME = '{{ existing_relation.identifier }}'
    UNION ALL
    SELECT
      'TABLE_OPTIONS' AS section,
      CAST(NULL AS STRING) AS col_name,
      CAST(NULL AS INT) AS dist_position,
      OPTION_KEY AS option_key,
      OPTION_VALUE AS option_value,
      CAST(NULL AS STRING) AS is_distributed,
      CAST(NULL AS INT) AS dist_buckets,
      CAST(NULL AS STRING) AS is_materialized
    FROM INFORMATION_SCHEMA.`TABLE_OPTIONS`
    WHERE TABLE_CATALOG_ID = '{{ existing_relation.database }}'
      AND TABLE_SCHEMA = '{{ existing_relation.schema }}'
      AND TABLE_NAME = '{{ existing_relation.identifier }}'
{%- if include_distribution %}
    UNION ALL
    SELECT
      'DISTRIBUTION' AS section,
      COLUMN_NAME AS col_name,
      DISTRIBUTION_ORDINAL_POSITION AS dist_position,
      CAST(NULL AS STRING) AS option_key,
      CAST(NULL AS STRING) AS option_value,
      CAST(NULL AS STRING) AS is_distributed,
      CAST(NULL AS INT) AS dist_buckets,
      CAST(NULL AS STRING) AS is_materialized
    FROM INFORMATION_SCHEMA.`COLUMNS`
    WHERE TABLE_CATALOG_ID = '{{ existing_relation.database }}'
      AND TABLE_SCHEMA = '{{ existing_relation.schema }}'
      AND IS_HIDDEN = 'NO'
      AND TABLE_NAME = '{{ existing_relation.identifier }}'
      AND DISTRIBUTION_ORDINAL_POSITION IS NOT NULL
{%- endif %}
  {% endcall %}
{% endmacro %}
