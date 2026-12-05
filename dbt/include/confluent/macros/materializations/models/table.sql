{% materialization table, adapter='confluent' %}
  {# Pure config validation first, before load_cached_relation (which can be a
     real INFORMATION_SCHEMA round-trip if this schema's relation cache isn't
     already warm) -- the validator doesn't depend on the relation, so a config
     mistake should fail before any warehouse I/O, not after. `tableflow` isn't
     validated here: unlike distributed_by, it's never baked into this DDL, so a
     bad value can't doom the recreate -- ensure_tableflow_config validates it
     for real when it actually applies the config. #}
  {% do validate_materialization_config() %}
  {%- do adapter.validate_distributed_by_config(config.get('distributed_by')) -%}
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  {# Every run rebuilds the table: whatever is under this name is dropped, then
     the CTAS below creates it again, as dbt's own `table` does. Flink has no
     table RENAME or CREATE OR REPLACE, so there's no build-then-swap: if the
     CTAS fails, the old data is gone until a later run succeeds. A query Flink
     rejects up front leaves no table; one that fails at run time leaves an
     empty one. The one exception
     is a Flink materialized table (the model switched from
     `materialized_table`), which takes --full-refresh to replace, mirroring
     materialized_table's guard for the opposite switch. A view can't be one,
     so it skips the lookup. #}
  {%- set existing_kind = none -%}
  {%- if existing_relation is not none -%}
    {%- set existing_kind = 'regular' if existing_relation.is_view
                            else adapter.get_relation_kind(existing_relation) -%}
  {%- endif -%}
  {%- if existing_kind == 'materialized_table' and not should_full_refresh() -%}
    {% set msg %}
Model '{{ this.identifier }}' already exists as a Flink materialized table, which this `table` model won't replace on a plain run.
Run with --full-refresh to drop it and rebuild it as a regular table (this permanently deletes the materialized table's backing Kafka topic and its data; a `full_refresh: false` config on the model overrides the flag, so remove it first), or set materialized='materialized_table' on the model.
    {% endset %}
    {% do exceptions.raise_compiler_error(msg) %}
  {%- endif -%}

  {# The CTAS reuses this model's statement name. A previous CTAS under it is
     bounded and already reaped, so neither delete is expected to find anything
     (expect_exists=false keeps a pool-scoped 403 quiet); they clear statements
     another materialization left under the name, such as a `streaming_table`'s
     running INSERT and its '-ddl'. #}
  {{ delete_statement_if_exists(get_statement_name(), expect_exists=false) }}
  {{ delete_statement_if_exists(get_statement_name('-ddl'), expect_exists=false) }}
  {%- if existing_kind in ('regular', 'materialized_table') -%}
    {{ disable_old_tableflow_before_drop(existing_relation) }}
    {%- if existing_kind == 'materialized_table' -%}
      {% do adapter.drop_materialized_table(existing_relation) %}
    {%- else -%}
      {# adapter.drop_relation would look the kind up again; it's known here. #}
      {% do adapter.cache_dropped(existing_relation) %}
      {{ drop_relation(existing_relation) }}
    {%- endif -%}
  {%- endif -%}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  -- build model
  {% call statement('main', execution_mode="snapshot_ddl",
                    statement_name=get_statement_name()) -%}
    {{ get_create_table_as_sql(False, target_relation, sql) }}
  {%- endcall %}

  {{ ensure_tableflow_config(target_relation) }}

  {% do persist_docs(target_relation, model) %}
  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {{ adapter.commit() }}
  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
