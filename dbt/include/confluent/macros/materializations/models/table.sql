{% materialization table, adapter='confluent' %}
  {# Pure config validation first, before load_cached_relation (which can be a
     real INFORMATION_SCHEMA round-trip if this schema's relation cache isn't
     already warm) -- the validator doesn't depend on the relation, so a config
     mistake should fail before any warehouse I/O, not after. `tableflow` and
     `lightning_table` aren't baked into this DDL, but are validated here too (in
     validate_materialization_config) before any DDL, so a bad value fails before a table is
     created under it, or a --full-refresh replaces one. ensure_tableflow_config and
     ensure_lightning_table_config then apply them, after the table exists. #}
  {% do validate_materialization_config() %}
  {%- do adapter.validate_distributed_by_config(config.get('distributed_by')) -%}
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here. Every phase runs on the skip path too, so hooks fire
  -- whether or not the model was rebuilt. Both pre phases come before
  -- prepare_action, which drops the existing relation on --full-refresh, so a
  -- pre-hook can still see what is about to be replaced:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% set plan = plan_action(existing_relation) %}
  {{ enforce_checks(plan, existing_relation) }}
  {{ prepare_action(plan.action, existing_relation) }}
  {% set action = plan.action %}

  {% if action == 'skip' %}
    {# dbt requires a 'main' statement result even when skipping #}
    {% call noop_statement('main', 'SKIP') %}{% endcall %}
  {% else %}
    -- build model
    {% call statement('main', execution_mode="snapshot_ddl",
                      statement_name=get_statement_name()) -%}
      {{ get_create_table_as_sql(False, target_relation, sql) }}
    {%- endcall %}
  {% endif %}

  {{ ensure_tableflow_config(target_relation) }}
  {{ ensure_lightning_table_config(target_relation) }}

  {% if action != 'skip' %}
    {% do persist_docs(target_relation, model) %}
  {% endif %}
  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {{ adapter.commit() }}
  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
