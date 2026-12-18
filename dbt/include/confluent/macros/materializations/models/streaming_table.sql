{% materialization streaming_table, adapter='confluent' %}
  {# Pure config validation first, before load_cached_relation (which can be a
     real INFORMATION_SCHEMA round-trip if this schema's relation cache isn't
     already warm) -- it doesn't depend on the relation, so a config mistake
     should fail before any warehouse I/O, not after. `tableflow` isn't
     validated here: unlike distributed_by, it's never baked into this DDL, so a
     bad value can't doom a --full-refresh recreate -- ensure_tableflow_config
     validates it for real when it actually applies the config. `lightning_table`, unlike `tableflow`, *is* validated in
     validate_materialization_config before any DDL: a name the lightning-table API rejects
     should fail before a table is created under that name. #}
  {% do validate_materialization_config() %}
  {%- do adapter.validate_distributed_by_config(config.get('distributed_by')) -%}

  -- Check if the relation exists already, and precreate the target_relation
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type=this.Table) -%}

  -- This is a config option that makes it easier to add WITH clauses.
  -- We could technically avoid this and let users write custom constraints,
  -- but it makes it easier to compose the query:
  -- config(with={'changelog.mode': 'append'})
  -- instead of:
  -- config(constraints=[{"type": "custom", "expression": "WITH ('changelog.mode' = 'append')"}])
  {%- set with_options = config.get('with', {}) -%}

  -- Run hooks like in the original materializations, so we don't break
  -- any assumption from the framework
  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- Every phase runs on the skip path too, so hooks fire whether or not the
  -- model was rebuilt (and even though our transactions are noop). Both pre
  -- phases come before decide_action, which drops the existing relation on
  -- --full-refresh, so a pre-hook can still see what is about to be replaced.
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {# The long-running INSERT, rendered once: decide_action compares it with the running
     statement's SQL on the skip path (the SQL logic check), and the 'main' statement below
     submits it. It names the yml columns and selects them from the model's SQL by name (dbt's
     get_select_subquery), so each value lands in the table column of the same name whatever
     order the SELECT returns its columns in, or, on 'restart', the existing table holds them in. #}
  {%- set insert_sql -%}
    INSERT INTO {{ target_relation }} ({{ adapter.dispatch('get_column_names', 'dbt')() }})
    {{ get_select_subquery(sql) }}
  {%- endset -%}

  -- TODO: Support altering table options without full refresh (ALTER TABLE ... SET).
  {% set action = decide_action(existing_relation, recoverable=true, current_sql=insert_sql) %}

  {% if action == 'skip' %}
    {# dbt requires a 'main' statement result even when skipping #}
    {% call noop_statement('main', 'SKIP') %}{% endcall %}
  {% else %}
  {# dbt's contract check: the SELECT must return the yml `columns` by name,
     count and type. It runs on 'restart' too, not just before the DDL: the
     INSERT below names only the yml columns, and the drift check compares
     the SELECT with the existing table, not with the yml. Without it, a
     column dropped from the yml but still in the SELECT and the table would
     be left out of the INSERT, and Flink would fill it with NULL. #}
  {% do get_assert_columns_equivalent(sql) %}

  {% if action != 'restart' %}
    -- Create the table (transient DDL — gets '-ddl' suffix). On 'restart'
    -- the table is intact and the schema matches, so we skip the DDL and
    -- only re-submit the long-running INSERT below.
    {% call statement('ddl', execution_mode="streaming_ddl",
                      statement_name=get_statement_name('-ddl')) -%}
      create table {{ target_relation }}
      {{ get_table_columns_and_constraints() }}
      {{ get_distributed_by_clause() }}
      {{ render_with_options(with_options) }}
    {%- endcall -%}
  {% endif %}

  -- Long-running INSERT (insert_sql, above) — registered as 'main' so its
  -- compiled SQL is the artifact written to disk for `dbt show` / debugging,
  -- and so the restart path satisfies dbt's "main result" contract without
  -- renaming.
  {%- call statement('main', execution_mode="streaming_query",
                     statement_name=get_statement_name(),
                     statement_properties=config.get('statement_properties')) -%}
    {{ insert_sql }}
  {%- endcall -%}

  {% endif %}

  {# The table exists by this point on every path -- freshly created just now
     (action == 'create'), already there and intact (action == 'restart',
     which skips the DDL above but never the table itself), or skipped. One
     check covers all of them. Called after the data-producing INSERT,
     matching every other materialization -- no reason for this one to
     differ. #}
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
