{%- materialization test, adapter='confluent' -%}

  {% set relations = [] %}
  {% set limit = config.get('limit') %}
  {# Data tests run in snapshot only, whatever the profile's mode: refuses another
     `execution_mode` on the test, before any statement. #}
  {% set test_mode = adapter.get_data_test_execution_mode(config.get('execution_mode')) %}
  {# This test's own limit, if it sets one, replaces the profile's on each statement below.
     Refuses an invalid one before any statement, as stored failures are dropped below. #}
  {% set time_limit_secs = adapter.get_data_test_time_limit_secs(config.get('test_statement_timeout_secs')) %}

  {% set sql_with_limit %}
    {{ get_limit_subquery_sql(sql, limit) }}
  {% endset %}

  {% if should_store_failures() %}

    {% set identifier = model['alias'] %}
    {% set old_relation = adapter.get_relation(database=database, schema=schema, identifier=identifier) %}

    {% set store_failures_as = config.get('store_failures_as') %}
    -- if `--store-failures` is invoked via command line and `store_failures_as` is not set,
    -- config.get('store_failures_as', 'table') returns None, not 'table'
    {% if store_failures_as == none %}{% set store_failures_as = 'table' %}{% endif %}
    {% if store_failures_as not in ['table', 'view'] %}
        {{ exceptions.raise_compiler_error(
            "'" ~ store_failures_as ~ "' is not a valid value for `store_failures_as`. "
            "Accepted values are: ['ephemeral', 'table', 'view']"
        ) }}
    {% endif %}

    {%- set target_relation = api.Relation.create(
        identifier=identifier,
        schema=schema,
        database=database,
        type=store_failures_as
    ) -%}

    {% if old_relation %}
        {% do adapter.drop_relation(old_relation) %}
    {% endif %}

    {# A snapshot CTAS returns only once it has completed, so the count below reads every failure.
       A view has nothing to fill: its `select *` runs inside the snapshot main query. #}
    {% set is_table = store_failures_as == 'table' %}
    {% call statement(auto_begin=True,
                      execution_mode='snapshot_ddl' if is_table else none,
                      time_limited=is_table,
                      time_limit_secs=time_limit_secs if is_table else none) %}
        {{ get_create_sql(target_relation, sql_with_limit) }}
    {% endcall %}

    {% do relations.append(target_relation) %}

    {# Since the test failures have already been saved to the database, reuse that result rather than querying again #}
    {% set main_sql %}
        select *
        from {{ target_relation }}
    {% endset %}

    {{ adapter.commit() }}

  {% else %}

      {% set main_sql = sql_with_limit %}

  {% endif %}

  {% set fail_calc = config.get('fail_calc') %}
  {% set warn_if = config.get('warn_if') %}
  {% set error_if = config.get('error_if') %}

  {# Read to completion: the test is judged only once the statement has COMPLETED, under the
     time limit. `limit` isn't passed: it is applied inside the SQL, the result is one row, and a
     statement read to completion refuses a `limit`. #}
  {% call statement('main', fetch_result=True, execution_mode=test_mode,
                    read_to_completion=True, time_limit_secs=time_limit_secs) -%}

    {# The limit has already been included above, and we do not want to duplicate it again. We also want to be safe for macro overrides treating `limit` as a required parameter. #}
    {{ get_test_sql(main_sql, fail_calc, warn_if, error_if, limit=none)}}

  {%- endcall %}

  {{ return({'relations': relations}) }}

{%- endmaterialization -%}
