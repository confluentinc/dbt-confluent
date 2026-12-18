{# Data tests run in snapshot, where a global aggregate over empty input still returns exactly
   one row (unlike a streaming query, which returns none). dbt-core expects exactly 1 row with
   3 columns, so no fallback row is needed. The coalesce keeps a `fail_calc` such as `sum(x)`,
   which is NULL over empty input, from reaching dbt-core's `failures: int`. #}
{% macro confluent__get_test_sql(main_sql, fail_calc, warn_if, error_if, limit) -%}
    select
      coalesce({{ fail_calc }}, 0) as failures,
      coalesce({{ fail_calc }}, 0) {{ warn_if | replace("!=", "<>") }} as should_warn,
      coalesce({{ fail_calc }}, 0) {{ error_if | replace("!=", "<>") }} as should_error
    from (
      {{ main_sql }}
      {{ "limit " ~ limit if limit != none }}
    ) dbt_internal_test
{%- endmacro %}

{# dbt-core's get_fixture_sql calls this hook while rendering a `dict` or `csv` fixture's rows; a
   `format: sql` fixture never reaches it. A constructed-type column (ARRAY, MAP, ...) can't take
   a YAML or CSV value, so a row supplying one is refused here, naming the column, before any
   fixture table exists. The relation is the one get_fixture_sql reads the columns of. #}
{% macro confluent__validate_fixture_rows(rows, row_number) -%}
  {%- if execute -%}
    {%- set input_relation = defer_relation if (defer_relation and not load_relation(this)) else this -%}
    {%- do adapter.validate_fixture_rows(input_relation, rows) -%}
  {%- endif -%}
{%- endmacro %}

{# Loads a unit test fixture's rows (the body from the CTE stripper) into its temp table. #}
{% macro insert_unit_test_fixture(temp_relation, body) -%}
  INSERT INTO {{ temp_relation }} {{ body }}
{%- endmacro %}
