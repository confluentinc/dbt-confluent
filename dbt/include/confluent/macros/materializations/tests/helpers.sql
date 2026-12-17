{# In Flink streaming mode, count(*) over an empty result set returns 0 rows
   instead of 1 row with value 0 (unlike batch SQL). dbt-core expects exactly
   1 row with 3 columns. We work around this by wrapping the aggregation in a
   UNION ALL with a zero-failures fallback row, then re-aggregating with SUM
   so exactly 1 row is always produced. #}
{% macro confluent__get_test_sql(main_sql, fail_calc, warn_if, error_if, limit) -%}
    select
      coalesce(sum(failures), 0) as failures,
      coalesce(sum(failures), 0) {{ warn_if | replace("!=", "<>") }} as should_warn,
      coalesce(sum(failures), 0) {{ error_if | replace("!=", "<>") }} as should_error
    from (
      select
        {{ fail_calc }} as failures
      from (
        {{ main_sql }}
        {{ "limit " ~ limit if limit != none }}
      ) dbt_internal_test
      union all
      select cast(0 as bigint) as failures
    ) dbt_internal_test_with_fallback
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
