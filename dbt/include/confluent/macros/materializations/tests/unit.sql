{# Unit test materialization for Confluent.
   Instead of using CTEs for input fixtures (which don't support watermarks),
   we create real tables using CREATE TABLE ... LIKE and insert fixture data.
   CTE parsing is handled in Python by adapter.parse_unit_test_ctes(). #}
{%- materialization unit, adapter='confluent' -%}
  {%- set relations = [] -%}
  {%- set expected_rows = config.get('expected_rows') -%}
  {%- set expected_sql = config.get('expected_sql') -%}
  {# Parse CTEs and extract main query in Python #}
  {%- set parsed = adapter.parse_unit_test_ctes(model['extra_ctes'], sql) -%}
  {%- set main_sql = parsed.main_sql -%}
  {# The mode the tested model's own SELECT runs in, found from its materialization: `table` is a
     snapshot, the streaming materializations are streaming queries. The profile's mode doesn't
     decide it: the modes give different answers for the same SQL, and snapshot rejects UDFs. #}
  {%- set unit_test_mode = adapter.get_unit_test_execution_mode(model['tested_node_unique_id']) -%}

  {# For each CTE, create a real table with fixture data #}
  {%- for cte in parsed.ctes -%}
    {%- set original_relation = adapter.get_relation(this.database, this.schema, cte.original_identifier) -%}
    {%- if not original_relation -%}
      {%- do exceptions.raise_compiler_error(
            "The original relation referenced in tests does not exist: "
            ~ this.database ~ '.' ~ this.schema ~ '.' ~ cte.original_identifier
        ) -%}
    {%- endif -%}
    {%- set temp_relation = api.Relation.create(
        database=this.database,
        schema=this.schema,
        identifier=cte.cte_name,
        type='table'
    ) -%}

    {{ drop_relation_if_exists(temp_relation) }}

    {# Fixture cleanup runs in the adapter's post_model_hook, which fires even
       when a later fixture or the main query fails — inline cleanup at the end
       of this materialization would leak every fixture created so far.
       Registered before the CREATE (the deferred drop is IF EXISTS). #}
    {%- do adapter.defer_drop(temp_relation) -%}

    {% call statement('create_' ~ loop.index, execution_mode="streaming_ddl") -%}
      {# Exclude options to avoid copying connector settings (e.g. 'faker')
         that would prevent the table from being used as a sink for INSERT.
         The end bound makes a streaming read of the fixture end once it has read the rows
         inserted before it started, so the test query can complete. It is a table option, so
         EXCLUDING OPTIONS doesn't drop it. LIKE still copies the watermark. #}
      CREATE TABLE {{ temp_relation }} WITH ('scan.bounded.mode' = 'latest-offset') LIKE {{ original_relation }} ( EXCLUDING OPTIONS )
    {%- endcall %}

    {# A YAML/CSV fixture's rows were already checked when dbt-core rendered its body
       (confluent__validate_fixture_rows); a `format: sql` fixture's errors are Flink's own.
       The INSERT runs in snapshot, which returns only once the rows have landed: a streaming
       INSERT returns while it is still RUNNING, and the test query could read a partial fixture.
       A YAML/CSV fixture is literals, so the mode can't change what it inserts. A `format: sql`
       fixture is the user's own SQL, and runs in snapshot too: one that calls a UDF fails,
       because snapshot rejects UDFs. #}
    {% call statement('insert_' ~ loop.index, execution_mode='snapshot', time_limited=True) -%}
      {{ insert_unit_test_fixture(temp_relation, cte.body) }}
    {%- endcall %}
  {%- endfor -%}

  {# Column metadata of the TESTED MODEL, from a dry run of its query: the fixture temp tables
     exist now, and the model itself needn't be built. #}
  {%- set expect_columns = expected_rows[0].keys() | list if (expected_rows | length) > 0 else [] -%}
  {%- set columns_in_relation = adapter.get_tested_model_columns(main_sql, expect_columns, unit_test_mode) -%}
  {%- set column_name_to_data_types = {} -%}
  {%- set column_name_to_quoted = {} -%}
  {%- for column in columns_in_relation -%}
    {%- do column_name_to_data_types.update({column.name|lower: column.data_type}) -%}
    {%- do column_name_to_quoted.update({column.name|lower: column.quoted}) -%}
  {%- endfor -%}

  {%- set expected_column_names_quoted = [] -%}
  {%- for column_name in (expect_columns or columns_in_relation | map(attribute='name')) -%}
    {%- do expected_column_names_quoted.append(column_name_to_quoted[column_name|lower]) -%}
  {%- endfor -%}

  {%- if not expected_sql -%}
    {%- set expected_sql = get_expected_sql(expected_rows, column_name_to_data_types, column_name_to_quoted) -%}
  {%- endif -%}
  {%- set unit_test_sql = get_unit_test_sql(main_sql, expected_sql, expected_column_names_quoted) -%}

  {# The test query runs bounded, in the tested model's mode, and is read until it completes.
     The statement property bounds any Confluent table the model names literally, rather than
     through ref/source, so the test completes (and fails visibly) instead of hanging; snapshot
     accepts it and ignores it. #}
  {%- call statement('main', fetch_result=True, execution_mode=unit_test_mode,
                     statement_properties={'sql.tables.scan.bounded.mode': 'latest-offset'},
                     read_to_completion=True) -%}
{{ unit_test_sql }}
  {%- endcall -%}

  {{ return({'relations': relations}) }}
{%- endmaterialization -%}
