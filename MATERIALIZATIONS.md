# Materializations

## Table of Contents

- [Introduction](#introduction)
- [Supported Materializations](#supported-materializations)
- [Unsupported Materializations](#unsupported-materializations)
- [Materializations Reference](#materializations-reference)
  - [Materialized Table](#materialized-table)
  - [Streaming Table](#streaming-table)
  - [Streaming Source](#streaming-source)
  - [Table](#table)
  - [View](#view)
  - [Ephemeral](#ephemeral)
  - [Function](#function)
- [Model Configuration](#model-configuration)
  - [Validation](#validation)
  - [Tableflow](#tableflow)
  - [Lightning tables](#lightning-tables)
  - [Distributed By](#distributed-by)
  - [Statement Properties](#statement-properties)
  - [Compute Pool](#compute-pool)
- [Common Mechanics](#common-mechanics)
  - [Schema Drift Detection](#schema-drift-detection)
  - [Deterministic Statement Names](#deterministic-statement-names)
  - [Hooks](#hooks)

## Introduction

The materializations in dbt-confluent cover both batch and streaming use cases.

Some materializations behave like their counterparts from dbt adapters for traditional data warehouses, e.g.:

- [`table`](#table)
- [`view`](#view)
- [`ephemeral`](#ephemeral)

The **streaming materializations** use potentially long-running Flink statements or connector processes to produce continuous results:

- [`materialized_table`](#materialized-table)
- [`streaming_table`](#streaming-table)
- [`streaming_source`](#streaming-source)

Materializations that store data do so as [tables](https://docs.confluent.io/cloud/current/flink/concepts/dynamic-tables.html),
which are themselves backed by Apache Kafka topics. This storage can be augmented with features like [Tableflow](#tableflow).

An important difference between streaming materializations and other materializations you may be used to is that they can be stateful and unbounded.
Because the streaming materializations can produce continuous results or have online consumers, you will need to consider:

- **Job state.** Many materializations are backed by a Flink job with its own in-memory
  state (aggregations, joins, windows). Some changes force that state to be discarded and rebuilt.
  For example, see [`materialized_table` evolution](#materialized-table-evolution--state-impact).

- **Schema evolution.** Models may have any number of streaming consumers, so schema compatibility
  must be considered across points of evolution to avoid affecting live downstream consumers.
  Some schema changes may require recreating the backing storage to clear incompatible records.
  Because these changes can be destructive, the adapter provides explicit control through e.g.
  [Schema Drift Detection](#schema-drift-detection).

- **Topic identity.** "Recreating" a table doesn't just replace a schema, it is a multi-step operation
  that includes several side-effects that can affect active consumers. E.g. the previous topic is deleted
  and created again with a new identity (even if the name is unchanged), and the schema is soft-deleted and
  recreated in the schema registry. If live consumers are depending on these resources when the recreation
  is performed, they may break.

## Supported Materializations

The table below summarizes all materializations supported by the dbt-confluent adapter:

| Materialization | Description | Execution Mode |
|---|---|---|
| [`materialized_table`](#materialized-table) | Declarative `CREATE OR ALTER MATERIALIZED TABLE`. The standard materialization for continuous stream processing | Streaming |
| [`streaming_table`](#streaming-table) | DDL plus a long-running `INSERT INTO ... SELECT`. The precursor to [`materialized_table`](#materialized-table). | Streaming |
| [`streaming_source`](#streaming-source) | A connector-backed source table, e.g. `faker`. | Streaming |
| [`table`](#table) | One-shot `CREATE TABLE ... AS SELECT` (CTAS). | Snapshot |
| [`view`](#view) | A named query inlined into consumers, not a persisted result. | Inherited |
| [`ephemeral`](#ephemeral) | Standard dbt CTE fragment. | Inherited |
| [`function`](#function) | A Java/Python user-defined function. | n/a |

_Note: [`view`](#view) & [`ephemeral`](#ephemeral) inherit their execution mode from any job that queries them, since they run inline in those jobs and not as independent Flink statements._

## Unsupported Materializations

Some standard dbt materializations are not supported by this adapter:

| Materialization | Reason |
|---|---|
| `materialized_view` | dbt's built-in `materialized_view` materialization is not implemented. For a Flink materialized table use [`materialized_table`](#materialized-table). |
| `incremental` | dbt's batch-incremental semantics does not map to Flink's continuous processing model. Use [`materialized_table`](#materialized-table) instead. |
| `snapshot` | dbt snapshots require MERGE/UPDATE operations that Flink does not support. |

## Materializations Reference

### Materialized Table

```sql
-- materialized_table_example.sql

{{ config(
    materialized='materialized_table',
    distributed_by={'columns': ['customer_id'], 'buckets': 4},
    start_mode='RESUME_OR_FROM_BEGINNING',
) }}

select
    customer_id,
    count(*) as order_count,
    sum(price) as lifetime_value
from {{ ref('orders') }}
group by customer_id
```

`materialized_table` is declarative.
Every run reasserts the desired definition, and Flink reconciles the table's actual state to match
it. An unchanged definition is a server-side no-op, rather than dbt-confluent choosing between a
drop/recreate and a schema-drift-based skip the way
`table`, `streaming_table`, and `streaming_source` do.

See Confluent's [materialized tables](https://docs.confluent.io/cloud/current/flink/concepts/materialized-tables.html)
concept page for the underlying feature.

#### Materialized Table: Config Options

| Config | Description |
|---|---|
| `distributed_by` | See [Distributed By](#distributed-by). |
| `with` | Table options, e.g. `{'key.format': 'avro-registry'}`. |
| `start_mode` | Where the query starts (or, on an in-place evolution, restarts) reading; see [`start_mode`](#materialized-table-start-mode) below. |
| `statement_properties` | See [Statement Properties](#statement-properties). |
| `tableflow` | See [Tableflow](#tableflow). Checked on every run: create or in-place evolution alike. |
| `lightning_table` | See [Lightning tables](#lightning-tables). |
| `statement_name` | See [Deterministic Statement Names](#deterministic-statement-names). Details below. |
| `compute_pool_id` | See [Compute Pool](#compute-pool). |

Each run already uses a unique per-run statement name regardless of `statement_name` (see [Statements Emitted](#materialized-table-statements-emitted) below); a configured `statement_name` becomes the base that per-run suffix is derived from.

`freshness_interval`, `refresh_mode`, and `partition_by` exist in open-source Flink but not in Confluent's dialect; they raise a compile error. Any other dbt-confluent config key this materialization doesn't read (e.g. `connector`, `on_schema_drift`) is also rejected; see [Validation](#validation).

#### Materialized Table: Start Mode

Controls where the query starts (or, on an in-place evolution, restarts) reading. Default: `RESUME_OR_FROM_BEGINNING`. Accepted values are:

| Value | Starts from |
|---|---|
| `FROM_BEGINNING` | Beginning of the topic |
| `FROM_NOW` | Current offset |
| `FROM_TIMESTAMP('<timestamp>')` | The given timestamp |
| `FROM_NOW(INTERVAL '<n>' <unit>)` | `<n> <unit>` before now |
| `RESUME_OR_FROM_BEGINNING` | Saved offsets, if present; else the beginning of the topic |
| `RESUME_OR_FROM_NOW` | Saved offsets, if present; else the current offset |
| `RESUME_OR_FROM_TIMESTAMP('<timestamp>')` | Saved offsets, if present; else the given timestamp |
| `RESUME_OR_FROM_NOW(INTERVAL '<n>' <unit>)` | Saved offsets, if present; else `<n> <unit>` before now |

`start_mode` also governs what happens to a *stateful* query's results when the table [evolves](#materialized-table-evolution--state-impact) in place.

#### Materialized Table: Contracts and Primary Keys

With `config(contract={'enforced': true})` and an explicit `columns:`/`constraints:` block in the model's schema.yml, `materialized_table` renders an explicit column-definition list ahead of `DISTRIBUTED BY`/`WITH`/`START_MODE`:

```sql
CREATE OR ALTER MATERIALIZED TABLE <relation> (<cols>, PRIMARY KEY (...) NOT ENFORCED)
  ... AS SELECT ...
```

- The `PRIMARY KEY (...) NOT ENFORCED` clause comes from a model-level `primary_key` constraint, matching Confluent's materialized-table grammar.
- This is what makes the resulting table usable in **snapshot queries** against its key.

Without an enforced contract, the materialization renders a plain `AS SELECT` with no explicit column list.

#### Materialized Table: Evolution / State Impact

During an evolution the Flink job clears its internal state, resetting any aggregations, window, or join state.

It then begins (re-)processing data according to the configured [`start_mode`](#materialized-table-start-mode):

- Under a `RESUME_*` start mode (the default, `RESUME_OR_FROM_BEGINNING`, is one of these), stateless queries (projections, filters) evolve seamlessly: no reprocessing, no duplicates.
- For *stateful* queries, evolution recalculates results from a clean slate rather than adjusting the old ones. Depending on `start_mode`, that recalculation may not cover the same source data as before, so joins, aggregations, and other stateful results can shift (e.g. an aggregation resuming from an offset instead of replaying history will look "undercounted").

See [Confluent's materialized tables concepts page](https://docs.confluent.io/cloud/current/flink/concepts/materialized-tables.html#controlling-reprocessing-with-start-mode).

**Known limitations:**

- Not every change can evolve in place.
  + Dropping columns is rejected at submission. The fix is `--full-refresh`.

#### Materialized Table: Statements Emitted

Every run submits the same statement, whether the table does not exist yet, exists unchanged, or
exists with a different definition. An unchanged definition is a server-side no-op:

```sql
CREATE OR ALTER MATERIALIZED TABLE <relation> [(<cols>, PRIMARY KEY (...) NOT ENFORCED)]
  [DISTRIBUTED BY (...)] [WITH (...)] [START_MODE = ...] AS <model SELECT>
```

See the [`CREATE OR ALTER MATERIALIZED TABLE` reference](https://docs.confluent.io/cloud/current/flink/reference/statements/create-or-alter-materialized-table.html).

#### Materialized Table: Switching Materializations

An existing regular table or view cannot be converted to a materialized table, and a materialized table cannot be adopted by the other materializations.

Making such a change requires using `--full-refresh` to completely delete the existing table first, which does imply data loss.

---

### Streaming Table

```sql
-- streaming_table_example.sql

{{ config(
    materialized='streaming_table',
    distributed_by={'columns': ['customer_id'], 'buckets': 4},
    with={'changelog.mode': 'append'},
) }}

select customer_id, order_id, price
from {{ ref('orders') }}
where price > 0
```

`streaming_table` creates a table, then runs a separate, continuous `INSERT INTO ... SELECT` statement to populate it.
This two-statement approach was the preferred way to build streaming pipelines before the introduction of [`materialized_table`](#materialized-table).

The table's columns come from the model's yml `columns`. The INSERT names those columns and selects them from the model's SQL by name, so each value lands in the column of the same name, whatever order the SELECT returns its columns in. Before creating the table, and before re-submitting a missing or stopped INSERT, dbt checks that the SELECT returns the yml `columns` by name and data type (dbt's contract check), whether or not the model enforces a contract.

See Confluent's [dynamic tables and continuous queries](https://docs.confluent.io/cloud/current/flink/concepts/dynamic-tables.html)
concept page for the underlying execution model.

#### Streaming Table: Config Options

| Config | Description |
|---|---|
| `with` | Table options baked into the DDL statement; this is the DDL-side equivalent of `statement_properties` below. |
| `distributed_by` | See [Distributed By](#distributed-by). |
| `on_schema_drift` | See [Schema Drift Detection](#schema-drift-detection). |
| `statement_name` | See [Deterministic Statement Names](#deterministic-statement-names). The DDL gets a `-ddl` suffix appended to this name. |
| `compute_pool_id` | See [Compute Pool](#compute-pool). |
| `statement_properties` | See [Statement Properties](#statement-properties). Applies only to the INSERT statement, not the CREATE TABLE DDL; for the DDL side, use `with` instead. |
| `tableflow` | See [Tableflow](#tableflow). |
| `lightning_table` | See [Lightning tables](#lightning-tables). |

#### Streaming Table: Schema Drift / Reconciliation Behavior

If the table already exists and `--full-refresh` is not specified, `streaming_table` runs [schema
drift detection](#schema-drift-detection). It also checks that a healthy INSERT statement runs the
model's current SQL, and fails the run if it doesn't (see [Query Logic
Changes](#query-logic-changes)).

Separately, on every re-run, the adapter checks the long-running INSERT statement itself.
If it's missing (e.g. the process crashed between DDL and DML, or the statement was deleted
externally) or in a terminal phase (`COMPLETED`, `STOPPED`, `FAILED`, `DELETED`), `dbt run` resubmits
**only the INSERT** statement under the same deterministic name, with the model's current SQL. The table and its topic state are preserved,
and no `--full-refresh` is required.

A `RUNNING` statement, an in-flight transition (`PENDING`, `STOPPING`, `DELETING`), or `DEGRADED` is
treated as healthy: the adapter does not interrupt it.

#### Streaming Table: Statements Emitted

`streaming_table` submits two statements:

```sql
CREATE TABLE <relation> [DISTRIBUTED BY (...)] [WITH (...)]     -- DDL, bounded, name suffixed "-ddl"
INSERT INTO <relation> (<yml columns>)                          -- DML, long-running
  SELECT <yml columns> FROM (<model SELECT>) AS model_subq
```

The DDL completes immediately; the INSERT is a genuinely long-running, continuous statement.
See the [`CREATE TABLE`](https://docs.confluent.io/cloud/current/flink/reference/statements/create-table.html)
and [`INSERT INTO ... FROM SELECT`](https://docs.confluent.io/cloud/current/flink/reference/queries/insert-into-from-select.html)
references.

#### Streaming Table: Adopting Existing Resources

If you already have a Flink pipeline running, deployed by hand, by a previous tool, or by another
team, you can bring it under dbt management without recreating it, using `streaming_table`.
A pipeline is two things: a **table** (the relation) and a **statement** (the long-running query
that populates it). Map your model to each:

- **Table** — set dbt's standard [`alias`](https://docs.getdbt.com/reference/resource-configs/alias) config to the existing table name (omit it if the table already matches the model name).
- **Statement** — set `statement_name` to the existing statement name.

```sql
{{ config(
    materialized='streaming_table',
    alias='orders_enriched',          -- existing table
    statement_name='orders-enriched-insert',  -- existing INSERT statement
    with={'changelog.mode': 'append'},
) }}
select order_id, price from {{ ref('orders') }}
```

The model's yml must also list every column the SELECT returns, with its `data_type` (see Preconditions below). For a model file `orders_enriched_model.sql`:

```yaml
# models/schema.yml
models:
  - name: orders_enriched_model
    columns:
      - name: order_id
        data_type: bigint
      - name: price
        data_type: decimal(10, 2)
```

On the next `dbt run` (no `--full-refresh`), the adapter looks up both by name and takes over their lifecycle:

- If the statement is **healthy** (`RUNNING`, an in-flight transition such as `PENDING`, `STOPPING`, or `DELETING`, or `DEGRADED`, i.e. any non-terminal phase), it is adopted as-is, provided it runs the model's SQL: the run skips creation and leaves the statement untouched.
- If the statement is **missing or terminal** (`COMPLETED`, `STOPPED`, `FAILED`, `DELETED`), it is re-submitted under the same name.
- The existing **table is never dropped** (only `--full-refresh` drops and recreates).

Adoption is purely name-based: the adapter does not track which tool created a resource, only its name, so there is no separate "import" step.

**Preconditions**:

- **Schema should match.** Under the default `on_schema_drift='fail'`, the adapter runs [schema drift detection](#schema-drift-detection) comparing the existing table to the model's SELECT before adopting; any mismatch fails the run. With `config(on_schema_drift='ignore')`, enforcement depends on the adoption path:
    - **Healthy statement → skip:** the running statement is left untouched and nothing is re-submitted, so **no drift is enforced at all, including columns and SQL logic.** A mismatch is silently tolerated; you must align the model to the existing schema yourself.
    - **Dead/terminal statement → restart:** the INSERT is re-submitted, so a columns-only check still runs, and so does dbt's contract check of the SELECT against the yml `columns` (the INSERT names only the yml columns, so Flink would fill any other table column with NULL); benign options/distribution drift is relaxed.
- **The statement should run the SQL dbt would submit.** Under the default `on_schema_drift='fail'`, a healthy statement must execute the INSERT dbt would submit for the model, apart from comments and whitespace (see [Query Logic Changes](#query-logic-changes)); a statement written by hand rarely does, so adopting it fails the run. For example, dbt's INSERT names the yml columns and selects them from the model's SQL in a subquery, and `ref()` renders a fully qualified, back-quoted name such as `` `env`.`cluster`.`orders` ``. Set `on_schema_drift='ignore'` to adopt it as it is.
- **The yml lists every column, with its type.** Before re-submitting a missing or terminal statement, dbt runs its contract check, whatever `on_schema_drift` is set to: the model's yml `columns` must list every column the SELECT returns, with its `data_type`. If any is missing, the restart fails with dbt's contract error, and nothing writes to the table until the yml is fixed. A healthy statement is skipped without the check under `on_schema_drift='ignore'`; under the default `fail` it gets the same contract check, so a SELECT that has diverged from the yml fails the run.
- **Same `name_prefix`.** The prefix is prepended to `alias` and `statement_name` too, so adoption only finds resources created with the same prefix (or none). A target with a different prefix creates its own copies instead.
- **Names are sanitized.** The `statement_name` you configure is normalized to Flink's constraints (see [Flink Naming Constraints](#flink-naming-constraints)) before lookup, so it must match the existing statement's actual name. Statements already named within those constraints (lowercase alphanumeric + hyphens) match verbatim.

---

### Streaming Source

```sql
-- streaming_source_example.sql

{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'faker.rows.per.second': 1},
) }}

customer_id STRING,
order_total DOUBLE,
order_ts TIMESTAMP(3)
```

Note the model's body is a column-definition list, not a `SELECT` — `streaming_source` has no query to compile.

`streaming_source` creates a connector-backed source table.
It requires `config(connector='...')`; the model SQL defines only the column definitions, with no `SELECT` query.

With this materialization you can, for example, configure a `faker` connector to generate mock data for development
and testing.

See Confluent's [faker sample-data how-to guide](https://docs.confluent.io/cloud/current/flink/how-to-guides/custom-sample-data.html)
for the underlying feature.

#### Streaming Source: Config Options

| Config | Description |
|---|---|
| `connector` (required) | The connector to attach; see the [faker sample-data how-to guide](https://docs.confluent.io/cloud/current/flink/how-to-guides/custom-sample-data.html). |
| `with` | Additional connector options. |
| `distributed_by` | See [Distributed By](#distributed-by). |
| `on_schema_drift` | See [Schema Drift Detection](#schema-drift-detection). |
| `statement_name` | See [Deterministic Statement Names](#deterministic-statement-names). |
| `compute_pool_id` | See [Compute Pool](#compute-pool). |
| `tableflow` | See [Tableflow](#tableflow). |
| `lightning_table` | See [Lightning tables](#lightning-tables). |

#### Streaming Source: Schema Drift / Reconciliation Behavior

If the table already exists and `--full-refresh` is not specified, `streaming_source` runs [schema
drift detection](#schema-drift-detection) against the model's column definitions (there's no SELECT
query to infer a schema from).
Recovery works differently from `streaming_table`: automatic recovery is **not** supported here,
because the CREATE statement also attaches the connector, and Flink doesn't allow re-attaching a
connector to an existing table.
If the connector statement is dead, a plain run follows the normal existing-relation skip path and
logs only the generic relation-already-exists information. You must run with `--full-refresh` (which
drops and recreates the table, permanently deleting its data) to fix it.

#### Streaming Source: Statements Emitted

`streaming_source` submits a single statement:

```sql
CREATE TABLE <relation> (<column definitions>) [DISTRIBUTED BY (...)] WITH (connector = '...', ...)
```

`connector` is merged directly into the `WITH` options. See the
[`CREATE TABLE` connector clause reference](https://docs.confluent.io/cloud/current/flink/reference/statements/create-table.html#connector)
and the
[faker sample-data how-to guide](https://docs.confluent.io/cloud/current/flink/how-to-guides/custom-sample-data.html).
Unlike `CREATE TABLE` statements used in other materializations, this statement doesn't just create a table: it *is* the
connector's ongoing running process, and there's no separate long-running statement behind it.

---

### Table

```sql
-- table_example.sql

{{ config(
    materialized='table',
) }}

select customer_id, count(*) as order_count, sum(price) as lifetime_value
from {{ ref('orders') }}
group by customer_id
```

`table` creates a table via a one-shot `CREATE TABLE ... AS SELECT` (CTAS).
It's the closest analog to a traditional batch-warehouse table: the query runs once, produces a
result, and completes.
If you're new to dbt-confluent, this is the easiest materialization to start with before moving on
to `streaming_table` or `materialized_table`.

See Confluent's [snapshot queries](https://docs.confluent.io/cloud/current/flink/concepts/snapshot-queries.html)
concept page for the underlying execution model.

#### Table: Config Options

| Config | Description |
|---|---|
| `distributed_by` | See [Distributed By](#distributed-by). |
| `on_schema_drift` | See [Schema Drift Detection](#schema-drift-detection). |
| `statement_name` | See [Deterministic Statement Names](#deterministic-statement-names). |
| `compute_pool_id` | See [Compute Pool](#compute-pool). |
| `tableflow` | See [Tableflow](#tableflow). |
| `lightning_table` | See [Lightning tables](#lightning-tables). |
| `ignore_unsupported_config` | See [Validation](#validation). |

#### Table: Schema Drift / Reconciliation Behavior

If the table already exists and `--full-refresh` is not specified, `table` skips creation after
running [schema drift detection](#schema-drift-detection) (columns and `distributed_by`).
Use `--full-refresh` to drop and recreate the table.
This permanently deletes the backing Kafka topic and all of its data.

#### Table: Statements Emitted

`table` submits a single statement:

```sql
CREATE TABLE <relation> [DISTRIBUTED BY (...)] AS (<model SELECT>)
```

The statement runs in Confluent Cloud Flink's
[snapshot execution mode](https://docs.confluent.io/cloud/current/flink/concepts/snapshot-queries.html):
it reads a point-in-time view of its sources via Flink's batch execution mode, and "runs, returns
results, and then exits," rather than running continuously.

See the [`CREATE TABLE` reference](https://docs.confluent.io/cloud/current/flink/reference/statements/create-table.html)
for the full DDL grammar.

---

### View

```sql
-- view_example.sql

{{ config(materialized='view') }}

select customer_id, order_id, price
from {{ ref('orders') }}
where price > 0
```

A view is a named query definition: Flink inlines its SQL into whatever job(s) actually query it, at
those jobs' own execution time, rather than running any compute of its own.
Unlike Kafka-backed materializations, `view` doesn't create a topic that stores data.
Creating a view does reserve a special Kafka topic name, but that topic is metadata-only and never
holds records. This differs from `ephemeral`, which creates no topic at all.

See Confluent's [`CREATE VIEW` reference](https://docs.confluent.io/cloud/current/flink/reference/statements/create-view.html)
for the underlying statement.

#### View: Config Options

Only three dbt-confluent config keys apply to `view`:

| Config | Description |
|---|---|
| `statement_name` | See [Deterministic Statement Names](#deterministic-statement-names). |
| `compute_pool_id` | See [Compute Pool](#compute-pool). |
| `ignore_unsupported_config` | See [Validation](#validation). |

Most other cross-materialization config keys don't apply here: `with`, `distributed_by`,
`tableflow` and `lightning_table`, for example, all require a real Kafka-backed table, and this list isn't exhaustive.
Setting any of dbt-confluent's other config keys on a `view` model fails at compile time; see
[Validation](#validation).

#### View: Statements Emitted

On a first run, `view` creates the view:

```sql
CREATE VIEW <relation> AS (<model SELECT>)
```

On a rerun, it updates the existing view in place, since Flink has no `CREATE OR REPLACE VIEW`:

```sql
ALTER VIEW <relation> AS (<model SELECT>)
```

If the server rejects the new SQL, or the model's enforced contract no longer matches, the run
fails and the existing view is left as it was. Unlike every other materialization on this page,
there is no diffing and no skip-if-unchanged path: every run submits the statement. A downstream
view that uses a column the new SQL removes fails when queried, until it's rebuilt.

With `--full-refresh`, an existing view is dropped and created again instead:

```sql
DROP VIEW IF EXISTS <relation>
CREATE VIEW <relation> AS (<model SELECT>)
```

If that `CREATE VIEW` fails, no view is left until the model is fixed and run again. An enforced
contract is still checked before the drop.

The model's `full_refresh` config has the same effect as the flag. With `full_refresh: true`, set
on the model or for every model (`+full_refresh: true` under `models:` in `dbt_project.yml`),
every rerun drops and creates the view again instead of altering it. The config takes precedence
over the flag: a model with `full_refresh: false` is altered even when `--full-refresh` is passed.

If something other than a view exists under the model's name (for example, the model was a
`table`), it's dropped first and the view created, with or without `--full-refresh`.

These are short-lived, completing statements, not long-running jobs.
See the [`CREATE VIEW`](https://docs.confluent.io/cloud/current/flink/reference/statements/create-view.html),
[`ALTER VIEW`](https://docs.confluent.io/cloud/current/flink/reference/statements/alter-view.html)
and [`DROP VIEW`](https://docs.confluent.io/cloud/current/flink/reference/statements/drop-view.html)
references.

---

### Ephemeral

```sql
-- ephemeral_example.sql

{{ config(materialized='ephemeral') }}

select customer_id, order_id, price
from {{ ref('orders') }}
where price > 0
```

`ephemeral` is a standard dbt CTE-based query fragment.  No adapter-specific code exists for it at
all, so it behaves exactly like dbt-core's built-in `ephemeral` materialization on any other
adapter.  No Kafka topic is created and no Flink statement is submitted; the model's compiled SQL is
inlined as a CTE into every downstream model that `ref()`s it.

Because there's no dbt-confluent
macro in the loop, none of dbt-confluent's config validation (see [Validation](#validation))
applies: setting `with`, `distributed_by`, `connector`, or any other dbt-confluent config key on an
`ephemeral` model is silently ignored rather than rejected.  If multiple downstream models `ref()`
the same `ephemeral` model over a Kafka-backed source, each one inlines and re-plans that source
independently. Flink scans the source once per consumer, not once shared across them.

---

### Function

```sql
-- functions/is_smaller.sql
{{ config(
    language='java',
    artifact_path='udfs/tshirt-sizing.jar',
    path='com.example.my.TShirtSizingIsSmaller',
) }}

-- models/orders_scored.sql
select {{ function('is_smaller') }}(requested_size, in_stock_size) as needs_upsize
from {{ ref('orders') }}
```

A `function` registers a user-defined function (UDF) in Flink from an artifact (a Java JAR or
Python ZIP) in Confluent Cloud, by issuing
`CREATE FUNCTION ... USING ARTIFACT 'confluent-artifact://<artifact_id>'`. The artifact is either one
you uploaded yourself (`artifact_id`) or a local package that dbt uploads for you
(`artifact_path`). dbt orders the function ahead of any model that calls it via
`{{ function('name') }}`.

A function is declared in a file under `functions/`. dbt requires a function to have a body file, but
the `CREATE FUNCTION` statement SQL is auto-generated and the function implementation itself is
encapsulated in an artifact, so the `config()` call is all it contains.

_**Note:** Flink takes the function's signature from the class itself, so dbt's standard `arguments` and `returns` for
[defining UDFs in dbt](https://docs.getdbt.com/docs/build/udfs?version=2#defining-udfs-in-dbt) properties are not required._

#### Function: Config Options

| Config | Description |
|---|---|
| `language` | Required. `java` or `python`. |
| `artifact_id` | An artifact already uploaded to this environment. Exactly one of `artifact_id` and `artifact_path` is required. |
| `artifact_path` | A local package for dbt to upload, relative to the dbt project root: a `.jar` for `java` or a `.zip` for `python`. See [Uploading the artifact](#function-uploading-the-artifact). |
| `path` | Required. The function's Java class name, or its Python module path. |
| `connections` | Optional list of connection names the function may use. |
| `on_configuration_change` | dbt's standard setting for what to do when the live function differs from the config. See [Changing an existing function](#function-changing-an-existing-function). |
| `statement_name` | See [Deterministic Statement Names](#deterministic-statement-names). |
| `compute_pool_id` | See [Compute Pool](#compute-pool). |
| `ignore_unsupported_config` | See [Validation](#validation). |

#### Function: Credentials

Every `function` needs credentials that can use the artifact API, whether it names an `artifact_id`
or an `artifact_path`: `auth: oauth`, a Global API key, or a Cloud API key (a Flink-region key alone
is not enough).  dbt fails with a compile error before running anything if the profile can't. See
[Fine-grained credentials](README.md#fine-grained-credentials).

#### Function: Uploading the artifact

With `artifact_path`, dbt uploads the package as the function's artifact, which needs credentials
that can use the artifact API (`auth: oauth`, or a [Global API key](#tableflow) as for
Tableflow). The artifact is named after the project, the package file's name and the package's
content (`<project>-<file name>-<hash>`, e.g. `shop-udfs-3f2a9c1b`), so it is recognizable in
Confluent Cloud. The file name is without its extension, and characters other than letters, digits,
`_` and `-` become `_`. The hash is the start of a SHA-256 of the project, the full file name and the
package's content.

- Functions that point at the same package file share one artifact: dbt hashes, looks up and uploads
  it once per run, however many functions use it or how many threads build them.
- An unchanged package reuses its artifact, and the function is left alone.
- A changed package is uploaded as a new artifact, and the function is replaced to use it.

dbt assumes the package file doesn't change while a run is in progress. It hashes the file once, and
uploads it later, when the first function that needs it is created or replaced. A package rewritten
in between (for example by a build step running alongside `dbt run`) would be uploaded under the
digest of its earlier contents. The digest is there to avoid repeating work, not to prove what was
uploaded, so dbt doesn't check for this. Finish building packages before starting the `dbt build`.

The artifact's description is a JSON object recording that dbt manages it, the dbt
project that uploaded it, the package's file name (extension included) and its full SHA-256. dbt
finds an existing artifact by that project, file name and SHA-256, not by the artifact's name. An
artifact whose description doesn't have all of them (including one you created by hand under the 
same name) is never reused, and the upload fails with an error saying the name is taken by an
artifact that isn't this package. Delete that artifact if it is no longer needed, or rename the
package file to get a different artifact name. The name carries only a shortened hash of these and
may be truncated, so the description is the complete record.

#### Function: Changing an existing function

Flink UDFs are immutable (no `ALTER` or `CREATE OR REPLACE`), so changing one means dropping and
re-creating it. On each run the materialization compares the live function (via
`DESCRIBE FUNCTION`) to the config (path, language, artifact and connections):

- **Function doesn't exist:** it is created.
- **Function matches the config:** nothing is submitted.
- **Function differs from the config:** what happens is controlled by dbt's standard
  [`on_configuration_change`](https://docs.getdbt.com/reference/resource-configs/on_configuration_change)
  config, and every option names what differs:

| `on_configuration_change` | Behavior when the config differs from the live function |
|---|---|
| `apply` (dbt's default) | Warns, drops the function, and creates it again |
| `continue` | Warns and leaves the existing function in place |
| `fail` | Fails the run without changing anything |

An `artifact_id` is checked before anything is dropped: if the artifact doesn't exist or can't be
looked up, the run fails with the existing function untouched. The check only runs when replacing
an existing function.

If the re-create fails after the drop, dbt tries to create the previous function again from what
it described before dropping. That is best-effort and held in memory only, so a run that is killed
between the drop and the create leaves no function behind. Re-run the build to roll forward.

`--full-refresh` always drops and re-creates an existing function, even if it matches the config,
and `on_configuration_change` doesn't apply to it (that setting governs changes to an existing
function, not a rebuild you asked for).

Dropping a function can break statements that already use it. A running statement keeps the old
function, and a healthy `streaming_table` won't be resubmitted on the next run unless you also
`--full-refresh` it. Since `apply` is the default, set `on_configuration_change` to `fail` or
`continue` wherever consumers can't be updated together with the function, for example for the
whole folder:

```yaml
# dbt_project.yml
functions:
  +on_configuration_change: fail
```

A `connections` entry that isn't fully qualified (`name`, `database.name` or
`catalog.database.name`) is resolved against the function's own catalog and database, both
when comparing and in the emitted `CREATE FUNCTION`. Runs that replace the same function concurrently can interfere with each other.

#### Function: Statements Emitted

`function` submits a single `CREATE FUNCTION` statement when it creates or replaces a function:

```sql
CREATE FUNCTION <relation> AS '<class or module path>' [LANGUAGE PYTHON]
  USING ARTIFACT 'confluent-artifact://<artifact_id>'
  [USING CONNECTIONS (<connection>, ...)]
```

When replacing an existing function (see [Changing an existing function](#function-changing-an-existing-function)),
the `CREATE FUNCTION` is preceded by a `DROP FUNCTION <relation>`. Every run first runs
`DESCRIBE FUNCTION <relation>` to see whether the function exists and compare it to the config.
Nothing else is submitted, so an unchanged function results in no create or drop.

These are short-lived, completing statements, not long-running jobs.
See the [`CREATE FUNCTION` reference](https://docs.confluent.io/cloud/current/flink/reference/statements/create-function.html).

#### Function: Updating a function's artifact

When using the `artifact_path` field to build a function from a package on disk,
the artifact is automatically updated during a `dbt build` when the referenced package has changed.

_Note: A package is distinct by its bytes, not its sources, so rebuilding unchanged sources can still produce
a new artifact (for example from embedded timestamps or file ordering)._

Importantly, dbt never automatically deletes artifacts, because running and stopped statements stay bound to the artifact they were compiled against.
Given the limit of **at most 100 Flink artifacts** (see Confluent's [UDF limitations](https://docs.confluent.io/cloud/current/flink/concepts/user-defined-functions.html#udf-limitations))
per organization, cloud, region and environment, it is important to clean up unused artifacts to avoid hitting the limit.

If every statement that uses the function is in this dbt project, the `sweep_function_artifacts` operation makes cleanup easy:

1. **Build the new artifact**, however you do today, and point your function's `artifact_path` config field to the new file.

2. **Update the functions and the statements that use them**:

   ```bash
   dbt build --select "resource_type:function+" --full-refresh
   ```

   `resource_type:function+` selects every function in the project and everything downstream of
   them. The sweep in step 3 considers the whole project, so refreshing only some functions
   (for example `my_udf+`) leaves the consumers of the others bound to their old artifacts. Each
   function is replaced (uploading its new artifact), then each descendant is rebuilt after it,
   so its statement is resubmitted against the new artifact. For a `streaming_table`, `--full-refresh` drops and
   recreates the table and deletes its old statement first, so the table's data and state start
   over. See [Statement Lifecycle](#statement-lifecycle).

3. **Delete the old artifacts**, once nothing is bound to them any more:

   ```bash
   dbt run-operation sweep_function_artifacts                       # list only
   dbt run-operation sweep_function_artifacts --args '{delete: true}'  # delete
   ```

   This targets artifacts this project uploaded (those carrying its `managed_by` marker) that no
   function uses, according to `INFORMATION_SCHEMA.ROUTINES`. Without `delete: true` it only lists
   them. Artifacts that another project or you uploaded are never listed or deleted. Every delete
   is attempted, and any failures are reported at the end.

   **"Unused by a function" doesn't mean "unused".** The operation can't see statements, so only
   delete after step 2 has recreated them, and never while a `dbt run` is in progress (an artifact
   it has just uploaded may not have its function yet).

**For artifacts that are managed outside of dbt** (referenced by `artifact_id`), cleanup is completely manual,
but the same principles apply. Always follow the same procedure:

- Upload new artifacts first.
- Resubmit any statements to ensure they pick up the new artifact.
- Remove the old artifact only after all statements have been resubmitted.

**Limiting the scope of the sweep.** For more explicit control over what artifacts the sweep will
consider as candidates for removal, you can list the artifacts ahead of time and provide that
list - possibly modified - back to the sweep command:

```bash
# Writes target/confluent_function_artifacts.json
dbt run-operation list_function_artifacts

# Resubmit all statements downstream of the updated functions
dbt build --select resource_type:function+ --full-refresh

# Drop any unreferenced artifacts that existed before the 'dbt build' was run
dbt run-operation sweep_function_artifacts \
  --args '{delete: true, list_file: target/confluent_function_artifacts.json}'
```

`list_function_artifacts` will print the details of all live artifacts used by this project,
including information about which functions refer to which artifacts. The same information is
written to a JSON file for later processing.

Passing the JSON file back to the `sweep_function_artifacts` operation limits the sweep to the
artifacts mentioned in the file. The sweep operation will still refuse to delete any artifacts
that are referenced by a function or are not managed by the dbt project. So it is not guaranteed
that all artifacts in the list file are deleted, but rather that no artifact that isn't in the
file will be deleted.

---

## Model Configuration

This section contains documentation for configuration options that apply to multiple materializations.
Each per-materialization section links back to the specific subsections below that it supports.

### Validation

Setting a dbt-confluent config key on a materialization that doesn't use it fails the run immediately with a clear error, rather than silently doing nothing. For example, `config(materialized='table', statement_properties={...})` fails at compile time (`statement_properties` is only read by `streaming_table` and `materialized_table`), instead of the value being silently ignored.

This only ever checks dbt-confluent's own config keys (`with`, `distributed_by`, `connector`, `on_schema_drift`, `statement_name`, `compute_pool_id`, `statement_properties`, `start_mode`, `tableflow`, `lightning_table`, `language`, `artifact_id`, `artifact_path`, `path`, `connections`, `ignore_unsupported_config`) against the materialization you're using. Any other config key, including your own custom keys read by your own hooks or macros, is never inspected and never affected by this check.

If a key name genuinely collides with one of dbt-confluent's own (an unlikely but possible coincidence), opt it out per model with `ignore_unsupported_config`:

```sql
{{ config(
    materialized='table',
    statement_properties={'my_custom_key': 'value'},  -- not really ours; used by a custom macro
    ignore_unsupported_config=['statement_properties'],
) }}
```

`ignore_unsupported_config` takes a list of specific key names, not a blanket on/off switch. Opting out of one false positive doesn't also suppress a real mistake on a different key in the same model.

### Tableflow

```sql
-- tableflow_example.sql

{{ config(
    materialized='table',
    tableflow={
        'table_formats': ['ICEBERG'],
        'storage': {'kind': 'Managed'},
        'config': {
            'retention_ms': 604800000,
            'error_handling': {
                'mode': 'LOG',
                'target': 'error_log',
            },
        },
    }
) }}

select order_id, customer_id, price from {{ ref('orders') }}
```

[Tableflow](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html) materializes the Kafka topic backing a Flink table as an Apache Iceberg and/or Delta Lake table in object storage.

That table can be [queried by external engines](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/query-engines/overview.html) like Snowflake and Trino, and by [Confluent Cloud Flink itself](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/query-engines/query-with-flink.html) via a [snapshot query](https://docs.confluent.io/cloud/current/flink/concepts/snapshot-queries.html) (the same mechanism [`table`](#table) uses).

A Tableflow configuration can be added to any materialization that owns a real Kafka-backed table ([`table`](#table), [`streaming_table`](#streaming-table), [`streaming_source`](#streaming-source), [`materialized_table`](#materialized-table)) and supports the following fields:

> **dbt can only turn Tableflow on.** There is no config to turn it off in place yet. If you don't want Tableflow on a model, don't mention `tableflow` in its config at all: `tableflow=false` and `tableflow={}` are both compile errors. (`false` is reserved: a future release will use it to turn Tableflow off.) To end Tableflow on a model that has it, remove the config and `--full-refresh` the model (destructive: it drops the table and its data); see [Turning Tableflow off](#turning-tableflow-off).

Tableflow is reconciled on every run. The adapter creates it when it is absent, patches changes in
place when possible, and disables and re-enables it when a storage change requires recreation.
If Tableflow is in `FAILED`, the run warns about that state even when there is no configuration
patch to send.

The config is validated before any DDL runs, so a malformed `tableflow` (`true` or any non-mapping, an unknown key, a missing `table_formats` or `storage`, an invalid format or storage kind) fails before a table is created, and before a `--full-refresh` drops the existing one.

<table>
<tr><th>Field</th><th>Description</th></tr>
<tr>
  <td><code>table_formats</code> (required)</td>
  <td><code>'ICEBERG'</code>, <code>'DELTA'</code>, or a list containing either or both (<code>['DELTA', 'ICEBERG']</code>).</td>
</tr>
<tr>
  <td><code>storage</code> (required)</td>
  <td>

A variant distinguished by the `kind` key (see the [storage configuration guide](https://docs.confluent.io/cloud/current/topics/tableflow/concepts/tableflow-storage.html)):

- Confluent-managed storage:
  ```python
  { 'kind': 'Managed' }
  ```
- Bring-your-own S3 bucket:
  ```python
  { 'kind': 'ByobAws',
    'bucket_name': '...',
    'provider_integration_id': '...' }
  ```
- Customer-owned Azure Data Lake Storage Gen2.
  ```python
  { 'kind': 'AzureDataLakeStorageGen2',
    'storage_account_name': '...',
    'container_name': '...',
    'provider_integration_id': '...' }
  ```
- Bring-your-own Google Cloud Storage bucket:
  ```python
  { 'kind': 'GoogleCloudStorage',
    'bucket_name': '...',
    'provider_integration_id': '...' }
  ```

    </td>
</tr>
<tr>
  <td><code>config</code> (optional)</td>
  <td>

A mapping with various tableflow topic-level configuration settings:

- `retention_ms` - (optional) non-negative integer or digit-only numeric string controlling snapshot retention.
- `data_retention_ms` - (optional) non-negative integer or digit-only numeric string controlling data retention.
- `error_handling` - (optional) A variant type field that specifies how errors are handled:
  |Variant|Function|
  |---|---|
  |`{ 'mode': 'SUSPEND' }`|Suspends materialization (the default).|
  |`{ 'mode': 'SKIP' }`|Skip and continue.|
  |`{ 'mode': 'LOG', 'target': '...' }`|Logs the error and continues. `target` defaults to 'error_log'.|

  </td>
</tr>
</table>

**Known Limitations:**

- Confluent Cloud enforces a grace period of up to 1 hour when switching from external to managed storage.
  - Attempting this change will succeed in disabling the external storage, but will fail (with a clear error message) trying to re-enable it before the grace period expires.
  - Re-run the model after waiting for the grace period to pass (instructions will be provided in the dbt run output),
    or use `--full-refresh` to drop the table entirely (including the data resident on the Kafka topic) and rebuild from scratch immediately.
- Tableflow's control-plane routes require one of:
  - `auth: oauth`.
  - A Global API key (`global_api_key` / `global_api_secret`).
  - A Tableflow API key (`tableflow_api_key` / `tableflow_api_secret`) together with either `database_kafka_cluster_id` (the `lkc-...` id of the `schema`, or `dbname`, cluster) or a Cloud API key (`cloud_api_key` / `cloud_api_secret`) that looks the cluster id up, since a Tableflow key can't look it up itself.
  - A Flink-region key, or a Cloud key alone, is not enough. dbt checks this before running any statement for a model that sets `tableflow`, and fails with a compile error if the profile can't use Tableflow.
  - If you previously ran your models with only the flink API key configured, you may need to generate a new key for Tableflow.
  - Note that a global API works for the Flink APIs as well, so you do not need to provide both.

#### Turning Tableflow off

dbt can't yet turn Tableflow off in place. dbt can only turn it on, and no value of the config turns it off:

- To not use Tableflow on a model, leave `tableflow` out of its config entirely.
- `tableflow=false` is a compile error. `false` is reserved for turning Tableflow off in a future release, so it is refused now rather than accepted and silently ignored.
- `tableflow={}` is a compile error, since it configures nothing.
- The same goes for a project-level default (`+tableflow` in `dbt_project.yml`): it reaches every model it covers, and `false` can't carve one out, so scope it to just the models that want Tableflow.

Removing `tableflow` from a model that had it only stops dbt managing Tableflow: if it is already enabled on the topic, it keeps running. There are two ways to actually turn it off:

1. **Remove the config, then run the model with `--full-refresh`.** This is the way to do it from dbt, and it is destructive: the table and its Kafka topic are dropped, with all their data, and the table is recreated without Tableflow. Deleting the topic is what removes the enablement. (If `tableflow` is still in the config, the same `--full-refresh` recreates the table and enables Tableflow again.)
2. **To keep the table and its data, disable Tableflow outside dbt** (the Confluent Cloud console, CLI or API), and remove the `tableflow` config from the model before the next run. Otherwise that run enables it again.

### Lightning tables

```sql
{{ config(materialized='table', lightning_table=true) }}                                   -- description := the model's `description`
{{ config(materialized='table', lightning_table={'description': 'Orders, for lookups'}) }} -- explicit override
```

A lightning table (RTCE) is enabled on the Kafka topic behind a model. It can be added to any materialization that owns a real Kafka-backed table ([`table`](#table), [`streaming_table`](#streaming-table), [`streaming_source`](#streaming-source), [`materialized_table`](#materialized-table)). Its only setting is a description.

> **dbt can only turn a lightning table on.** There is no config to turn it off in place yet. If you don't want a lightning table on a model, don't mention `lightning_table` in its config at all: `lightning_table=false` and `lightning_table={}` are both compile errors. (`false` is reserved: a future release will use it to turn the lightning table off.) To end a lightning table on a model that has one, remove the config and `--full-refresh` the model (destructive: it drops the table and its data); see [Turning a lightning table off](#turning-a-lightning-table-off).

- `true` uses the model's dbt `description`. A mapping with an explicit `description` uses that instead, and an explicit one that is blank (empty or only whitespace) is a compile error: it is never replaced by the model's. `description` is the only key a mapping may contain; any other key is a compile error.
- The description must be 1 to 2048 characters and not blank. Leading and trailing whitespace is trimmed before the checks and before it is sent, so the newline a YAML `>` or `|` block ends with is dropped, and a description that differs from the live one only by surrounding whitespace never triggers an update. The text itself is never truncated: too long, or missing, is a compile error saying how to fix it.

It is reconciled on every run: enabled when absent (this can take a few minutes), updated when the description differs from the live one, and otherwise left alone. A lightning table that already matches its config but is `FAILED` or `DEGRADED` (still queryable, but updates may be delayed) only makes the run warn. So does an enable or update that leaves it `DEGRADED`, since the table exists and can be queried. The run fails when enabling or updating doesn't succeed: an enable that ends `FAILED` or isn't queryable within a few minutes, or an update to a `FAILED` lightning table. On `--full-refresh` of a model that sets `lightning_table`, it is disabled before the table is dropped and re-enabled after the recreate.

The config is validated before any DDL runs, so a name or description the API rejects fails before a table is created. A lightning table's name must start with a letter and contain only letters, digits and underscores; set the model's `alias` if yours doesn't. (A `name_prefix`'s hyphens are already turned into underscores.)

**Credentials and scope:**

- Requires `auth: oauth`, a Global API key, or a Cloud API key (`cloud_api_key` / `cloud_api_secret`). A Flink-region or Tableflow key is not enough. See [Fine-grained credentials](README.md#fine-grained-credentials).
- The cloud and region must be known: set `cloud_provider` and `cloud_region` if you use a private-networking `endpoint` that isn't a standard `flink.<region>.<cloud>[.private].confluent.cloud` host. This is checked before any DDL, so a `--full-refresh` never disables and drops a lightning table it then can't re-enable.
- The model must be in the profile's `database` and `schema`, since calls always target that environment and the Kafka cluster behind the `schema`.

#### Turning a lightning table off

dbt can't yet turn a lightning table off in place. dbt can only turn it on, and no value of the config turns it off:

- To not use a lightning table on a model, leave `lightning_table` out of its config entirely.
- `lightning_table=false` is a compile error. `false` is reserved for turning the lightning table off in a future release, so it is refused now rather than accepted and silently ignored.
- `lightning_table={}` is a compile error, since it configures nothing.
- The same goes for a project-level default (`+lightning_table` in `dbt_project.yml`): it reaches every model it covers, and `false` can't carve one out, so scope it to just the models that want one.

Removing `lightning_table` from a model that had it only stops dbt managing the lightning table: if it is already enabled on the topic, it keeps running. There are two ways to actually turn it off:

1. **Remove the config, then run the model with `--full-refresh`.** This is the way to do it from dbt, and it is destructive: the table and its Kafka topic are dropped, with all their data, and the table is recreated without the lightning table. Deleting the topic is what removes the enablement. (If `lightning_table` is still in the config, the same `--full-refresh` recreates the table and enables the lightning table again.)
2. **To keep the table and its data, disable the lightning table outside dbt** (the Confluent Cloud console, CLI or API), and remove the `lightning_table` config from the model before the next run. Otherwise that run enables it again.

### Distributed By

Confluent Flink lets you control how a table's rows are distributed across Kafka partitions with a `DISTRIBUTED BY HASH(...) INTO N BUCKETS` clause in the `CREATE TABLE` DDL.
The adapter exposes this through a `distributed_by` config on [`table`](#table), [`streaming_table`](#streaming-table), [`streaming_source`](#streaming-source), and [`materialized_table`](#materialized-table) models:

```sql
{{ config(
    materialized='streaming_table',
    distributed_by={'columns': ['order_id'], 'buckets': 4}
) }}
select order_id, customer_id, price from {{ ref('orders') }}
```

This renders as:

```sql
CREATE TABLE `orders_by_id` (...)
DISTRIBUTED BY HASH(`order_id`) INTO 4 BUCKETS
WITH (...)
```

**Known Limitations:**

- The `distributed_by` configuration cannot be altered without recreating the topic.
  - The underlying [ALTER TABLE](https://docs.confluent.io/cloud/current/flink/reference/statements/alter-table.html) statement itself does not allow updating this setting.
  - This is important because changing the distribution settings can invalidate all data already written to the topic.


#### Fields

|Field|Description|
|---|---|
|`columns`| (required) - non-empty list of column names used to compute the hash|
|`buckets`| (optional) - positive integer; omit to let Confluent Cloud choose|

#### Validation

The adapter validates the config at the start of each materialization run and raises a clear compile error if any of the following hold:

- `distributed_by` is not a mapping
- `columns` is missing, empty, a string, or contains non-string / empty entries
- A column name contains a backtick (Flink identifiers can't escape backticks)
- `buckets` is set but isn't a positive integer (rejects `0`, negatives, floats, strings, booleans)
- The mapping has any key other than `columns` or `buckets` (catches typos like `'strategy': 'range'`)

**Important:** Flink requires that the distribution columns appear at the **beginning** of the table's column schema, and in the **same order** as listed in `columns`. The adapter does not validate this (it would require parsing the model SQL). Flink will reject the `CREATE TABLE` at submission with `Key columns must appear at the beginning of the table schema. Also, DISTRIBUTED BY key names must be in the same order as the key schema columns.`

Practical implication for each materialization:
- `table` and `streaming_table`: list the distribution columns first in the model's `SELECT`.
- `streaming_source`: declare the distribution columns first in the column-definition list.

```sql
-- ❌ Rejected by Flink — `customer_id` is the distribution key but appears second
{{ config(distributed_by={'columns': ['customer_id']}) }}
select order_id, customer_id, price from {{ ref('orders') }}

-- ✅ Accepted — `customer_id` is first
{{ config(distributed_by={'columns': ['customer_id']}) }}
select customer_id, order_id, price from {{ ref('orders') }}
```

Flink only supports the `HASH` distribution strategy today, so the adapter always emits `HASH(...)`. See the [Flink CREATE TABLE documentation](https://docs.confluent.io/cloud/current/flink/reference/statements/create-table.html#distributed-by-clause) for details.

### Statement Properties

Set Flink SET-style statement properties, such as `sql.tables.scan.idle-timeout`, with the `statement_properties` config, available on the [`streaming_table`](#streaming-table) and [`materialized_table`](#materialized-table) materializations:

```sql
{{ config(
    materialized='streaming_table',
    statement_properties={'sql.tables.scan.idle-timeout': '30 s'},
) }}
```

See the [SET Statement](https://docs.confluent.io/cloud/current/flink/reference/statements/set.html) documentation for all [available options](https://docs.confluent.io/cloud/current/flink/reference/statements/set.html#available-set-options).

This is different from `with`: `with` sets table-level WITH-clause options baked into the `CREATE TABLE` DDL, while `statement_properties` sets properties on the statement that runs the model's query: `streaming_table`'s long-running `INSERT INTO ... SELECT`, or `materialized_table`'s `CREATE OR ALTER MATERIALIZED TABLE ... AS SELECT`. The value is a dict of `string -> string|int|bool`.

Three keys are reserved for use by the driver - `sql.current-catalog`, `sql.current-database`, and `sql.snapshot.mode` (derived from the statement's execution mode). Setting any reserved properties yourself fails the run with a "reserved system property" error. Confluent Cloud Flink performs the validation of all the provided values at statement planning time.

Changing `statement_properties` on an existing, healthy `streaming_table` takes effect **only** on the next `--full-refresh` or statement restart. A running statement keeps its original properties, since (like `compute_pool_id`) they're a property of the statement, not the table, and aren't part of drift detection. `materialized_table` has no such lag: every run resubmits a fresh `CREATE OR ALTER` statement under a new per-run name (see [Deterministic Statement Names](#deterministic-statement-names)), so a changed value takes effect on the very next run.

### Compute Pool

By default, every statement runs on the compute pool configured in your profile (`compute_pool_id`). You can override the pool per model, for example to isolate a heavy model or to manage resources, with the `compute_pool_id` config, available on every materialization that submits a statement: [`table`](#table), [`view`](#view), [`materialized_table`](#materialized-table), [`streaming_table`](#streaming-table), and [`streaming_source`](#streaming-source).

```sql
{{ config(materialized='streaming_table', compute_pool_id='lfcp-abc123') }}
```

The override applies to all statements a model submits (DDL, the long-running INSERT, and metadata/drift-check queries). The pool must exist in the same environment and region as the profile, and the API key used must have access to it; Confluent Cloud validates this at submission time. When `compute_pool_id` is omitted, the profile default is used. If the profile sets no default pool either, Confluent Cloud Flink runs the statement on the environment+region default pool.

Pool changes take effect per materialization: `view` and `materialized_table` submit fresh
statements on every run and use a changed pool immediately; `table` uses the new pool on its next
CTAS, which requires `--full-refresh`; running `streaming_table` and `streaming_source` statements
are not migrated. A `streaming_table` requires a restart or `--full-refresh`; a `streaming_source`
requires `--full-refresh` because its connector statement cannot be reattached to the existing table.

For recoverable `streaming_table` models, statement recovery and cleanup (see [Statement Lifecycle](#statement-lifecycle)) operate by statement name and are pool-agnostic: the statement is found, inspected, and, when dead, resubmitted on the model's configured pool regardless of the profile default.

Changing `compute_pool_id` on an existing, healthy running statement does not migrate that statement,
since the pool is a property of the statement (not the table) and isn't part of drift detection.

#### Per-environment pools in CI/CD

The same model is often deployed to different compute pools across environments (dev / staging / prod) or regions. Rather than hard-coding a pool, inject it at deploy time with an environment variable:

```sql
{{ config(materialized='streaming_table', compute_pool_id=env_var('FLINK_COMPUTE_POOL')) }}
```

Your CI/CD pipeline sets `FLINK_COMPUTE_POOL` (and typically `statement_name`) per target, keeping a single Git source of truth.

## Common Mechanics

Background on adapter behavior that spans multiple materializations.

### Schema Drift Detection

**Scope:** this only applies to [`table`](#table),
[`streaming_table`](#streaming-table), and
[`streaming_source`](#streaming-source), the materializations that still use a
drop-and-recreate-or-skip lifecycle. [`materialized_table`](#materialized-table)
doesn't use this at all; Flink reconciles the table definition natively instead (see [Evolution /
State Impact](#materialized-table-evolution--state-impact)), which is the direction this adapter is
moving toward. `view` and `ephemeral` have no persistent schema to check.

When a table already exists and `--full-refresh` is not specified, the adapter performs drift detection before skipping creation.
The check compares **columns** and **`distributed_by`** for all applicable materializations, plus
**WITH options** for `streaming_table` and `streaming_source`, in a single pass and raises one
error listing every violation, so you don't have to fix them one at a time.
To rebuild the model to reflect the local configuration, use `--full-refresh` to recreate the model from scratch.

Drift detection also detects when the existing relation is a **materialized table** (a reverse materialization switch) and fails with dedicated guidance instead of a drift list; see [Switching materializations](#materialized-table-switching-materializations). (`materialized_table` models themselves do not use drift detection; Flink reconciles the re-asserted definition instead. See [Materialized Table](#materialized-table).)

To check a `table` or `streaming_table`, the adapter submits two Flink `sql.dry-run` statements: one for the SQL that stands for the table's columns, and `SELECT * FROM` the existing table. For a `streaming_table`, or a `table` with an enforced contract, that SQL is the yml `columns` as `SELECT CAST(NULL AS <data_type>) AS <name>, ...` (see [Tables built from yml columns](#tables-built-from-yml-columns)); for any other `table` it's the model's SELECT. Flink validates and plans each query and answers with its result schema without running it or storing a statement, so there is nothing to clean up. The adapter compares the two schemas' column types as Flink reports them, with two adjustments for what a table stores. Top-level nullability is ignored, so, for example, a `streaming_table` column declared `not_null` in yml and fed by a nullable source column doesn't drift. And the model's `CHAR` or `VARCHAR` MAP keys and `MULTISET` elements pass if they fit in the table's, ignoring nullability: a `VARCHAR` at least as long, or the same `CHAR`. An Avro or JSON table (the default) stores any string key or element as `VARCHAR(2147483647) NOT NULL`, which every one fits in, while a Protobuf table (`'value.format' = 'proto-registry'`) keeps the declared type. So on a Protobuf table a longer `VARCHAR` key or element, or a different `CHAR` length, is drift, but a shorter `VARCHAR` isn't reported, since the table still holds every value; run with `--full-refresh` to rebuild the table with the new type. Nullability inside an `ARRAY`, `MULTISET`, `MAP` or `ROW` is compared, except at a string MAP key or `MULTISET` element. A column that `SELECT *` doesn't return, such as a `VIRTUAL` metadata column added to the table by hand, isn't compared. Before the dry-runs, the adapter issues one `UNION ALL` query against `INFORMATION_SCHEMA.TABLES` and `TABLE_OPTIONS` for the existing table's WITH options and distribution (adding its distribution columns from `INFORMATION_SCHEMA.COLUMNS` when `distributed_by` is set), so a Flink materialized table, or a table dropped outside dbt, gets its own error before any dry-run is submitted.

#### Tables built from yml columns

A `streaming_table`, or a `table` with an enforced contract, is created from the yml `columns`, so the table stores their `data_type` values, whatever types the SELECT's expressions have. For these tables drift means the table no longer matches the yml, so the check compares the existing table with the yml, and leaves the SELECT out of that comparison:

- A SELECT whose type differs from the yml's in length, precision or nested nullability, such as a `DECIMAL(10, 2)` expression for a `decimal(12,2)` column, isn't drift as long as dbt's contract check accepts it, which compares base type names only. An unchanged model re-runs clean.
- Changing only a yml `data_type` is drift, and the message names the new yml type as `expected`.
- Adding a column to, or removing one from, the yml is drift.

The SELECT is checked against the yml by dbt's own contract check, which a model that is built runs as part of its DDL. A model that is skipped builds nothing, so the adapter runs the contract check on the skip path too, after the drift check. A SELECT that adds a column the yml doesn't declare, or leaves one out, fails the run with a contract error that names the column (`missing in contract`, or `missing in definition`), and it fails unless `on_schema_drift='ignore'`, which skips the check like every other drift check on a skip. A change to the SELECT's type behind an unchanged yml type is not schema drift, though a running `streaming_table` still reports it as [SQL logic drift](#query-logic-changes).

The dry-runs evaluate the SELECTs in the mode the model is built in, whatever the profile's or the model's `execution_mode`: snapshot for `table` (its `CREATE TABLE ... AS SELECT` runs in `snapshot_ddl`), and `streaming_query` for `streaming_table` (its `INSERT` runs as a streaming query). So a `table` whose SELECT only works as a streaming query fails the drift check, just as its `--full-refresh` fails. A dry-run that fails (for example, invalid SQL) fails the run.

The adapter falls back to a short-lived temporary table (named `__dbt_tmp_schema_check_<model>`) where the dry-runs can't stand in for it: for `streaming_source`, whose column definitions aren't a SELECT, and when a dry-run reports no result schema or duplicate column names. The fallback compares `INFORMATION_SCHEMA` `FULL_DATA_TYPE` values, as before, against a temp table in the default (Avro) format, so on that path a Protobuf table's string MAP key or `MULTISET` element still reports drift. For `table` and `streaming_table`, the temp table is created from the model's SELECT query; for `streaming_source`, from the model's column definitions (without the connector). The metadata query described above runs first on this path too; after the temp table is created, a second query reads the temp table's and the existing table's columns from `INFORMATION_SCHEMA.COLUMNS`. The temp table is dropped in the adapter's post-model hook, which dbt invokes even when the materialization fails (e.g. when drift is detected), so a run that raises after creating the temp table doesn't leak it. As a backstop for runs that die hard (killed process, lost connectivity) before the hook runs, the temp table name is deterministic per model and the next drift check reclaims any leftover: the fallback drops it before creating a new one, and the dry-run path schedules it for dropping in the post-model hook.

#### Configuration

Control drift detection behavior with the `on_schema_drift` config:

```sql
{{ config(
    materialized='table',
    on_schema_drift='fail'  -- 'fail' (default) or 'ignore'
) }}
```

**Options**:
- `fail` (default) - Raise an error if schema drift is detected
- `ignore` - Skip drift detection entirely, including the `streaming_table` SQL logic check; always skip if the table exists.

**Example**:
```sql
-- Disable drift detection for a specific model
{{ config(
    materialized='streaming_table',
    on_schema_drift='ignore'
) }}
select * from {{ ref('source') }}
```

#### Column Drift
- **table, streaming_table**: Compares the existing table's column names and data types with the SELECT query's, both resolved by dry-runs (or, with the temp-table fallback, from `INFORMATION_SCHEMA`). For a table built from yml columns, it compares them with the yml's instead (see [Tables built from yml columns](#tables-built-from-yml-columns)). Raises an error if columns are added, removed, renamed, or if data types change. Column reordering is allowed: a `streaming_table`'s INSERT writes its columns by name (see [Streaming Table](#streaming-table)), and a `table` keeps its existing column order until it's rebuilt.
- **streaming_source**: Compares existing column names and data types with the column definitions in the model SQL. Raises an error if columns are added, removed, renamed, or if data types change. Uses a temporary table to infer schema from SQL column definitions.

#### Distribution Drift
Compares the user-specified `config(distributed_by={...})` against the existing distribution from `INFORMATION_SCHEMA.TABLES` and `INFORMATION_SCHEMA.COLUMNS`. Raises an error if the column list or column order differ, or if the bucket count differs when it was explicitly specified.

**Important limitation**: As with WITH options, the adapter only verifies what the user explicitly requested. If `distributed_by` is unset, drift detection is skipped entirely, because Confluent assigns a default distribution (typically derived from the primary key) to every Kafka-backed table, and INFORMATION_SCHEMA does not distinguish user-specified from auto-assigned distribution. Note that you cannot truly *remove* a distribution: every Kafka-backed table has one. To stop the adapter from comparing against a previously-set `distributed_by`, drop the config and use `--full-refresh` to recreate the table. Confluent will then assign its default distribution.

#### WITH Options Drift
Compares existing `WITH` options against the model's `config(with={...})`. Raises an error if any configured option value has changed. For `streaming_source`, the mandatory `config(connector='...')` is included in this comparison (it is rendered as the `connector` WITH option), so changing the connector is detected as drift.

Values are compared by what they mean, not as exact strings, since Flink doesn't always report a value the way the model wrote it. A duration or a size can be written in any unit Flink accepts: `'7 days'`, `'168 h'` and `'604800000'` all match the `7 d` that Flink reports, and `'1024 mb'` matches `1 gb`. Flink returns durations in whole milliseconds (rounded down), so `'1500 µs'` matches the `1 ms` reported by Flink. Case is ignored, so `'COMPACT'` matches `compact`.

**Limitations**: the adapter doesn't know what kind of value each option holds, so some changes are not detected:

- Case is ignored, so a change that only alters the case of a value (for example a Schema Registry subject name, or a faker expression) is not detected.
- A value in the form Flink reports a duration or size in (a whole number, a space, then `ms`, `s`, `min`, `h`, `d`, `bytes`, `kb`, `mb` or `gb`) is compared as one, even when the option holds text. Changing a faker expression from `'1 h'` to `'60 min'` is not detected.

Use `--full-refresh` to apply such a change.

**Important limitation**: The adapter only verifies that user-specified options exist with the correct values. It does **not** detect when options are removed from the config, because connectors may add default options automatically (e.g., `fields.*.expression` from the faker connector), and we cannot distinguish between user-specified and auto-generated options.

**Example of undetected drift**:
```sql
-- Initial config
config(with={'changelog.mode': 'upsert'})

-- Changed to (option removed)
config(with={})

-- Result: The table still has changelog.mode=upsert, but dbt will skip (no error)
```

If you need to change or remove WITH options, use `--full-refresh` to drop and recreate the table.

#### Query Logic Changes

For a `streaming_table`, the adapter compares the INSERT its running statement executes (Confluent
stores it exactly as submitted) with the INSERT dbt would submit for the model now, so a change to
the query logic is caught even when the columns stay the same:

```sql
-- Initial model
select order_id, round(price, 2) as price from {{ ref('source') }}

-- Changed to (different rounding)
select order_id, round(price, 4) as price from {{ ref('source') }}

-- Result: SQL logic drift; the run fails under on_schema_drift='fail' (the default)
```

**What's ignored.** Comments (`--`, `//`, `/* */`, dbt's query comment included) and whitespace,
indentation and line breaks. A SQL hint (`/*+ ... */`) isn't a comment: Flink applies it, so it's
compared, apart from comments and whitespace inside it.

**What's still reported.** Any other change to the SQL dbt would submit for the model, even one
that doesn't change the result: for example, the case of keywords or names, reordering the SELECT's
columns or the yml's, or a change that comes from a macro, a package or a dbt upgrade rather than
from editing the model. A model whose SQL differs on every run (for example, it uses
`run_started_at`) is reported every time; set `on_schema_drift='ignore'` on it.

**What isn't checked.** `on_schema_drift='ignore'` models; `--empty` and `--sample` runs (they
rewrite the model's `ref()`s and `source()`s); and a missing or terminal statement, which is
re-submitted with the model's current SQL. Changes the SQL text doesn't show, such as
`statement_properties` or `compute_pool_id`, aren't compared either.

**When drift is reported**, the error shows both statements as written: the running one as
Confluent stores it, and the one dbt would submit now. A running statement can't be changed in
place. To apply the model's SQL, run with `--full-refresh`; this deletes the table's topic and its
data. To keep the running statement instead, set `on_schema_drift='ignore'` on the model; this also
turns off its column and options drift checks.

**Upgrading.** Earlier versions didn't compare SQL, so a `streaming_table` whose running statement
doesn't match what dbt would submit now fails its first run after the upgrade: for example, one
edited without `--full-refresh`, one deployed before 0.5.0 (its INSERT had a different form), or
one adopted with different SQL.

`table` models don't detect query logic changes: their statement is gone once the snapshot
finishes, so there's nothing to compare. Use `--full-refresh` after changing a `table`'s logic.

#### When Drift is Detected
If drift is detected, the run will fail with a compilation error. Use `--full-refresh` to drop and recreate the table with the new schema or options. For SQL logic drift on a `streaming_table`, see [Query Logic Changes](#query-logic-changes).

### Deterministic Statement Names

Each materialization that submits statements creates Flink statements with deterministic names derived from the dbt project and model names. `ephemeral` submits no statement and therefore has no statement name:

```
{name_prefix}{statement_name_prefix}{project_name}-{model_name}
```

Both prefixes come from the profile: `statement_name_prefix` defaults to `dbt-`, and the optional `name_prefix` is empty unless set (see [Sharing an environment](README.md#sharing-an-environment)), giving `dbt-{project}-{model}` by default. For `streaming_table`, which creates two statements (a DDL and an INSERT), the DDL gets a `-ddl` suffix: `dbt-{project}-{model}-ddl`.

`materialized_table` differs in two ways. Its defining `CREATE OR ALTER` statement completes immediately, since it is not a long-running maintainer (Flink maintains the table server-side), so the adapter reaps it like any other bounded statement; a failed submission is left in place for debugging (Confluent purges terminal statements after ~30 days). And each run submits under a unique per-run name (`dbt-{project}-{model}-{invocation_id}`), so a re-assert can never collide (409) with a statement lingering from a previous run.

#### Flink Naming Constraints

Flink statement names must contain only lowercase alphanumeric characters and hyphens, start with an alphanumeric character, and be at most 100 characters long. The adapter sanitizes names automatically:

- Illegal characters (including underscores) are replaced with hyphens
- A 6-char MD5 hash suffix is appended when characters are replaced, to avoid collisions (e.g. `my_model` and `my.model` produce different names)
- Names exceeding 100 characters are truncated with a 6-char hash suffix

#### Custom Statement Names

Override the generated name with the `statement_name` config:

```sql
{{ config(materialized='streaming_table', statement_name='my-custom-name') }}
```

`statement_name_prefix` is not applied to it, but `name_prefix`, when set, is: `{name_prefix}my-custom-name`.

#### Statement Lifecycle

On `--full-refresh`, the adapter deletes existing statements before dropping and recreating the table. When no relation exists, orphaned statements are also cleaned up.

For `streaming_table`, the adapter additionally checks the long-running INSERT statement on every re-run. If the statement is missing (e.g. the process crashed between DDL and DML, or the statement was deleted externally) or in a terminal phase (`COMPLETED`, `STOPPED`, `FAILED`, `DELETED`), `dbt run` resubmits **only the INSERT** under the same deterministic name. The table and its topic state are preserved, and no `--full-refresh` is required. A `RUNNING` statement, in-flight transitions (`PENDING`, `STOPPING`, `DELETING`), and `DEGRADED` are treated as healthy: the adapter does not interrupt them.

For `streaming_source`, automatic recovery is **not** supported: the CREATE statement also attaches the connector, and Flink does not allow re-attaching a connector to an existing table. If the connector statement is dead, run with `--full-refresh` (which drops and recreates the table). Tracked as a follow-up.

### Hooks

[`pre_hook` and `post_hook`](https://docs.getdbt.com/reference/resource-configs/pre-hook-post-hook) run for every model-building materialization ([`materialized_table`](#materialized-table), [`streaming_table`](#streaming-table), [`streaming_source`](#streaming-source), [`table`](#table), [`view`](#view), [`function`](#function)) and for seeds. [`ephemeral`](#ephemeral) and tests run none, as in dbt.

Hooks run on every path, including when a run skips the model because nothing needs doing (an existing `table`, `streaming_table` or `streaming_source` with a matching schema, or a `function` that is unchanged). So a `post_hook` can be relied on to run after each run of the model, whether or not it was rebuilt.

The four phases run in dbt's order:

1. `pre_hook`s with `transaction: false`
2. `pre_hook`s (the default, `transaction: true`)
3. the model is built (or skipped)
4. `post_hook`s with `transaction: true`, then `post_hook`s with `transaction: false`

Flink SQL has no transactions, so `transaction` only selects the phase a hook runs in. dbt's `commit;` before the `transaction: false` hooks does nothing, and those hooks run as ordinary statements.

As in dbt, a model that fails stops there: its remaining hooks, including its `post_hook`s, don't run. A `materialized_table` that can't be built because a regular table or view already exists under its name (see [Switching Materializations](#materialized-table-switching-materializations)) fails before running any hook. Under `--full-refresh`, every `pre_hook` of a model runs before its existing table is dropped, so a hook can still see what is about to be replaced.

For a `table`, `streaming_table`, `streaming_source` or `function`, config validation and the lookup of the existing relation (or function) happen before the first hook, so a `pre_hook` can't create something they need.
