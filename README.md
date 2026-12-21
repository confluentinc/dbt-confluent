# dbt-confluent

The [dbt](https://www.getdbt.com/) adapter for [Confluent Cloud](https://confluent.io/confluent-cloud/) Flink SQL.

Build, test, and manage streaming data transformations on Confluent Cloud using dbt's familiar development workflow.

## Overview

`dbt-confluent` lets you use dbt to define and run SQL transformations on Confluent Cloud's fully managed Apache Flink service. It supports both batch-style and streaming materializations, enabling continuous data pipelines defined as dbt models.

Features:
- Standard dbt materializations (table, view, ephemeral) adapted for Flink SQL
- Streaming-native materializations (`streaming_table`, `streaming_source`) for continuous data pipelines
- A declarative `materialized_table` materialization built on Flink's `CREATE OR ALTER MATERIALIZED TABLE`
- Integration with Confluent Cloud connectors (e.g., Datagen/Faker) via `streaming_source`
- `distributed_by` config to control Kafka partitioning via the `DISTRIBUTED BY HASH(...) INTO N BUCKETS` clause
- Schema drift detection on re-runs (columns, WITH options, `distributed_by`) — surfaces every violation in one error
- Adopt existing tables and statements deployed outside dbt via the `alias` and `statement_name` configs
- `lightning_table` config to enable a [lightning table](MATERIALIZATIONS.md#lightning-tables) (Confluent's low-latency lookups) on a model's backing Kafka topic
- `tableflow` config to materialize a model's backing Kafka topic as an Iceberg/Delta table via [Tableflow](https://www.confluent.io/product/tableflow/)

See [Materializations](MATERIALIZATIONS.md) for the full list and details.

## Installation

```bash
pip install dbt-confluent
```

or with [uv](https://docs.astral.sh/uv/):

```bash
uv add dbt-confluent
```

Requires Python 3.11–3.15.

Supported dependency versions (CI runs the unit tests against both the lowest and the highest versions each range allows):

| Package | Supported range |
| --- | --- |
| `dbt-core` | `>=1.12.0, <1.13` |
| `dbt-common` | `>=1.37.5, <1.40` |
| `dbt-adapters` | `>=1.24.5, <1.26` |
| `agate` | `>=1.7.0, <1.15` |
| `sqlparse` | `>=0.6.0` |
| `confluent-sql` | `>=0.10.0, <0.11` |

## Configuration

After installing, scaffold a new project with:

```bash
dbt init my_project
```

Select `confluent` as the adapter and fill in the prompts for your Confluent Cloud credentials.

You have several options for configuring your credentials:

- **Use OAuth (interactive Confluent Cloud sign-in, no API key)**
  - Sets `auth: oauth` in your profile to use OAuth login (the default is `auth: api_key`).
  - Omit `global_api_key`/`global_api_secret`/`flink_api_key`/`flink_api_secret` when using `auth: oauth`.
  - Works against every route used by this adapter, including Tableflow, lightning tables and artifacts.
- **Use a Global API key**
  - Uses a single API key & secret pair that works against every Confluent Cloud route used by this adapter.
  - This is the simplest configuration for non-interactive use.
  - Sets `global_api_key` & `global_api_secret`.
- **Use a Flink-region API key**
  - Flink-region API keys allow non-interactive use similar to global API keys, but are more restricted in scope.
  - Some routes used by the adapter will not work with a Flink-region API key.
    - E.g. [Tableflow](MATERIALIZATIONS.md#tableflow) needs OAuth, a global API key, or the scoped Tableflow key below, and [lightning tables](MATERIALIZATIONS.md#lightning-tables) need OAuth, a global API key, or the scoped Cloud key.
    - See [Fine-grained credentials](#fine-grained-credentials) below.

`dbt init` will prompt you for a choice and ensure your profile is configured correctly.

### Organization, cloud provider and region

With `auth: oauth` or a Global API key, you can leave out `organization_id`, `cloud_provider` and `cloud_region`, and the driver finds them:

```yaml
my_project:
  target: dev
  outputs:
    dev:
      type: confluent
      auth: oauth                 # or global_api_key / global_api_secret
      environment_id: env-xxxxxx
      dbname: my_kafka_cluster    # a Kafka cluster; its cloud and region are looked up
      threads: 1
```

Your profile's `dbname` names the Kafka cluster. (It is an alias for dbt's `schema`: see [Concept mapping](#concept-mapping).)

- **`organization_id`** is used when your credentials can reach exactly one organization. If they can reach several, connecting fails and lists them: set `organization_id` to choose one. If you do set it, the driver checks that you can reach it.
- **`cloud_provider` and `cloud_region`** are read from the Kafka cluster named by `dbname` (or by `database_kafka_cluster_id`, if set). If you set only one of them, the other is filled in from the cluster and the one you set is checked against it, so a wrong value fails with an error naming the setting. A complete provider and region pair is trusted as given, with no lookup.
- If several Kafka clusters in your environment share the `dbname`, set `database_kafka_cluster_id` to the `lkc-...` id of the one you mean.
- **Private networking** can't be inferred. Keep setting `endpoint`.

A Cloud resource management key (`cloud_api_key` & `cloud_api_secret`) can infer all of the above, just as OAuth or a Global key can. With a Flink-region API key alone, or a Flink-region key plus a Tableflow key, nothing can be inferred: `organization_id`, and either `cloud_provider` and `cloud_region` or an `endpoint`, are required, and `dbt debug` and every command say so when the profile loads.

### Fine-grained credentials

Using OAuth, or a Global API key, is the most convenient way to get started because those credentials cover all operations performed by this adapter.

For security reasons, some may prefer to use more fine-grained credentials. If you've configured your initial profile with the scoped Flink-region API key,
you will need to provide additional credentials to use some of the more advanced features like Tableflow and User-Defined Functions (UDFs).
`dbt init` doesn't prompt for these, so add them to your target in `profiles.yml` yourself:

- **Tableflow**
  - Requires `tableflow_api_key` & `tableflow_api_secret` (created with `confluent api-key create --resource tableflow`).
  - Tableflow also needs the Kafka cluster id behind your profile's `schema` (or `dbname`), and a Tableflow key can't look it up. Either set `database_kafka_cluster_id` to its `lkc-...` id, or also set a Cloud key (below), which looks the cluster up by name.
- **Lightning tables**
  - Requires `cloud_api_key` & `cloud_api_secret` (created with `confluent api-key create --resource cloud`). No cluster id is needed: the Cloud key looks the cluster up.
- **UDFs**
  - Requires `cloud_api_key` & `cloud_api_secret` (created with `confluent api-key create --resource cloud`) to interact with the artifacts APIs.

Whatever the credentials, Tableflow always targets your profile's environment (`database`) and the Kafka cluster behind its `schema` (or `dbname`), so models using `tableflow`
must live in that database and schema. A model whose `+database` or `+schema` override points elsewhere fails with an error.

These keys are ignored when `global_api_key` is set - a Global API key always takes precedence if given.

### Concept mapping

Confluent Cloud Flink uses different terminology than traditional databases. Here's how dbt concepts map to Flink and Confluent Cloud:

| dbt concept | Flink concept | Confluent Cloud entity |
|---|---|---|
| `database` | Catalog | Environment |
| `schema` | Database | Kafka cluster |

### Schema configuration

Unlike most dbt adapters, `dbt-confluent` cannot create or drop schemas — a dbt schema maps to a Flink database (Kafka cluster) in Confluent Cloud, which is managed externally. Both the `dbname` in your `profiles.yml` and any model-level `schema` config must reference an existing Flink database by name:

```yaml
# dbt_project.yml
models:
  my_project:
    +schema: my-kafka-cluster
```

### Sharing an environment

Statement names are unique per Confluent Cloud environment, while table names are unique per Kafka cluster, since each table is backed by a Kafka topic. When several users build the same project into one environment, they share statement names even if each target uses its own cluster. Targets that also share a cluster write to the same tables. To keep your statements and tables apart from everyone else's, set the optional `name_prefix` in your own `profiles.yml`:

```yaml
# profiles.yml
my_project:
  outputs:
    dev:
      type: confluent
      # ...
      name_prefix: alice-
```

It is empty by default, so names only change when you set it:

| | Without | With `name_prefix: alice-` |
|---|---|---|
| Statement | `dbt-my-project-orders-2bce76` | `alice-dbt-my-project-orders-f94953` |
| Table | `orders` | `alice_orders` |

The prefix also applies to explicit `alias` and `statement_name` configs, sources are never prefixed. In table names its hyphens become underscores, because dbt writes ephemeral model names into SQL unquoted. It may only contain lowercase letters, digits and hyphens, must start with a letter or digit, and can be at most 60 characters, otherwise the profile fails to load.

`statement_name_prefix` (default `dbt-`) is a separate setting: it names statements but leaves table names alone, so it does not isolate anything.

> [!WARNING]
> - Changing either prefix on a target with running statements starts new ones under the new names and leaves the old ones running. Stop the old statements first.
> - Table names get the prefix through the adapter's `generate_alias_name` macro. If your project overrides `generate_alias_name`, prepend `target.name_prefix | replace('-', '_')` to the alias yourself, or tables lose the prefix while statements keep it.

## Usage

### Streaming table

A streaming table creates a table and runs a continuous INSERT query against it:

```sql
-- models/pageviews_enriched.sql
{{
  config(
    materialized='streaming_table',
    with={'changelog.mode': 'append'}
  )
}}

SELECT
  p.user_id,
  p.page_url,
  u.username
FROM {{ ref('pageviews') }} p
JOIN {{ ref('users') }} u ON p.user_id = u.user_id
```

### Streaming source

A streaming source creates a connector-backed source table. The model SQL defines the column definitions:

```sql
-- models/datagen_users.sql
{{
  config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '10'}
  )
}}

`user_id` INT,
`username` STRING,
`email` STRING
```

### Materialized table

A materialized table is maintained continuously by Flink. Each run re-asserts the query; Flink evolves it in place when it changes and no-ops when it doesn't:

```sql
-- models/orders_by_status.sql
{{
  config(
    materialized='materialized_table',
    distributed_by={'columns': ['status'], 'buckets': 6}
  )
}}

SELECT status, COUNT(*) AS orders, SUM(amount) AS total
FROM {{ ref('orders') }}
GROUP BY status
```

Two caveats worth knowing before changing a materialized table model:

- Changing the definition of a **stateful** model (aggregations, joins, windows) evolves it in place but **silently resets its results**: Flink discards the processing state and resumes from current offsets, so totals restart from the change point and pre-change history is never reprocessed. Use `--full-refresh` to rebuild correct results.
- `--full-refresh` drops the materialized table, permanently deleting its backing Kafka topic, all of its data, and the associated Schema Registry schema versions.

See [Materializations](MATERIALIZATIONS.md) for the full list and details.

### Unit tests

dbt [unit tests](https://docs.getdbt.com/docs/build/unit-tests) run the model's query over your fixture rows and compare the result with your `expect` rows. dbt-confluent runs each one to completion, so its verdict doesn't depend on timing: the fixtures are loaded and bounded, the query ends at the end of the fixture rows, and every result row is read.

- **Execution mode.** The unit test runs in the execution mode its model's materialization uses, whatever the profile's `execution_mode`: `snapshot` for a `table` model, a streaming query for `streaming_table` and `materialized_table`. For any other materialization, the model's `execution_mode` config applies, else the profile's. So a `count(*)` over empty input gives one row of `0` for a `table`, and no row for a `streaming_table`, as when the model runs.
- **Inputs.** A unit-tested model must read its inputs through `ref` and `source`, so the test can substitute the fixtures. A table it names literally is read for real.
- **Time limit.** Each statement of a unit test is held to the [test time limit](#test-time-limit); one that doesn't complete in time is stopped and the test errors. Besides a slow statement, a likely cause is a model that reads a table the end bound doesn't cover, such as one with a non-native connector like `faker`.
- **UDFs.** A model that calls a UDF can take about 45 seconds to start up, which counts against the time limit.
- **`format: sql` fixtures.** A fixture written as SQL is inserted in `snapshot` mode, whatever the model's materialization, so some features (e.g. UDFs) are not current supported in SQL fixtures. Use literal values instead.

### Data tests

dbt [data tests](https://docs.getdbt.com/docs/build/data-tests) (`not_null`, `unique`, `accepted_values`, singular tests, and so on) are judged only once their query has completed and its result has been read, so a test never passes on bad data because the answer hadn't arrived yet.

- **Snapshot only.** A data test runs as a `snapshot` query whatever the profile's `execution_mode`. Setting another `execution_mode` on a test is an error, not ignored.
- **No UDFs.** A snapshot query rejects UDFs, so a data test that calls one errors with Confluent's message.
- **The whole table.** A test reads everything the table holds when it runs, over its whole retained history.
- **Upstream jobs.** A test judges what is visible when it reads. A `streaming_table`'s output becomes visible only when its job commits, so run tests once upstream jobs have had time to commit (about a minute after a `streaming_table` is created or replaced).
- **`store_failures`.** The failures table is built to completion before the test counts it.
- **Time limit.** Each statement of a data test is held to the [test time limit](#test-time-limit). A test can set its own limit with `test_statement_timeout_secs`, in its YAML `config:` or for many tests under `data_tests:` in `dbt_project.yml`:

```yaml
# schema.yml
models:
  - name: orders
    columns:
      - name: id
        data_tests:
          - not_null:
              config:
                test_statement_timeout_secs: 1800
```

```yaml
# dbt_project.yml
data_tests:
  my_project:
    +test_statement_timeout_secs: 1800
```

### Test time limit

Each statement a test runs must complete within `test_statement_timeout_secs` (default `600`) of your profile: a unit test's fixture inserts and its query, a data test's query and its failures table. With a limit over 300 seconds, a statement still running at 300 seconds gets a warning naming the test. A statement that doesn't complete in time is stopped, and the test errors, naming the statement. Only a data test can override the limit, with its own `test_statement_timeout_secs` config (see [Data tests](#data-tests)); a unit test always uses the profile's.

```yaml
# profiles.yml
      test_statement_timeout_secs: 1200
```

## Known Limitations

- **No schema management**: Flink databases (Kafka clusters) cannot be created or dropped — they are managed in Confluent Cloud.
- **No table renames**: `ALTER TABLE RENAME` is not supported; to effectively rename a model you must drop and recreate the underlying table, which for `table`, `streaming_table`, `streaming_source`, and `materialized_table` materializations requires running with `--full-refresh`.
- **No transactions**: Flink SQL is non-transactional.
- **No snapshots**: Flink SQL lacks the batch operations (MERGE, UPDATE) required by dbt snapshots.
- **No incremental**: dbt's batch-incremental semantics does not map to Flink's continuous processing model. Use `streaming_table` instead.
- **Drift detection for WITH options**: Schema drift detection only verifies that user-specified `WITH` options exist with correct values. It cannot detect when options are removed from the config (because connectors may add default options that cannot be distinguished from user-specified ones). Use `--full-refresh` to change or remove WITH options. Drift detection can be disabled per-model with `config(on_schema_drift='ignore')`. See [Materializations](MATERIALIZATIONS.md#schema-drift-detection) for details.
- **Materialized table distribution**: a materialized table's `distributed_by` (columns and buckets) is fixed at creation; changing it requires `--full-refresh` (drop and recreate). Column, `WITH`, and query-logic changes evolve in place. See [Materializations](MATERIALIZATIONS.md#materialized-table).
- **Materialized table evolution resets state**: evolving a stateful materialized table (aggregations, joins, windows) discards its processing state and resumes from current offsets — results silently restart from the change point and history is not reprocessed. Rebuild with `--full-refresh`. See [Materializations](MATERIALIZATIONS.md#materialized-table).

## Development

```bash
git clone https://github.com/confluentinc/dbt-confluent
cd dbt-confluent
uv sync --dev
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for changelog and contribution guidelines.

### Development tasks

Routine development tasks are defined in [`poe_tasks.toml`](poe_tasks.toml) and run with [poe the poet](https://poethepoet.natn.io/) (already installed by `uv sync --dev`). These are the same tasks CI runs, so a local run matches Semaphore; `poe cicd` runs the whole pipeline in one go. List them with `uv run poe --help`.

| Task | What it does |
|---|---|
| `uv run poe lint` | All static checks: the three below, in order |
| `uv run poe ruff-check` | Ruff linter |
| `uv run poe ruff-format-check` | Ruff formatting check (changes nothing) |
| `uv run poe mypy` | Mypy type checks |
| `uv run poe unit` | Unit tests (`pytest -m unit`) with JUnit XML and coverage |
| `uv run poe functional` | Functional tests (`pytest -m functional`) with JUnit XML and coverage. Skips, rather than fails, unless the minimal environment variables below are set (or found in `test.env`) |
| `uv run poe test-all` | Both suites with JUnit XML and coverage (functional tests skip if the environment isn't configured) |
| `uv run poe changelog-check` | Require a changelog fragment (skipped on `main` and `vX.Y.x` branches) |
| `uv run poe build` | Build the sdist and wheel |
| `uv run poe cicd` | Everything Semaphore does: `lint`, `changelog-check`, `build`, `unit`. Handy as a pre-push hook |

See [Running tests](#running-tests) for the test suites and the environment they need.

### Code quality

```bash
uv run poe lint
```

To apply Ruff's formatting rather than just check it: `uv run ruff format dbt/ tests/`.

### Running tests

Tests under `tests/unit` are marked `unit` and need no credentials; tests under `tests/functional` are marked `functional` and run against a live Confluent Cloud environment. The markers are applied automatically by directory, so either suite can be selected with `-m`, or through the equivalent [poe](https://poethepoet.natn.io/) tasks (which also write `test-results.xml` and report coverage):

```bash
uv run pytest -m unit          # or: uv run poe unit
uv run pytest -m functional    # or: uv run poe functional
uv run pytest                  # or: uv run poe test-all (both suites)
```

The functional tests (`pytest -m functional`, `poe functional`, or a bare `pytest` / `poe test-all`) need the minimal set of environment variables below: the first block of exports, which includes one complete API key pair (Flink-region or Global). If the minimal set is not present, either exported or in a `test.env` file, the functional tests are skipped rather than failed, and the skip message names what is missing. The remaining variables are optional and only gate the individual tests that use them.

Set the following environment variables (or add them to a `test.env` file):

```bash
export CONFLUENT_ENV_ID=env-xxxxxx
export CONFLUENT_ORG_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
export CONFLUENT_CLOUD_PROVIDER=aws
export CONFLUENT_CLOUD_REGION=us-west-6
export CONFLUENT_TEST_DBNAME=dbname
# Minimal set also needs one complete API key pair: this Flink-region pair, or the Global
# pair further below (which is preferred when both are set).
export CONFLUENT_FLINK_API_KEY=xxx
export CONFLUENT_FLINK_API_SECRET=xxx

# Optional: a compute pool for the tests to run statements in. When unset, statements run in the
# environment+region default compute pool.
export CONFLUENT_COMPUTE_POOL_ID=lfcp-xxxxx

# Optional: a second compute pool (same environment + region, different from
# CONFLUENT_COMPUTE_POOL_ID) used only by the per-model compute pool test.
# The test is skipped when this is unset or equal to CONFLUENT_COMPUTE_POOL_ID.
export CONFLUENT_COMPUTE_POOL_ID_2=lfcp-yyyyy

# A Global API key. The Tableflow and function (artifact upload) functional tests need one
# (those control-plane routes require it regardless of the Flink-region pair above -- see
# MATERIALIZATIONS.md#tableflow), and they are skipped if either of these is unset.
export CONFLUENT_GLOBAL_API_KEY=xxx
export CONFLUENT_GLOBAL_API_SECRET=xxx

# Optional: also run the tests that use `auth: oauth`. They open a browser for an interactive
# Confluent Cloud sign-in, so they are skipped unless this is set. They are marked `serial` (a
# login listens on a fixed local port), so run them without `-n`: `pytest -m serial`.
export RUN_OAUTH_TESTS=1

# test_scoped_credentials.py also needs the Flink-region pair above, the Global key, and a Cloud key
# (`confluent api-key create --resource cloud`), a Tableflow key (`--resource tableflow`) and the
# `lkc-...` id of the CONFLUENT_TEST_DBNAME cluster. It is skipped unless all are set.
export CONFLUENT_CLOUD_API_KEY=xxx
export CONFLUENT_CLOUD_API_SECRET=xxx
export CONFLUENT_TABLEFLOW_API_KEY=xxx
export CONFLUENT_TABLEFLOW_API_SECRET=xxx
export CONFLUENT_KAFKA_CLUSTER_ID=lkc-xxxxx
```

```bash
uv run pytest
```

By default the functional tests run serially. They can run in parallel with
[pytest-xdist](https://pytest-xdist.readthedocs.io/) by passing `-n`. Tests are distributed per
module (`--dist=loadscope` is already configured), so classes in the same module share a worker.

```bash
uv run pytest tests/functional -n 4
```

Parallel runs have been validated at `-n 4`.

All workers share one schema, so each test class gets its own namespace: its model relations are
aliased with a `dbt_test_<session>_<class hash>_` prefix and its statement names start with
`dbt-test-<session>-<class hash>-` (see `tests/functional/adapter/isolation.py`). When a test
refers to a relation by its model name, it must go through `physical_name()` to get the prefixed
name. At the end of each class its relations and statements are dropped, along with any
`dbt_test_` / `dbt-test-` leftovers from earlier sessions that are more than two hours old.

Two things opt out of this:

- A test class can set `NAMESPACE_RELATIONS = False` to keep its literal model names (the unit test
  materialization looks the tested model up by name, not alias, so `test_unit_materialization.py`
  does this). Those names must be unique across the whole suite, and they are not swept if a run
  is killed before teardown.

- A test that can't run alongside others (for example, one that observes the whole shared
  environment) can be marked `@pytest.mark.serial`. It fails immediately under `-n`, so run the
  rest in parallel with:
  
  ```sh
  uv run pytest -m "not serial" ./tests/functional
  ```
  
  and the marked ones separately, without `-n`, with:
  
  ```sh
  uv run pytest -m serial ./tests/functional
  ```
  
  This is intended primarily for development purposes, and was used during the
  introduction of parallel test runs to enable porting modules individually more easily.
  We should not be committing new tests that cannot be run in parallel.

## Versioning

This adapter follows [semantic versioning](https://semver.org/) and is versioned independently from dbt Core. Compatibility with dbt Core is declared via dependencies (currently requires `dbt-core~=1.12`).

## License

Apache-2.0 — see [LICENSE](./LICENSE) for details.
