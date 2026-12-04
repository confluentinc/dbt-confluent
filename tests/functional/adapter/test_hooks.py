"""Functional tests for model hooks (#135).

Every materialization runs its hooks in dbt-core's four phases -- `pre_hook` outside the
transaction, `pre_hook` inside it, then `post_hook` inside and outside -- on every path,
including when the model is skipped because nothing needs doing. Flink has no transactions, so
the hooks configured with `transaction: false` must run as plain statements: dbt-core emits a
`commit;` before them, which the adapter must not submit, since Flink has no such statement.

The hooks are cheap `SHOW` statements tagged with a marker comment, so they can be found in
what was submitted. Each model gets its own markers, so concurrent models don't mix them up.
Function hooks are covered with the rest of the function tests, in test_function.py.
"""

import re

import pytest

from dbt.tests.util import run_dbt, write_file
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

# The (hook kind, `transaction` flag) pairs, in the order dbt-core runs them in.
HOOK_ORDER = [("pre", False), ("pre", True), ("post", True), ("post", False)]


def marker(model: str, kind: str, transaction: bool) -> str:
    return f"/* {model} {kind}_hook transaction={transaction} */"


def expected_markers(model: str) -> list[str]:
    return [marker(model, kind, transaction) for kind, transaction in HOOK_ORDER]


def hook_configs(model: str) -> dict[str, list[dict]]:
    """The `pre_hook` and `post_hook` configs holding both a transactional and a
    non-transactional hook each, as dbt wants them (a list of `{sql, transaction}`)."""
    return {
        f"{kind}_hook": [
            {
                "sql": f"show catalogs {marker(model, kind, transaction)}",
                "transaction": transaction,
            }
            for transaction in (True, False)
        ]
        for kind in ("pre", "post")
    }


def hooked_model(model: str, body: str, **config) -> str:
    """A model file whose config has `config` plus this model's hooks."""
    args = {**config, **hook_configs(model)}
    return "{{ config(" + ", ".join(f"{k}={v!r}" for k, v in args.items()) + ") }}\n" + body


def markers_seen(submitted_sql: list[str], model: str) -> list[str]:
    """This model's hook markers, in the order they were submitted."""
    markers = expected_markers(model)
    return [m for sql in submitted_sql for m in markers if m in sql]


def assert_hooks_ran_in_order(submitted_sql: list[str], model: str) -> None:
    assert markers_seen(submitted_sql, model) == expected_markers(model), (
        f"{model}'s hooks, as submitted, were not each run once in dbt's order: {submitted_sql}"
    )


def assert_no_commit_submitted(submitted_sql: list[str]) -> None:
    commits = [sql for sql in submitted_sql if re.match(r"\s*commit\b", sql, re.IGNORECASE)]
    assert not commits, f"Flink has no COMMIT, but dbt submitted {commits}"


SOURCE = "hooks_source"
STREAMING = "hooks_streaming"
TABLE = "hooks_table"
VIEW = "hooks_view"

HOOKED_SOURCE = hooked_model(
    SOURCE,
    "order_id BIGINT,\nprice DECIMAL(10, 2)\n",
    materialized="streaming_source",
    connector="faker",
    **{"with": {"rows-per-second": "1", "changelog.mode": "append"}},
)
HOOKED_STREAMING = hooked_model(
    STREAMING,
    f"select order_id, price from {{{{ ref('{SOURCE}') }}}}\n",
    materialized="streaming_table",
    **{"with": {"changelog.mode": "append"}},
)
HOOKED_TABLE = hooked_model(TABLE, "select 1 as id\n", materialized="table")
HOOKED_VIEW = hooked_model(VIEW, "select 1 as id\n", materialized="view")

MODELS_YML = f"""
models:
  - name: {STREAMING}
    columns:
      - name: order_id
        data_type: bigint
      - name: price
        data_type: decimal(10,2)
"""


HOOKED_MODEL_FILES = {
    f"{SOURCE}.sql": HOOKED_SOURCE,
    f"{STREAMING}.sql": HOOKED_STREAMING,
    f"{TABLE}.sql": HOOKED_TABLE,
    f"{VIEW}.sql": HOOKED_VIEW,
    "models.yml": MODELS_YML,
}


class TestHooksOnEveryPath(ConfluentFixtures):
    """When a model is built, and again when a rerun skips it, all four hook phases run."""

    NAME = "hooks_paths"

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        # Drop the forced +full_refresh, or a rerun would rebuild everything instead of skipping.
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield HOOKED_MODEL_FILES

    def test_hooks_run_when_built_and_when_skipped(self, project, submitted_sql):
        run_dbt(["run"])
        for model in (SOURCE, STREAMING, TABLE, VIEW):
            assert_hooks_ran_in_order(submitted_sql, model)
        assert_no_commit_submitted(submitted_sql)

        submitted_sql.clear()
        results = run_dbt(["run"])

        # The view isn't skipped: it is always altered in place. The rest are.
        skipped = {r.node.name for r in results if r.message == "SKIP"}
        assert skipped == {SOURCE, STREAMING, TABLE}
        for model in (SOURCE, STREAMING, TABLE, VIEW):
            assert_hooks_ran_in_order(submitted_sql, model)
        assert_no_commit_submitted(submitted_sql)


class TestHooksBeforeFullRefreshDrop(ConfluentFixtures):
    """Both pre-hook phases run before --full-refresh drops the model's existing table, so a
    hook can still see what is about to be replaced."""

    NAME = "hooks_refresh"

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield HOOKED_MODEL_FILES

    def test_pre_hooks_precede_the_drop(self, project, submitted_sql):
        run_dbt(["run"])
        submitted_sql.clear()
        run_dbt(["run", "--full-refresh"])

        def drop_position(model: str) -> int:
            return next(
                i
                for i, sql in enumerate(submitted_sql)
                if re.search(r"drop\s+table", sql, re.IGNORECASE) and physical_name(model) in sql
            )

        def position(fragment: str) -> int:
            return next(i for i, sql in enumerate(submitted_sql) if fragment in sql)

        for model in (SOURCE, STREAMING, TABLE):
            for kind, transaction in HOOK_ORDER[:2]:
                pre_hook = marker(model, kind, transaction)
                assert position(pre_hook) < drop_position(model), (
                    f"{model}: {pre_hook} was submitted after the --full-refresh drop"
                )


SEED = "hooks_seed"


class TestSeedRunsNonTransactionalHooks(ConfluentFixtures):
    """Seeds use dbt-core's materialization, so they hit the `commit;` too."""

    NAME = "hooks_seed_project"

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        hooks = {f"+{key}": value for key, value in hook_configs(SEED).items()}
        return {"name": self.NAME, "seeds": {"+schema": unique_schema, **hooks}}

    @pytest.fixture(scope="class")
    def seeds(self):
        return {f"{SEED}.csv": "id\n1\n"}

    def test_hooks_run_without_commit(self, project, submitted_sql):
        run_dbt(["seed"])

        assert_hooks_ran_in_order(submitted_sql, SEED)
        assert_no_commit_submitted(submitted_sql)


MATERIALIZED_TABLE = "hooks_mt"
HOOKED_MATERIALIZED_TABLE = hooked_model(
    MATERIALIZED_TABLE,
    "select 1 as id\n",
    materialized="materialized_table",
    **{"with": {"changelog.mode": "append"}},
)


class TestMaterializedTableHooksBeforeFullRefreshDrop(ConfluentFixtures):
    """Both pre-hook phases run before --full-refresh drops the existing table, so a hook can
    still see what is about to be replaced."""

    NAME = "hooks_mt_refresh"

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {f"{MATERIALIZED_TABLE}.sql": HOOKED_MATERIALIZED_TABLE}

    def test_pre_hooks_precede_the_drop(self, project, submitted_sql):
        run_dbt(["run"])
        assert_hooks_ran_in_order(submitted_sql, MATERIALIZED_TABLE)

        submitted_sql.clear()
        run_dbt(["run", "--full-refresh"])

        assert_hooks_ran_in_order(submitted_sql, MATERIALIZED_TABLE)
        assert_no_commit_submitted(submitted_sql)
        drop = next(
            i for i, sql in enumerate(submitted_sql) if "DROP MATERIALIZED TABLE" in sql.upper()
        )
        for kind, transaction in HOOK_ORDER[:2]:
            pre_hook = marker(MATERIALIZED_TABLE, kind, transaction)
            assert next(i for i, sql in enumerate(submitted_sql) if pre_hook in sql) < drop


SWITCHED = "hooks_switched"
HOOKED_SWITCHED_AS_TABLE = hooked_model(SWITCHED, "select 1 as id\n", materialized="table")
HOOKED_SWITCHED_AS_MATERIALIZED_TABLE = hooked_model(
    SWITCHED,
    "select 1 as id\n",
    materialized="materialized_table",
    **{"with": {"changelog.mode": "append"}},
)


class TestMaterializedTableSwitchGuardRunsNoHooks(ConfluentFixtures):
    """A model that can't be built (a regular table can't be converted in place) fails before
    any of its hooks run."""

    NAME = "hooks_mt_guard"

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"name": self.NAME, "models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {f"{SWITCHED}.sql": HOOKED_SWITCHED_AS_TABLE}

    def test_failing_model_runs_no_hooks(self, project, submitted_sql):
        run_dbt(["run"])
        assert_hooks_ran_in_order(submitted_sql, SWITCHED)

        write_file(
            HOOKED_SWITCHED_AS_MATERIALIZED_TABLE,
            project.project_root,
            "models",
            f"{SWITCHED}.sql",
        )
        submitted_sql.clear()
        results = run_dbt(["run"], expect_pass=False)

        assert [r.status.name for r in results] == ["Error"]
        assert markers_seen(submitted_sql, SWITCHED) == []
