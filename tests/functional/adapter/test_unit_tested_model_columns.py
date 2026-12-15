"""Unit tests resolve the tested model's columns from one dry run of the unit test's own
compiled query (`main_sql`): never from a deployed copy of the model, and never from a contract.

Every tested model here is a view that is NOT built with `dbt run` (unless a test says
otherwise); only the `given` inputs are built, since dbt-core casts fixtures against the live
input's columns.
"""

from collections.abc import Iterator

import pytest

from dbt.adapters.confluent.connections import ConfluentConnectionManager
from dbt.tests.fixtures.project import TestProjInfo
from dbt.tests.util import relation_from_name, run_dbt, set_model_file
from tests.functional.adapter._helpers import assert_tables_absent
from tests.functional.adapter.fixtures import ConfluentFixtures
from tests.functional.adapter.isolation import physical_name

SOURCE = "tmc_source"
SOURCE_SQL = """
{{ config(
    materialized='streaming_source',
    connector='faker',
    with={'rows-per-second': '100', 'number-of-rows': '10'}
) }}
id BIGINT,
val BIGINT,
ts TIMESTAMP(3)
"""
# A source whose deployed table name differs from its model name.
ALIASED_SOURCE_ALIAS = "tmc_aliased_source_table"
ALIASED_SOURCE_SQL = SOURCE_SQL.replace(
    "materialized='streaming_source',",
    f"materialized='streaming_source', alias='{ALIASED_SOURCE_ALIAS}',",
)

GIVEN_ROW = "{id: 1, val: 3, ts: '2024-01-01 10:00:00'}"


def view_model(select_list: str, source: str = SOURCE, extra_config: str = "") -> str:
    return f"""
{{{{ config(materialized='view'{extra_config}) }}}}
select {select_list} from {{{{ ref('{source}') }}}}
"""


def unit_test_yml(
    model: str, expect_row: str, source: str = SOURCE, test_name: str | None = None
) -> str:
    return f"""
  - name: {test_name or "test_" + model}
    model: {model}
    given:
      - input: ref('{source}')
        rows:
          - {GIVEN_ROW}
    expect:
      rows:
        - {expect_row}
"""


def schema_yml(*unit_tests: str, models_yml: str = "") -> str:
    return "unit_tests:" + "".join(unit_tests) + models_yml


def assert_relations_absent(project: TestProjInfo, *names: str) -> None:
    """None of `names` exists, as a table or as a view."""
    assert_tables_absent(project, *names)
    views = {row[0] for row in project.run_sql("show views", fetch="all")}
    assert not views & set(names), f"Views exist that should not: {sorted(views & set(names))}"


class _TestedModelColumnsTest(ConfluentFixtures):
    SOURCES: dict[str, str] = {f"{SOURCE}.sql": SOURCE_SQL}
    MODELS: dict[str, str]  # file name -> SQL of the tested models, never built
    SCHEMA_YML: str

    @pytest.fixture(scope="class", autouse=True)
    def models(self) -> Iterator[dict[str, str]]:
        yield {**self.SOURCES, **self.MODELS, "schema.yml": self.SCHEMA_YML}

    @pytest.fixture(scope="class", autouse=True)
    def built_sources(self, project: TestProjInfo, models: dict[str, str]) -> None:
        """Build only the `given` inputs, never the tested models."""
        run_dbt(["run", "--select", *[name.removesuffix(".sql") for name in self.SOURCES]])

    def run_unit_tests(self, *selectors: str) -> None:
        run_dbt(["test", "--select", *(selectors or ["test_type:unit"])])


class TestNeverBuiltModel(_TestedModelColumnsTest):
    MODELS = {"tmc_never_built.sql": view_model("id, val * 2 as doubled")}
    SCHEMA_YML = schema_yml(unit_test_yml("tmc_never_built", "{id: 1, doubled: 6}"))

    def test_passes_and_the_model_still_does_not_exist(self, project: TestProjInfo) -> None:
        tested_relation = physical_name("tmc_never_built")
        assert_relations_absent(project, tested_relation)

        self.run_unit_tests()

        assert_relations_absent(project, tested_relation)
        assert_tables_absent(project, f"__dbt__cte__{physical_name(SOURCE)}")


class TestAliasedNeverBuiltModel(_TestedModelColumnsTest):
    TESTED_ALIAS = "tmc_aliased_tested_table"
    MODELS = {
        "tmc_aliased_tested.sql": view_model(
            "id, val * 2 as doubled", extra_config=f", alias='{TESTED_ALIAS}'"
        )
    }
    SCHEMA_YML = schema_yml(unit_test_yml("tmc_aliased_tested", "{id: 1, doubled: 6}"))

    def test_passes(self, project: TestProjInfo) -> None:
        self.run_unit_tests()

        # Neither the model's name nor its alias was ever deployed
        assert_relations_absent(
            project, physical_name("tmc_aliased_tested"), physical_name(self.TESTED_ALIAS)
        )


class TestAliasedOnBothSides(_TestedModelColumnsTest):
    TESTED_ALIAS = "tmc_both_tested_table"
    ALIASED_SOURCE = "tmc_aliased_source"
    SOURCES = {f"{ALIASED_SOURCE}.sql": ALIASED_SOURCE_SQL}
    MODELS = {
        "tmc_both_aliased.sql": view_model(
            "id, val * 2 as doubled",
            source=ALIASED_SOURCE,
            extra_config=f", alias='{TESTED_ALIAS}'",
        )
    }
    SCHEMA_YML = schema_yml(
        unit_test_yml("tmc_both_aliased", "{id: 1, doubled: 6}", source=ALIASED_SOURCE)
    )

    def test_passes(self, project: TestProjInfo) -> None:
        self.run_unit_tests()

        assert_relations_absent(project, physical_name(self.TESTED_ALIAS))
        # The fixture table is named after the input's alias, and is cleaned up
        assert_tables_absent(project, f"__dbt__cte__{physical_name(ALIASED_SOURCE_ALIAS)}")


class TestStaleSchemaAfterSqlChange(_TestedModelColumnsTest):
    MODEL = "tmc_stale"
    OLD_SQL = view_model("id, val")  # val BIGINT, and no `extra` column
    NEW_SQL = view_model("id, cast(val as double) as val, val + 1 as extra")
    MODELS = {f"{MODEL}.sql": OLD_SQL}
    # The expectations are for the NEW SQL: a new column, and a new type for `val`
    SCHEMA_YML = schema_yml(unit_test_yml(MODEL, "{id: 1, val: 3.0, extra: 4}"))

    def test_uses_the_current_sql_not_the_deployed_schema(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", self.MODEL])  # deploys the OLD schema
        set_model_file(
            project, relation_from_name(project.adapter, self.MODEL), self.NEW_SQL
        )  # edited, not rebuilt

        self.run_unit_tests()


class TestNoReadFromDeployedCopy(_TestedModelColumnsTest):
    MODEL = "tmc_decoy"
    MODELS = {f"{MODEL}.sql": view_model("id, val * 2 as doubled")}
    SCHEMA_YML = schema_yml(unit_test_yml(MODEL, "{id: 1, doubled: 6}"))

    def test_ignores_a_deployed_table_with_other_columns(self, project: TestProjInfo) -> None:
        run_dbt(["run", "--select", self.MODEL])
        deployed = physical_name(self.MODEL)
        project.run_sql(f"drop view `{deployed}`")
        # A deployed copy sharing none of the SQL's columns: reading it would fail the test
        project.run_sql(f"create table `{deployed}` (unrelated_column STRING)")

        self.run_unit_tests()


# The unit test materialization dry-runs `select * from <fixture temp table>` only to explain a
# `given` fixture whose INSERT Flink rejected, so a passing unit test makes no such dry run.
FIXTURE_CHECK_PREFIX = "select * from"


def is_fixture_check(dry_run_sql: str) -> bool:
    return dry_run_sql.lstrip().lower().startswith(FIXTURE_CHECK_PREFIX)


# TestOneDryRun's one `given` input supplies values, so validate_fixture_rows checks it with one
# dry run before its INSERT.
FIXTURE_CHECK_DRY_RUNS = 1


class TestOneDryRun(_TestedModelColumnsTest):
    """One dry run of `main_sql` per unit test, and the contract's types are not used."""

    PLAIN, CONTRACTED = "tmc_plain", "tmc_contracted"
    MODELS = {
        f"{PLAIN}.sql": view_model("id, val * 2 as doubled"),
        f"{CONTRACTED}.sql": view_model(
            "id, val * 2 as doubled", extra_config=", contract={'enforced': true}"
        ),
    }
    SCHEMA_YML = schema_yml(
        unit_test_yml(PLAIN, "{id: 1, doubled: 6}"),
        unit_test_yml(CONTRACTED, "{id: 1, doubled: 6}"),
        # The query makes `doubled` a BIGINT; the contract declares STRING. Casting the expected
        # row to the contract's type would make the two sides disagree and fail the test.
        models_yml=f"""
models:
  - name: {CONTRACTED}
    config: {{contract: {{enforced: true}}}}
    columns:
      - name: id
        data_type: bigint
      - name: doubled
        data_type: string
""",
    )

    @pytest.fixture
    def dry_run_sqls(self, monkeypatch: pytest.MonkeyPatch) -> list[str]:
        """Spy on `dry_run_schema`: the SQL of every dry run, as it happens."""
        sqls: list[str] = []
        real = ConfluentConnectionManager.dry_run_schema

        def spy(manager: ConfluentConnectionManager, sql: str, *args, **kwargs):
            sqls.append(sql)
            return real(manager, sql, *args, **kwargs)

        monkeypatch.setattr(ConfluentConnectionManager, "dry_run_schema", spy)
        return sqls

    @pytest.mark.parametrize("model", [PLAIN, CONTRACTED])
    def test_one_dry_run_of_the_unit_tests_own_query(
        self, project: TestProjInfo, dry_run_sqls: list[str], model: str
    ) -> None:
        self.run_unit_tests(f"test_{model}")

        own_query = [sql for sql in dry_run_sqls if not is_fixture_check(sql)]
        fixture_checks = [sql for sql in dry_run_sqls if is_fixture_check(sql)]
        assert len(own_query) == 1
        assert len(fixture_checks) == FIXTURE_CHECK_DRY_RUNS
        # main_sql reads the fixture temp table, not the tested model's own table
        assert f"__dbt__cte__{physical_name(SOURCE)}" in own_query[0]
        assert physical_name(model) not in own_query[0]


class TestInternalTypeTranslation(_TestedModelColumnsTest):
    """The dry run reports TIMESTAMP_WITHOUT_TIME_ZONE and TIMESTAMP_WITH_LOCAL_TIME_ZONE,
    which are not valid CAST targets: `expect` rows are cast to TIMESTAMP(3) / TIMESTAMP_LTZ(3)."""

    MODEL = "tmc_timestamps"
    MODELS = {f"{MODEL}.sql": view_model("id, ts, cast(ts as timestamp_ltz(3)) as ts_ltz")}
    SCHEMA_YML = schema_yml(
        unit_test_yml(MODEL, "{id: 1, ts: '2024-01-01 10:00:00', ts_ltz: '2024-01-01 10:00:00'}")
    )

    def test_passes(self, project: TestProjInfo) -> None:
        self.run_unit_tests()
