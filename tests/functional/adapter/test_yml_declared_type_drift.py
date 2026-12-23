"""DBT-43: the schema drift check compares a yml-built table with its yml column types.

A `streaming_table`, or a `table` with an enforced contract, is created from the yml `data_type`
values. Its drift check must therefore compare the table with the yml, not with the SELECT:

- A SELECT whose Flink type differs from the yml type in length, precision or nested nullability,
  but that dbt's contract check accepts (it compares base type names only) and Flink writes, is not
  drift. Re-running the unchanged model must succeed.
- Changing only a yml `data_type` is drift, and the message names the new yml type as `expected`.
- Adding a column to, or removing one from, only the yml is drift too. The table is the yml's
  columns, whichever file changed.

Each SELECT column below is one of DBT-43's "Known instances" that was reproduced or probed.
Instances the ticket lists as unverified (TIMESTAMP_LTZ precision, DECIMAL aggregates,
VARBINARY(n)) are left out until they are probed.
"""

from contextlib import contextmanager

import pytest

from dbt.tests.util import run_dbt, set_model_file, write_file
from tests.functional.adapter._helpers import (
    assert_contract_error,
    assert_drift_error,
    get_result_by_name,
    relation,
)
from tests.functional.adapter.fixtures import ConfluentFixtures

# Each column's SELECT expression types differently from its yml type, which is the one the table
# stores. column name -> (SELECT expression, yml data_type).
TYPE_MISMATCHES = {
    # DECIMAL precision/scale
    "amount": ("cast(1.5 as decimal(10, 2))", "decimal(12,2)"),
    # VARCHAR(n) vs STRING: TRIM of a literal is VARCHAR(4)
    "trimmed": ("trim(' ab ')", "string"),
    # Nested nullability: Flink types the elements NOT NULL
    "int_array": ("array[1, 2]", "array<int>"),
    "string_map": ("map['k', 1]", "map<string, int>"),
}

# The yml-only change: `amount` widens, and nothing else about the model changes.
CHANGED_COLUMN = "amount"
ORIGINAL_YML_TYPE = TYPE_MISMATCHES[CHANGED_COLUMN][1]
CHANGED_YML_TYPE = "decimal(14,2)"
# The drift message spells types the way FULL_DATA_TYPE does.
ORIGINAL_STORED_TYPE = "DECIMAL(12, 2)"
CHANGED_STORED_TYPE = "DECIMAL(14, 2)"

# Yml-only column changes: the SELECT is untouched. The added column isn't in the SELECT, and the
# removed one still is.
ADDED_COLUMN = "extra"
ADDED_COLUMN_YML_TYPE = "int"
REMOVED_COLUMN = "trimmed"

# SELECT-only column changes: the yml is untouched. The added column isn't in the yml, and the
# removed one still is.
SELECT_ONLY_COLUMN = "select_only"
SELECT_EXPRESSIONS = {name: expr for name, (expr, _) in TYPE_MISMATCHES.items()}


def _select_list(expressions: dict[str, str]) -> str:
    return ",\n  ".join(f"{expr} as {name}" for name, expr in expressions.items())


SELECT_LIST = _select_list(SELECT_EXPRESSIONS)
SELECT_LIST_ADDED = _select_list({**SELECT_EXPRESSIONS, SELECT_ONLY_COLUMN: "cast(1 as int)"})
SELECT_LIST_REMOVED = _select_list(
    {name: expr for name, expr in SELECT_EXPRESSIONS.items() if name != REMOVED_COLUMN}
)

CONTRACT_TABLE_CONFIG = "materialized='table', contract={'enforced': true}"
STREAMING_TABLE_CONFIG = "materialized='streaming_table', with={'changelog.mode': 'append'}"


def _model(config: str, select_list: str = SELECT_LIST) -> str:
    return f"{{{{ config({config}) }}}}\nselect\n  {select_list}\n"


def _yml(model: str, yml_types: dict[str, str]) -> str:
    columns = "".join(
        f"      - name: {name}\n        data_type: {data_type}\n"
        for name, data_type in yml_types.items()
    )
    return f"models:\n  - name: {model}\n    columns:\n{columns}"


YML_TYPES = {name: yml_type for name, (_, yml_type) in TYPE_MISMATCHES.items()}
YML_TYPES_CHANGED = {**YML_TYPES, CHANGED_COLUMN: CHANGED_YML_TYPE}
YML_TYPES_ADDED = {**YML_TYPES, ADDED_COLUMN: ADDED_COLUMN_YML_TYPE}
YML_TYPES_REMOVED = {name: t for name, t in YML_TYPES.items() if name != REMOVED_COLUMN}


class YmlDeclaredTypeDrift(ConfluentFixtures):
    """Base for the per-materialization classes. Subclasses give the model's name and config."""

    model_name: str
    model_config: str

    @pytest.fixture(scope="class")
    def project_config_update(self, unique_schema):
        return {"models": {"+schema": unique_schema}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{self.model_name}.sql": _model(self.model_config),
            "models.yml": _yml(self.model_name, YML_TYPES),
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup(self, project):
        run_dbt(["run", "--full-refresh"])

    # DBT-43 requirement: For a yml-built table, an unchanged model re-runs clean even when the
    # SELECT's length, precision or nested nullability differs from the yml's.
    def test_unchanged_rerun_does_not_drift(self, project):
        """The SELECT's lengths, precisions and nested nullability differ from the yml's, but
        the model hasn't changed, so the re-run must not report drift."""
        results = run_dbt(["run"])
        assert get_result_by_name(results, self.model_name).status.name == "Success"

    @contextmanager
    def yml_changed_to(self, project, yml_types: dict[str, str]):
        """Run with the model's yml declaring yml_types, then put the original back."""
        write_file(_yml(self.model_name, yml_types), project.project_root, "models", "models.yml")
        try:
            yield
        finally:
            write_file(
                _yml(self.model_name, YML_TYPES), project.project_root, "models", "models.yml"
            )

    def drift_message(self, project, yml_types: dict[str, str]) -> str:
        """The schema drift message from running with the yml changed to yml_types."""
        with self.yml_changed_to(project, yml_types):
            results = run_dbt(["run"], expect_pass=False)
        assert_drift_error(results, self.model_name)
        return get_result_by_name(results, self.model_name).message

    # DBT-43 requirement: A yml-only data_type change is reported as drift, naming the new yml type
    # as expected.
    def test_yml_only_type_change_drifts(self, project):
        """Only the yml `amount` type changes; the SELECT is untouched. The table still has the
        old type, so that is drift, and the new yml type is the expected one."""
        message = self.drift_message(project, YML_TYPES_CHANGED)
        assert (
            f"column type: '{CHANGED_COLUMN}' existing='{ORIGINAL_STORED_TYPE}', "
            f"expected='{CHANGED_STORED_TYPE}'"
        ) in message
        for unchanged in set(TYPE_MISMATCHES) - {CHANGED_COLUMN}:
            assert f"'{unchanged}'" not in message

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    # (Yml-side case; the SELECT-side cases are test_select_only_*_column_drifts below.)
    def test_yml_only_added_column_drifts(self, project):
        """A column added to the yml but not the SELECT: the table doesn't have it."""
        message = self.drift_message(project, YML_TYPES_ADDED)
        assert f"column added: '{ADDED_COLUMN}'" in message
        assert "column removed" not in message

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    # (Yml-side counterpart; see above.)
    def test_yml_only_removed_column_drifts(self, project):
        """A column removed from the yml but still in the SELECT: the table still has it."""
        message = self.drift_message(project, YML_TYPES_REMOVED)
        assert f"column removed: '{REMOVED_COLUMN}'" in message
        assert "column added" not in message

    @contextmanager
    def select_changed_to(self, project, select_list: str):
        """Run with the model's SELECT list replaced by select_list, then put the original back."""
        model = relation(project, self.model_name)
        set_model_file(project, model, _model(self.model_config, select_list))
        try:
            yield
        finally:
            set_model_file(project, model, _model(self.model_config))

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    # For a yml-built table the table is compared with the yml, so a SELECT-only column change is
    # reported by dbt's contract check, which a skipped model runs too, as a contract failure.
    def test_select_only_added_column_fails_contract(self, project):
        """A column added to the SELECT but not the yml: the SELECT isn't the yml's columns."""
        with self.select_changed_to(project, SELECT_LIST_ADDED):
            results = run_dbt(["run"], expect_pass=False)
        assert_contract_error(results, self.model_name)
        message = get_result_by_name(results, self.model_name).message
        assert SELECT_ONLY_COLUMN in message
        assert "missing in contract" in message

    # DBT-43 requirement: Added and removed SELECT columns are still reported as drift.
    # (Reported as a contract failure; see test_select_only_added_column_fails_contract.)
    def test_select_only_removed_column_fails_contract(self, project):
        """A column removed from the SELECT but still in the yml."""
        with self.select_changed_to(project, SELECT_LIST_REMOVED):
            results = run_dbt(["run"], expect_pass=False)
        assert_contract_error(results, self.model_name)
        message = get_result_by_name(results, self.model_name).message
        assert REMOVED_COLUMN in message
        assert "missing in definition" in message


class TestContractTable(YmlDeclaredTypeDrift):
    model_name = "yml_contract_table"
    model_config = CONTRACT_TABLE_CONFIG


class TestStreamingTable(YmlDeclaredTypeDrift):
    """A bounded SELECT, so its INSERT completes and the re-run takes the restart path, whose
    columns-only check also runs under on_schema_drift='ignore'."""

    model_name = "yml_streaming_table"
    model_config = STREAMING_TABLE_CONFIG
