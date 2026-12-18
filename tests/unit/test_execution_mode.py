"""Unit tests for the execution mode a model's SELECT runs in: the mapping from its
materialization, and how a unit test finds it for the model under test."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from confluent_sql.execution_mode import ExecutionMode
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.confluent.execution_mode import (
    data_test_execution_mode,
    query_execution_mode,
    select_query_execution_mode,
)
from dbt.adapters.confluent.impl import ConfluentAdapter

TESTED_NODE_ID = "model.proj.my_model"


class TestSelectQueryExecutionMode:
    @pytest.mark.parametrize(
        ("materialized", "expected"),
        [
            pytest.param("table", "snapshot", id="table"),
            pytest.param("streaming_table", "streaming_query", id="streaming_table"),
            pytest.param("materialized_table", "streaming_query", id="materialized_table"),
        ],
    )
    @pytest.mark.parametrize("configured", [None, "snapshot", "streaming_query"])
    def test_materialization_decides_whatever_the_execution_mode_config(
        self, materialized: str, expected: str, configured: str | None
    ) -> None:
        assert select_query_execution_mode(materialized, configured) == expected

    @pytest.mark.parametrize("materialized", ["view", "ephemeral", "streaming_source", None])
    @pytest.mark.parametrize("configured", [None, "snapshot", "streaming_ddl"])
    def test_any_other_materialization_keeps_the_execution_mode_as_given(
        self, materialized: str | None, configured: str | None
    ) -> None:
        assert select_query_execution_mode(materialized, configured) == configured


class TestQueryExecutionMode:
    @pytest.mark.parametrize(
        ("mode", "expected"),
        [
            ("snapshot", "snapshot"),
            ("snapshot_ddl", "snapshot"),
            ("streaming_query", "streaming_query"),
            ("streaming_ddl", "streaming_query"),
            (ExecutionMode.SNAPSHOT_DDL, "snapshot"),
            (ExecutionMode.STREAMING_DDL, "streaming_query"),
        ],
    )
    def test_a_ddl_mode_maps_to_its_query_mode(
        self, mode: ExecutionMode | str, expected: str
    ) -> None:
        assert query_execution_mode(mode) == expected


def adapter_with(
    nodes: Any = None,
    *,
    resolver: Any = None,
    profile_mode: ExecutionMode = ExecutionMode.STREAMING_QUERY,
) -> ConfluentAdapter:
    """An adapter whose macro resolver holds `nodes`, or is `resolver` itself."""
    adapter = ConfluentAdapter.__new__(ConfluentAdapter)  # bypass __init__
    adapter._macro_resolver = resolver if resolver is not None else SimpleNamespace(nodes=nodes)
    adapter.config = MagicMock()
    adapter.config.credentials.execution_mode = profile_mode
    return adapter


def model_node(**config: Any) -> SimpleNamespace:
    return SimpleNamespace(config=SimpleNamespace(get=lambda key, default=None: config.get(key)))


class TestGetUnitTestExecutionMode:
    @pytest.mark.parametrize("profile_mode", list(ExecutionMode))
    def test_the_profile_doesnt_decide_for_a_table(self, profile_mode: ExecutionMode) -> None:
        adapter = adapter_with(
            {TESTED_NODE_ID: model_node(materialized="table")}, profile_mode=profile_mode
        )

        assert adapter.get_unit_test_execution_mode(TESTED_NODE_ID) == "snapshot"

    def test_the_streaming_materializations_run_as_streaming_queries(self) -> None:
        adapter = adapter_with(
            {TESTED_NODE_ID: model_node(materialized="streaming_table")},
            profile_mode=ExecutionMode.SNAPSHOT,
        )

        assert adapter.get_unit_test_execution_mode(TESTED_NODE_ID) == "streaming_query"

    def test_another_materialization_uses_the_models_execution_mode_config(self) -> None:
        adapter = adapter_with(
            {TESTED_NODE_ID: model_node(materialized="view", execution_mode="snapshot_ddl")},
            profile_mode=ExecutionMode.STREAMING_QUERY,
        )

        assert adapter.get_unit_test_execution_mode(TESTED_NODE_ID) == "snapshot"

    def test_else_it_uses_the_profiles_mode(self) -> None:
        adapter = adapter_with(
            {TESTED_NODE_ID: model_node(materialized="view")},
            profile_mode=ExecutionMode.SNAPSHOT_DDL,
        )

        assert adapter.get_unit_test_execution_mode(TESTED_NODE_ID) == "snapshot"

    @pytest.mark.parametrize(
        "adapter",
        [
            pytest.param(adapter_with(resolver=object()), id="resolver-without-nodes"),
            pytest.param(adapter_with(resolver=None, nodes=None), id="nodes-is-none"),
            pytest.param(adapter_with({"model.proj.other": model_node()}), id="id-missing"),
        ],
    )
    def test_raises_when_the_tested_model_cant_be_found(self, adapter: ConfluentAdapter) -> None:
        with pytest.raises(DbtRuntimeError, match=TESTED_NODE_ID):
            adapter.get_unit_test_execution_mode(TESTED_NODE_ID)

    def test_raises_when_there_is_no_resolver(self) -> None:
        adapter = adapter_with()
        adapter._macro_resolver = None

        with pytest.raises(DbtRuntimeError, match=TESTED_NODE_ID):
            adapter.get_unit_test_execution_mode(TESTED_NODE_ID)


class TestDataTestExecutionMode:
    @pytest.mark.parametrize("configured", [None, "snapshot"])
    def test_unset_and_snapshot_run_in_snapshot(self, configured: str | None) -> None:
        assert data_test_execution_mode(configured) == "snapshot"

    @pytest.mark.parametrize("configured", ["streaming_query", "snapshot_ddl", "bogus"])
    def test_any_other_value_is_refused_naming_it(self, configured: str) -> None:
        with pytest.raises(DbtRuntimeError, match=configured) as excinfo:
            data_test_execution_mode(configured)

        assert "snapshot only" in str(excinfo.value)

    def test_the_adapter_method_ignores_the_profiles_mode(self) -> None:
        adapter = ConfluentAdapter.__new__(ConfluentAdapter)

        assert adapter.get_data_test_execution_mode(None) == "snapshot"
