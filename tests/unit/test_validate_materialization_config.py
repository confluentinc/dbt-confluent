"""Unit tests for ConfluentAdapter.validate_materialization_config.

The validator raises a clear compile error when a dbt-confluent-specific
config key is set on a materialization that doesn't consume it (e.g.
`statement_properties` on `table`), instead of silently no-op'ing it. It only
ever inspects the closed set of keys dbt-confluent itself defines
(`all_confluent_config_keys()`), so a user's own custom config -- read by
their own hooks/macros -- is never touched, no matter what key name they pick.
"""

import pytest
from dbt_common.exceptions import CompilationError

from dbt.adapters.confluent.impl import MATERIALIZATION_CONFIG_KEYS, ConfluentAdapter


@pytest.fixture
def adapter():
    # bypass __init__ — the validator only needs the method dispatch
    return ConfluentAdapter.__new__(ConfluentAdapter)


class TestAllConfluentConfigKeys:
    def test_returns_sorted_list(self, adapter):
        keys = adapter.all_confluent_config_keys()
        assert keys == sorted(keys)

    def test_includes_every_materialization_specific_key(self, adapter):
        keys = set(adapter.all_confluent_config_keys())
        for expected in (
            "with",
            "distributed_by",
            "connector",
            "statement_properties",
            "start_mode",
            "tableflow",
            "lightning_table",
            "language",
            "artifact_id",
            "path",
            "connections",
        ):
            assert expected in keys


class TestValidateMaterializationConfig:
    def test_unknown_materialization_is_a_no_op(self, adapter):
        """A materialization we don't recognize (e.g. dbt-core's own `seed`,
        `snapshot`) isn't in MATERIALIZATION_CONFIG_KEYS -- never raise for it."""
        adapter.validate_materialization_config("seed", {"anything": "goes"})

    def test_no_observed_config_is_a_no_op(self, adapter):
        adapter.validate_materialization_config("table", {})

    @pytest.mark.parametrize(
        "materialization, observed_config",
        [
            ("table", {"distributed_by": {"columns": ["id"]}}),
            ("table", {"on_schema_drift": "ignore"}),
            ("table", {"statement_name": "custom"}),
            (
                "function",
                {
                    "language": "java",
                    "artifact_id": "cfa-abc123",
                    "path": "com.example.Fn",
                    "connections": ["svc"],
                },
            ),
            ("table", {"compute_pool_id": "lfcp-1"}),
            ("table", {"tableflow": {"formats": "ICEBERG", "storage": {"kind": "Managed"}}}),
            ("view", {"statement_name": "custom"}),
            ("table", {"lightning_table": True}),
            ("streaming_source", {"lightning_table": True}),
            ("streaming_table", {"lightning_table": {"description": "d"}}),
            ("materialized_table", {"lightning_table": True}),
            ("streaming_source", {"connector": "faker", "with": {"a": "b"}}),
            (
                "streaming_source",
                {"tableflow": {"formats": "ICEBERG", "storage": {"kind": "Managed"}}},
            ),
            ("streaming_table", {"with": {"a": "b"}, "statement_properties": {"x": "y"}}),
            (
                "streaming_table",
                {"tableflow": {"formats": "ICEBERG", "storage": {"kind": "Managed"}}},
            ),
            (
                "materialized_table",
                {
                    "with": {"a": "b"},
                    "distributed_by": {"columns": ["id"]},
                    "start_mode": "FROM_BEGINNING",
                    "statement_properties": {"x": "y"},
                },
            ),
            (
                "materialized_table",
                {"tableflow": {"formats": "ICEBERG", "storage": {"kind": "Managed"}}},
            ),
        ],
    )
    def test_supported_config_passes(self, adapter, materialization, observed_config):
        adapter.validate_materialization_config(materialization, observed_config)

    @pytest.mark.parametrize(
        "materialization, observed_config",
        [
            ("table", {"statement_properties": {"sql.tables.scan.idle-timeout": "30 s"}}),
            ("table", {"with": {"changelog.mode": "append"}}),
            ("table", {"connector": "faker"}),
            ("view", {"distributed_by": {"columns": ["id"]}}),
            ("view", {"on_schema_drift": "ignore"}),
            ("streaming_source", {"statement_properties": {"x": "y"}}),
            ("streaming_table", {"connector": "faker"}),
            ("materialized_table", {"on_schema_drift": "ignore"}),
            ("materialized_table", {"connector": "faker"}),
            ("view", {"tableflow": {"formats": "ICEBERG", "storage": {"kind": "Managed"}}}),
            ("function", {"tableflow": {"formats": "ICEBERG", "storage": {"kind": "Managed"}}}),
            ("view", {"lightning_table": True}),
            ("function", {"statement_properties": {"x": "y"}}),
            ("function", {"distributed_by": {"columns": ["id"]}}),
            ("table", {"artifact_id": "cfa-abc123"}),
            ("view", {"path": "com.example.Fn"}),
            ("streaming_table", {"connections": ["svc"]}),
            ("materialized_table", {"language": "java"}),
        ],
        ids=[
            "statement_properties_on_table",
            "with_on_table",
            "connector_on_table",
            "distributed_by_on_view",
            "on_schema_drift_on_view",
            "statement_properties_on_streaming_source",
            "connector_on_streaming_table",
            "on_schema_drift_on_materialized_table",
            "connector_on_materialized_table",
            "tableflow_on_view",
            "tableflow_on_function",
            "lightning_table_on_view",
            "statement_properties_on_function",
            "distributed_by_on_function",
            "artifact_id_on_table",
            "class_on_view",
            "connections_on_streaming_table",
            "language_on_materialized_table",
        ],
    )
    def test_unsupported_config_raises(self, adapter, materialization, observed_config):
        with pytest.raises(CompilationError) as exc_info:
            adapter.validate_materialization_config(materialization, observed_config)
        (offending_key,) = observed_config.keys()
        assert offending_key in str(exc_info.value)
        assert materialization in str(exc_info.value)

    def test_error_lists_every_violation_at_once(self, adapter):
        """Multiple unsupported keys should be reported together, not one at a time."""
        with pytest.raises(CompilationError) as exc_info:
            adapter.validate_materialization_config(
                "table",
                {"statement_properties": {"x": "y"}, "with": {"a": "b"}},
            )
        msg = str(exc_info.value)
        assert "statement_properties" in msg
        assert "with" in msg

    def test_error_names_which_materializations_do_support_it(self, adapter):
        with pytest.raises(CompilationError) as exc_info:
            adapter.validate_materialization_config("table", {"statement_properties": {"x": "y"}})
        msg = str(exc_info.value)
        assert "streaming_table" in msg
        assert "materialized_table" in msg

    def test_ignore_unsupported_config_suppresses_the_error(self, adapter):
        """A model can explicitly opt a specific key out of this check."""
        adapter.validate_materialization_config(
            "table",
            {
                "statement_properties": {"x": "y"},
                "ignore_unsupported_config": ["statement_properties"],
            },
        )

    def test_ignore_unsupported_config_is_scoped_to_listed_keys_only(self, adapter):
        """Ignoring one key must not silently swallow a different violation."""
        with pytest.raises(CompilationError) as exc_info:
            adapter.validate_materialization_config(
                "table",
                {
                    "statement_properties": {"x": "y"},
                    "with": {"a": "b"},
                    "ignore_unsupported_config": ["statement_properties"],
                },
            )
        msg = str(exc_info.value)
        assert "with" in msg
        assert "statement_properties" not in msg

    @pytest.mark.parametrize(
        "bad_value",
        [
            "statement_properties",  # a bare string, not a list
            {"statement_properties": True},  # a dict
            [1, 2],  # list of non-strings
        ],
        ids=["bare_string", "dict", "non_string_items"],
    )
    def test_ignore_unsupported_config_must_be_a_list_of_strings(self, adapter, bad_value):
        with pytest.raises(CompilationError) as exc_info:
            adapter.validate_materialization_config(
                "table",
                {
                    "statement_properties": {"x": "y"},
                    "ignore_unsupported_config": bad_value,
                },
            )
        assert "ignore_unsupported_config" in str(exc_info.value)

    def test_every_materialization_supports_universal_keys(self, adapter):
        """statement_name and compute_pool_id must never be flagged, regardless
        of materialization -- every `statement()` call can read them."""
        for materialization in MATERIALIZATION_CONFIG_KEYS:
            adapter.validate_materialization_config(
                materialization,
                {"statement_name": "custom", "compute_pool_id": "lfcp-1"},
            )


class TestMaterializationConsumes:
    """Gates the `tableflow` / `lightning_table` pre-DDL checks in the
    `validate_materialization_config()` macro, so a key opted out with
    `ignore_unsupported_config` on a materialization that doesn't consume it
    (e.g. `view`) is left to the user's own macros, not validated as ours."""

    @pytest.mark.parametrize("key", ["tableflow", "lightning_table"])
    def test_kafka_backed_materializations_consume_feature_keys(self, adapter, key):
        for materialization in (
            "table",
            "streaming_source",
            "streaming_table",
            "materialized_table",
        ):
            assert adapter.materialization_consumes(materialization, key)

    @pytest.mark.parametrize("key", ["tableflow", "lightning_table"])
    @pytest.mark.parametrize("materialization", ["view", "function"])
    def test_topicless_materializations_do_not(self, adapter, materialization, key):
        assert not adapter.materialization_consumes(materialization, key)

    def test_unknown_materialization_is_assumed_to_consume(self, adapter):
        # validate_materialization_config doesn't police these either; keep the checks on.
        assert adapter.materialization_consumes("my_custom_materialization", "lightning_table")


class TestRequirePositiveFeatureConfig:
    """The pre-DDL check in helpers.sql's `validate_materialization_config()`. dbt can only turn
    `tableflow` / `lightning_table` on (turning them off is not supported yet, and `false` is
    reserved for that), so a config is either absent or a positive block. Anything that reads as
    "off" is rejected here, before any credential check or DDL."""

    @pytest.mark.parametrize("feature", ["tableflow", "lightning_table"])
    def test_false_is_reserved(self, adapter, feature):
        with pytest.raises(
            CompilationError, match=rf"'{feature}=false' is not supported yet"
        ) as e:
            adapter.require_positive_feature_config(feature, False)
        assert "reserved for turning" in str(e.value)
        assert f"remove `{feature}`" in str(e.value)

    @pytest.mark.parametrize("feature", ["tableflow", "lightning_table"])
    def test_empty_mapping_is_rejected(self, adapter, feature):
        with pytest.raises(CompilationError, match=rf"'{feature}' is an empty mapping"):
            adapter.require_positive_feature_config(feature, {})

    @pytest.mark.parametrize(
        ("feature", "value"),
        [
            ("lightning_table", True),
            ("lightning_table", {"description": "d"}),
            ("tableflow", {"table_formats": "ICEBERG"}),
        ],
    )
    def test_positive_values_pass_through_to_full_validation(self, adapter, feature, value):
        # Only `false` and `{}` are refused here; whether the rest is *valid* is each feature's
        # own full validation (`validate_lightning_table_config`, `validate_tableflow_config`).
        adapter.require_positive_feature_config(feature, value)


VALID_TABLEFLOW = {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}


class TestValidateTableflowConfig:
    """`tableflow` is validated in full before any DDL, like `lightning_table`: a bad config
    fails before a table is created, and before a `--full-refresh` drops the existing one. The
    check is a pure function of the config, so the adapter here has no connection at all: any
    attempt to reach the driver would raise `AttributeError`."""

    def test_absent_is_skipped(self, adapter):
        adapter.validate_tableflow_config(None)

    def test_valid_config_passes(self, adapter):
        adapter.validate_tableflow_config(VALID_TABLEFLOW)
        adapter.validate_tableflow_config(
            {**VALID_TABLEFLOW, "table_formats": ["DELTA", "ICEBERG"]}
        )

    @pytest.mark.parametrize(
        ("config", "match"),
        [
            (True, "must be a mapping"),  # valid for lightning_table, meaningless for tableflow
            ("ICEBERG", "must be a mapping"),
            (1, "must be a mapping"),
            (["table_formats"], "must be a mapping"),
            (False, "not supported yet"),
            ({}, "empty mapping"),
            ({"bogus": 1, **VALID_TABLEFLOW}, "unknown key"),
            ({"storage": {"kind": "Managed"}}, "table_formats"),
            ({"table_formats": "ICEBERG"}, "storage"),
            ({"table_formats": "PARQUET", "storage": {"kind": "Managed"}}, "table_formats"),
        ],
    )
    def test_invalid_config_is_rejected(self, adapter, config, match):
        with pytest.raises(CompilationError, match=match):
            adapter.validate_tableflow_config(config)
