"""Unit tests for tableflow.reconcile_tableflow_config.

Called on every run a model configures `tableflow`, regardless of whether
the relation was just created, already existed, or is being restarted --
there's a single rule: not enabled -> enable with the current config;
already enabled -> diff the live config against the desired one and PATCH
only if something actually changed (see #101).
"""

from unittest.mock import MagicMock

import pytest
from confluent_sql import (
    AzureAdlsStorage,
    ByobAwsStorage,
    GcsStorage,
    ManagedStorage,
    TableFormat,
)
from confluent_sql.exceptions import (
    OperationalError,
    ProgrammingError,
    TableflowTopicAlreadyExistsError,
    TableflowTopicNotFoundError,
)
from dbt_common.exceptions import CompilationError, DbtDatabaseError

from dbt.adapters.confluent import control_plane, tableflow
from tests.unit._helpers import make_topic
from tests.unit._helpers import relation as make_relation


class TestEnsureTableflowConfig:
    @pytest.fixture
    def handle(self):
        # Default: not enabled yet -- the common case, and the one where
        # this method is actually expected to call TableflowApi.enable.
        handle = MagicMock()
        handle.get_tableflow_api().get.side_effect = TableflowTopicNotFoundError(
            "not enabled", table_name="my_table"
        )
        return handle

    @pytest.fixture
    def rel(self):
        return make_relation("my_table")

    @pytest.fixture
    def logger(self, monkeypatch):
        mock = MagicMock()
        monkeypatch.setattr("dbt.adapters.confluent.tableflow.logger", mock)
        return mock

    # --- config-unset no-op ---

    def test_none_config_is_a_no_op(self, handle):
        tableflow.reconcile_tableflow_config(handle, make_relation("t"), None)
        handle.get_tableflow_api().get.assert_not_called()
        handle.get_tableflow_api().enable.assert_not_called()

    @pytest.mark.parametrize(
        ("config", "match"),
        [
            (False, "not supported yet.*reserved for turning"),
            ({}, "empty mapping"),
            (0, "must be a mapping"),
            ("", "must be a mapping"),
            ([], "must be a mapping"),
        ],
    )
    def test_anything_but_a_positive_config_is_an_error_before_any_api_call(
        self, handle, config, match
    ):
        with pytest.raises(CompilationError, match=match):
            tableflow.reconcile_tableflow_config(handle, make_relation("t"), config)
        handle.get_tableflow_api().get.assert_not_called()
        handle.get_tableflow_api().enable.assert_not_called()

    # --- not enabled -> enable ---

    def test_not_enabled_enables_with_current_config(self, handle, rel, logger):
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        handle.get_tableflow_api().enable.assert_called_once()
        call = handle.get_tableflow_api().enable.call_args
        assert call.args[0] == "my_table"
        assert call.kwargs["table_formats"] == [TableFormat.ICEBERG]
        assert call.kwargs["storage"] == ManagedStorage()
        assert call.kwargs["config"] is None
        # This blocks for up to 300s by default (waiting for RUNNING), so it
        # must be logged at info, not debug, to be visible without --debug.
        logger.info.assert_called_once()
        assert "my_table" in logger.info.call_args.args[0]

    def test_multiple_formats(self, handle, rel):
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}}
        )
        call = handle.get_tableflow_api().enable.call_args
        assert call.kwargs["table_formats"] == [TableFormat.ICEBERG, TableFormat.DELTA]

    def test_byob_aws_storage(self, handle, rel):
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {
                    "kind": "ByobAws",
                    "bucket_name": "my-bucket",
                    "provider_integration_id": "cspi-123",
                },
            },
        )
        call = handle.get_tableflow_api().enable.call_args
        assert call.kwargs["storage"] == ByobAwsStorage(
            bucket_name="my-bucket", provider_integration_id="cspi-123"
        )

    def test_azure_adls_storage(self, handle, rel):
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {
                    "kind": "AzureDataLakeStorageGen2",
                    "storage_account_name": "acct",
                    "container_name": "container",
                    "provider_integration_id": "cspi-123",
                },
            },
        )
        call = handle.get_tableflow_api().enable.call_args
        assert call.kwargs["storage"] == AzureAdlsStorage(
            storage_account_name="acct",
            container_name="container",
            provider_integration_id="cspi-123",
        )

    def test_gcs_storage(self, handle, rel):
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {
                    "kind": "GoogleCloudStorage",
                    "bucket_name": "my-bucket",
                    "provider_integration_id": "cspi-123",
                },
            },
        )
        call = handle.get_tableflow_api().enable.call_args
        assert call.kwargs["storage"] == GcsStorage(
            bucket_name="my-bucket", provider_integration_id="cspi-123"
        )

    def test_retention_and_error_handling_build_topic_config(self, handle, rel):
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {
                    "retention_ms": 604800000,
                    "data_retention_ms": 0,
                    "error_handling": {"mode": "LOG", "target": "my_dlq"},
                },
            },
        )
        call = handle.get_tableflow_api().enable.call_args
        topic_config = call.kwargs["config"]
        assert topic_config.retention_ms == 604800000
        assert topic_config.data_retention_ms == 0
        assert topic_config.error_handling.mode == "LOG"
        assert topic_config.error_handling.target == "my_dlq"

    def test_no_optional_fields_passes_no_topic_config(self, handle, rel):
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        assert handle.get_tableflow_api().enable.call_args.kwargs["config"] is None

    # --- already enabled -> diff, PATCH only if something changed ---

    def test_already_enabled_matching_config_is_a_noop(self, handle, rel, logger):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        handle.get_tableflow_api().enable.assert_not_called()
        handle.get_tableflow_api().update.assert_not_called()
        logger.info.assert_not_called()
        logger.warning.assert_not_called()

    def test_already_enabled_matching_config_but_failed_warns(self, handle, rel, logger):
        """A no-op patch (config matches) must still surface an unhealthy topic -- e.g. one
        suspended by a poison-pill record under error_handling: {mode: 'SUSPEND'} -- rather
        than let the run report success while Tableflow is actually dead, with no path to
        notice. A warning, not a failure: dbt has no way to fix this (un-suspending is a
        human's call), only to surface it."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            table_formats=("ICEBERG",),
            phase="FAILED",
            error_message="poison pill record at offset 42",
            failing_table_formats=[{"format": "ICEBERG", "error_message": "bad schema"}],
        )
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        handle.get_tableflow_api().enable.assert_not_called()
        handle.get_tableflow_api().update.assert_not_called()
        logger.warning.assert_called_once()
        message = logger.warning.call_args.args[0]
        assert "my_table" in message
        assert "FAILED" in message
        assert "poison pill record at offset 42" in message
        assert "ICEBERG: bad schema" in message

    def test_already_enabled_matching_config_but_pending_does_not_warn(self, handle, rel, logger):
        """PENDING is a normal state to be caught in -- e.g. an external, non-dbt enable that
        hasn't come up yet -- not a problem, so only FAILED triggers the warning."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            table_formats=("ICEBERG",), phase="PENDING"
        )
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        logger.warning.assert_not_called()

    # --- already enabled, storage changed -> no in-place PATCH path, so recreate (#101) ---

    @pytest.mark.parametrize(
        ("existing_storage", "desired_storage_config", "expected_storage"),
        [
            (
                ManagedStorage(),
                {
                    "kind": "ByobAws",
                    "bucket_name": "my-bucket",
                    "provider_integration_id": "cspi-123",
                },
                ByobAwsStorage(bucket_name="my-bucket", provider_integration_id="cspi-123"),
            ),
            (
                ManagedStorage(),
                {
                    "kind": "AzureDataLakeStorageGen2",
                    "storage_account_name": "acct",
                    "container_name": "container",
                    "provider_integration_id": "cspi-123",
                },
                AzureAdlsStorage(
                    storage_account_name="acct",
                    container_name="container",
                    provider_integration_id="cspi-123",
                ),
            ),
            (
                ManagedStorage(),
                {
                    "kind": "GoogleCloudStorage",
                    "bucket_name": "my-bucket",
                    "provider_integration_id": "cspi-123",
                },
                GcsStorage(bucket_name="my-bucket", provider_integration_id="cspi-123"),
            ),
            (
                # Same check, in the other direction: confirms the generic dataclass-equality
                # change detection isn't only exercised when a non-Managed kind is the *new*
                # value -- it doesn't matter which side of the diff a kind is on.
                GcsStorage(bucket_name="my-bucket", provider_integration_id="cspi-123"),
                {"kind": "Managed"},
                ManagedStorage(),
            ),
        ],
        ids=["to_byob_aws", "to_azure_adls", "to_gcs", "from_gcs_to_managed"],
    )
    def test_already_enabled_storage_changed_recreates_topic(
        self, handle, rel, logger, existing_storage, desired_storage_config, expected_storage
    ):
        """`storage` is immutable via PATCH, but not actually unchangeable: disabling and
        re-enabling only ever touches the Tableflow sink, never the underlying Kafka topic
        or its data, and re-enabling backfills the full topic history -- so this is the
        right response to a storage change, not a `--full-refresh`. Applies uniformly to
        every storage kind via the generic `desired.storage != existing.spec.storage`
        dataclass-equality check (no per-kind dispatch), so one parametrized test covers
        all of them rather than one hand-written test per kind."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            table_formats=("ICEBERG",), storage=existing_storage
        )
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {"table_formats": "ICEBERG", "storage": desired_storage_config},
        )
        handle.get_tableflow_api().disable.assert_called_once_with("my_table")
        handle.get_tableflow_api().update.assert_not_called()
        handle.get_tableflow_api().enable.assert_called_once()
        call = handle.get_tableflow_api().enable.call_args
        assert call.args[0] == "my_table"
        assert call.kwargs["storage"] == expected_storage
        # table_formats/config are re-applied fresh from the current dbt config, same as
        # any other create -- not just whatever happened to be already running.
        assert call.kwargs["table_formats"] == [TableFormat.ICEBERG]
        # One info log announcing the storage-change recreate, one for the enable itself.
        assert logger.info.call_count == 2
        assert "my_table" in logger.info.call_args.args[0]

    def test_already_enabled_storage_change_disable_race_is_tolerated(self, handle, rel):
        """Narrow race: something else already disabled Tableflow between our GET and this
        DELETE. Must not raise -- proceed straight to enabling with the desired config,
        same as if it had never been enabled."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        handle.get_tableflow_api().disable.side_effect = TableflowTopicNotFoundError(
            "not enabled", table_name="my_table"
        )
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "ByobAws", "bucket_name": "b", "provider_integration_id": "i"},
            },
        )
        handle.get_tableflow_api().enable.assert_called_once()

    # --- retention_ms / data_retention_ms: unchanged, changed, and unchanged-but-cross-typed ---
    #
    # Both fields go through the exact same comparison shape in compute_tableflow_patch, so
    # every case below is parametrized over both rather than only ever exercising retention_ms.

    @pytest.mark.parametrize("field", ["retention_ms", "data_retention_ms"])
    def test_unchanged_retention_field_is_a_noop(self, handle, rel, field):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(config={field: 604800000})
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {field: 604800000},
            },
        )
        handle.get_tableflow_api().update.assert_not_called()

    @pytest.mark.parametrize("field", ["retention_ms", "data_retention_ms"])
    def test_unchanged_retention_field_ignores_int_vs_string_type(self, handle, rel, field):
        """The API round-trips these fields as strings even though dbt config supplies an int
        -- that alone must not look like drift."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(config={field: "604800000"})
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {field: 604800000},
            },
        )
        handle.get_tableflow_api().update.assert_not_called()

    @pytest.mark.parametrize("field", ["retention_ms", "data_retention_ms"])
    def test_changed_retention_field_sends_update(self, handle, rel, field):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(config={field: "1209600000"})
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {field: 604800000},
            },
        )
        handle.get_tableflow_api().enable.assert_not_called()
        handle.get_tableflow_api().update.assert_called_once()
        call = handle.get_tableflow_api().update.call_args
        assert call.args[0] == "my_table"
        assert call.kwargs["table_formats"] is None  # unchanged formats left alone
        # In wire form (a str), like everything else desired is built from -- not the
        # int dbt config happened to supply; nothing about what's sent changes either way.
        assert call.kwargs["config"].to_spec() == {field: "604800000"}

    def test_already_enabled_changed_formats_sends_update(self, handle, rel):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}}
        )
        call = handle.get_tableflow_api().update.call_args
        assert call.kwargs["table_formats"] == [TableFormat.ICEBERG, TableFormat.DELTA]
        assert call.kwargs["config"] is None  # unchanged config left alone

    def test_already_enabled_same_formats_different_order_is_a_noop(self, handle, rel):
        """`desired.table_formats` is always canonically ordered (ICEBERG before DELTA), but
        the server's response order isn't guaranteed to match -- comparing as lists instead of
        sets would see this as drift on every single run and PATCH pointlessly, exactly the
        failure `tableflow`'s diffing is meant to eliminate (#101)."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            table_formats=("DELTA", "ICEBERG")
        )
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}}
        )
        handle.get_tableflow_api().enable.assert_not_called()
        handle.get_tableflow_api().update.assert_not_called()

    def test_already_enabled_config_removed_leaves_existing_values(self, handle, rel):
        """`retention_ms`/`data_retention_ms`/`error_handling` are optional on the request
        but not on the resource -- the server rejects clearing them. So a `tableflow` block
        with no `config` sub-object leaves whatever's already set server-side alone, rather
        than attempting (and having rejected) an explicit delete."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            config={
                "retention_ms": "604800000",
                "data_retention_ms": "2592000000",
                "error_handling": {"mode": "LOG", "target": "my_dlq"},
            }
        )
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        handle.get_tableflow_api().update.assert_not_called()

    def test_already_enabled_config_removed_is_a_noop(self, handle, rel):
        """The tableflow configurations are all required, though some have server-side defaults.
        Since you can't remove them, dbt treats missing config values as a no-op (keep the server
        value, regardless of whether it matches the defatul). This is similar to how dbt manages
        only the tables that are declared in its models currently, and does not "undo" things that
        are not explicitly declared. To revert to a server default, you would set that value in
        your config explicitly.
        """
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            config={"error_handling": {"mode": "SUSPEND"}}
        )
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        handle.get_tableflow_api().update.assert_not_called()

    def test_already_enabled_changed_error_handling_target_includes_mode(self, handle, rel):
        """The discriminated-union bug this diffing exists to avoid (#101): `error_handling`
        is a `mode` + mode-specific-fields union, and the server needs `mode` in the patch
        even when only `target` changed -- a naive per-field diff would omit it since `mode`
        itself didn't change."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            config={"error_handling": {"mode": "LOG", "target": "old_dlq"}}
        )
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {"error_handling": {"mode": "LOG", "target": "new_dlq"}},
            },
        )
        config = handle.get_tableflow_api().update.call_args.kwargs["config"]
        assert config.to_spec() == {"error_handling": {"mode": "LOG", "target": "new_dlq"}}

    def test_already_enabled_changed_error_handling_mode_sends_whole_object(self, handle, rel):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            config={"error_handling": {"mode": "SUSPEND"}}
        )
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {"error_handling": {"mode": "LOG", "target": "my_dlq"}},
            },
        )
        config = handle.get_tableflow_api().update.call_args.kwargs["config"]
        assert config.to_spec() == {"error_handling": {"mode": "LOG", "target": "my_dlq"}}

    def test_already_enabled_matching_error_handling_is_a_noop(self, handle, rel):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(
            config={"error_handling": {"mode": "LOG", "target": "my_dlq"}}
        )
        tableflow.reconcile_tableflow_config(
            handle,
            rel,
            {
                "table_formats": "ICEBERG",
                "storage": {"kind": "Managed"},
                "config": {"error_handling": {"mode": "LOG", "target": "my_dlq"}},
            },
        )
        handle.get_tableflow_api().update.assert_not_called()

    def test_already_enabled_update_blocks_by_default_logged_at_info(self, handle, rel, logger):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}}
        )
        logger.info.assert_called_once()
        assert "my_table" in logger.info.call_args.args[0]

    def test_already_enabled_update_race_fails_as_concurrent_change(self, handle, rel):
        """Disabled concurrently between our GET and this PATCH. Must fail rather than
        report success for a config that was never applied."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        err = TableflowTopicNotFoundError("not enabled", table_name="my_table")
        handle.get_tableflow_api().update.side_effect = err
        with pytest.raises(DbtDatabaseError, match="concurrently") as exc_info:
            tableflow.reconcile_tableflow_config(
                handle,
                rel,
                {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}},
            )
        assert exc_info.value.__cause__ is err

    def test_already_enabled_does_not_call_update_when_config_unset(self, handle, rel, logger):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic()
        tableflow.reconcile_tableflow_config(handle, rel, None)
        handle.get_tableflow_api().get.assert_not_called()
        handle.get_tableflow_api().update.assert_not_called()

    def test_update_error_is_wrapped_as_dbt_database_error(self, handle, rel):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        err = OperationalError("internal server error", http_status_code=500)
        handle.get_tableflow_api().update.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle,
                rel,
                {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}},
            )
        assert exc_info.value.__cause__ is err
        assert "my_table" in str(exc_info.value)

    def test_update_auth_error_names_profile_field(self, handle, rel):
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = make_topic(table_formats=("ICEBERG",))
        err = ProgrammingError(
            "Kafka cluster lookups require a global API key "
            "(global_api_key/global_api_secret) or auth='oauth'; neither was supplied to "
            "connect()."
        )
        handle.get_tableflow_api().update.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle,
                rel,
                {"table_formats": ["ICEBERG", "DELTA"], "storage": {"kind": "Managed"}},
            )
        assert exc_info.value.__cause__ is err
        assert "global_api_key" in str(exc_info.value)

    # --- error wrapping ---

    def test_get_error_is_wrapped_as_dbt_database_error(self, handle, rel):
        err = OperationalError("gateway timeout", http_status_code=504)
        handle.get_tableflow_api().get.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value.__cause__ is err
        handle.get_tableflow_api().enable.assert_not_called()

    def test_enable_error_is_wrapped_as_dbt_database_error(self, handle, rel):
        err = OperationalError("topic did not reach RUNNING within 300 seconds")
        handle.get_tableflow_api().enable.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value.__cause__ is err
        assert "my_table" in str(exc_info.value)

    def test_custom_bucket_to_managed_grace_period_gets_actionable_message(self, handle, rel):
        """This specific 400 hits even after confluent_sql's own wait_for_removal has already
        confirmed the topic is gone -- Confluent enforces an undocumented, unpollable grace
        period on the custom-bucket -> managed-storage switch specifically. The raw driver
        message must be replaced with one that explains the constraint and the --full-refresh
        workaround, not just re-wrapped as-is."""
        err = OperationalError(
            "Error enabling Tableflow '400' - Bad Request: this topic was previously enabled "
            "with a custom bucket. To switch to a Confluent-managed bucket, please disable "
            "Tableflow on this topic, wait for cleanup to complete, then re-enable Tableflow "
            "with the new storage configuration. Note: if you have already disabled Tableflow, "
            "there is a 1 hour grace period before deletion begins",
            http_status_code=400,
        )
        handle.get_tableflow_api().enable.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value.__cause__ is err
        message = str(exc_info.value)
        assert "grace period" in message
        assert "--full-refresh" in message
        assert "wiping" in message

    def test_already_exists_is_retried_until_it_clears(self, handle, rel, monkeypatch):
        """A create right after a confirmed-absent check can hit a stale record that is
        still being torn down; the create is retried and succeeds once it's gone."""
        monkeypatch.setattr(
            control_plane, "sleep_with_backoff", lambda timeout, started_at: iter(range(5))
        )
        enabled = make_topic()
        handle.get_tableflow_api().enable.side_effect = [
            TableflowTopicAlreadyExistsError("already enabled", table_name="my_table"),
            TableflowTopicAlreadyExistsError("already enabled", table_name="my_table"),
            enabled,
        ]
        tableflow.reconcile_tableflow_config(
            handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
        )
        assert handle.get_tableflow_api().enable.call_count == 3

    def test_already_exists_that_never_clears_fails_telling_user_to_retry(
        self, handle, rel, monkeypatch
    ):
        monkeypatch.setattr(
            control_plane, "sleep_with_backoff", lambda timeout, started_at: iter(range(2))
        )
        err = TableflowTopicAlreadyExistsError("already enabled", table_name="my_table")
        handle.get_tableflow_api().enable.side_effect = err
        with pytest.raises(DbtDatabaseError, match="Re-run this model") as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value.__cause__ is err
        assert handle.get_tableflow_api().enable.call_count == 3  # first attempt + 2 retries

    # --- Tableflow control-plane auth errors -> actionable guidance ---

    def test_get_auth_error_names_profile_field(self, handle, rel):
        """A Flink-region-only profile can't resolve the Kafka cluster id
        Tableflow needs. The raw driver message points at `connect()`'s
        `database_kafka_cluster_id`, a parameter this adapter doesn't expose
        -- the wrapped error must instead name the actual profile field."""
        err = ProgrammingError(
            "Kafka cluster lookups require a global API key "
            "(global_api_key/global_api_secret) or auth='oauth'; neither was supplied to "
            "connect()."
        )
        handle.get_tableflow_api().get.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value.__cause__ is err
        assert "global_api_key" in str(exc_info.value)
        assert "database_kafka_cluster_id" in str(exc_info.value)
        handle.get_tableflow_api().enable.assert_not_called()

    def test_enable_auth_error_names_profile_field(self, handle, rel):
        err = ProgrammingError(
            "Kafka cluster lookups require a global API key "
            "(global_api_key/global_api_secret) or auth='oauth'; neither was supplied to "
            "connect()."
        )
        handle.get_tableflow_api().enable.side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value.__cause__ is err
        assert "global_api_key" in str(exc_info.value)

    def test_get_unrelated_programming_error_bubbles_up_unchanged(self, handle, rel):
        """Not every ProgrammingError is the cluster-id auth case -- an
        unrecognized one must not be mislabeled with auth guidance."""
        err = ProgrammingError("SQL statement cannot be empty")
        handle.get_tableflow_api().get.side_effect = err
        with pytest.raises(ProgrammingError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value is err
        handle.get_tableflow_api().enable.assert_not_called()

    def test_enable_unrelated_programming_error_bubbles_up_unchanged(self, handle, rel):
        err = ProgrammingError("SQL statement cannot be empty")
        handle.get_tableflow_api().enable.side_effect = err
        with pytest.raises(ProgrammingError) as exc_info:
            tableflow.reconcile_tableflow_config(
                handle, rel, {"table_formats": "ICEBERG", "storage": {"kind": "Managed"}}
            )
        assert exc_info.value is err


class TestEnsureTableflowConfigMalformedConfig:
    """`tableflow` isn't validated eagerly at compile time (unlike
    distributed_by/start_mode): it's only ever applied via an API call made
    after the table already exists, so a bad value can't doom a
    --full-refresh recreate. This is the only place it's validated -- these
    cases must all raise CompilationError before ever reaching the driver.
    """

    @pytest.fixture
    def handle(self):
        # Not enabled yet -- reach the translation/enable path, not the
        # already-enabled warn path.
        handle = MagicMock()
        handle.get_tableflow_api().get.side_effect = TableflowTopicNotFoundError(
            "not enabled", table_name="my_table"
        )
        return handle

    @pytest.fixture
    def rel(self):
        return make_relation("my_table")

    @pytest.mark.parametrize(
        "bad_config, expected_substring",
        [
            (["ICEBERG"], "must be a mapping"),
            ("ICEBERG", "must be a mapping"),
            ({"storage": {"kind": "Managed"}, "bogus": 1}, "unknown key(s): bogus"),
            ({"storage": {"kind": "Managed"}}, "'tableflow.table_formats' is required"),
            (
                {"table_formats": [], "storage": {"kind": "Managed"}},
                "'tableflow.table_formats' is required",
            ),
            (
                {"table_formats": ["PARQUET"], "storage": {"kind": "Managed"}},
                "'tableflow.table_formats' is invalid",
            ),
            (
                {"table_formats": "iceberg", "storage": {"kind": "Managed"}},
                "'tableflow.table_formats' is invalid",
            ),
            ({"table_formats": "ICEBERG"}, "'tableflow.storage' is required"),
            (
                {"table_formats": "ICEBERG", "storage": "managed"},
                "'tableflow.storage' is required",
            ),
            (
                {"table_formats": "ICEBERG", "storage": {"kind": "s3"}},
                "'tableflow.storage.kind' must be one of",
            ),
            (
                {"table_formats": "ICEBERG", "storage": {"kind": "ByobAws"}},
                "'tableflow.storage' of kind 'ByobAws' is invalid",
            ),
            (
                {"table_formats": "ICEBERG", "storage": {"kind": "GoogleCloudStorage"}},
                "'tableflow.storage' of kind 'GoogleCloudStorage' is invalid",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {
                        "kind": "Managed",
                        "bucket_name": "extra",
                    },
                },
                "'tableflow.storage' of kind 'Managed' is invalid",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {
                        "kind": "ByobAws",
                        "bucket_name": 12345,
                        "provider_integration_id": "cspi-1",
                    },
                },
                "'tableflow.storage.bucket_name' must be a string",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {
                        "kind": "AzureDataLakeStorageGen2",
                        "storage_account_name": "acct",
                        "container_name": 999,
                        "provider_integration_id": "cspi-1",
                    },
                },
                "'tableflow.storage.container_name' must be a string",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"retention_ms": -1},
                },
                "must be a non-negative integer",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"retention_ms": True},
                },
                "must be a non-negative integer",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"retention_ms": "not-a-number"},
                },
                "must be a non-negative integer",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"retention_ms": [1, 2, 3]},
                },
                "must be a non-negative integer",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"error_handling": "SUSPEND"},
                },
                "must be a mapping with a 'mode' key",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"error_handling": {"mode": "retry"}},
                },
                "'tableflow.config.error_handling.mode' must be one of",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"error_handling": {"mode": "SUSPEND", "target": "x"}},
                },
                "'tableflow.config.error_handling' of mode 'SUSPEND' is invalid",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"error_handling": {"mode": "LOG", "target": 123}},
                },
                "'tableflow.config.error_handling.target' must be a string",
            ),
            (
                {"table_formats": "ICEBERG", "storage": {"kind": ["Managed"]}},
                "'tableflow.storage.kind' must be one of",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"error_handling": {"mode": ["LOG"]}},
                },
                "'tableflow.config.error_handling.mode' must be one of",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": ["not", "dict"],
                },
                "'tableflow.config' must be a mapping",
            ),
            (
                {
                    "table_formats": "ICEBERG",
                    "storage": {"kind": "Managed"},
                    "config": {"retention_ms": 1, "bogus": 1},
                },
                "'tableflow.config' has unknown key(s): bogus",
            ),
        ],
        ids=[
            "list_not_dict",
            "string_not_dict",
            "unknown_top_level_key",
            "missing_formats",
            "empty_formats",
            "unknown_format",
            "lowercase_format_no_longer_accepted",
            "missing_storage",
            "storage_not_dict",
            "unknown_storage_kind",
            "byob_aws_missing_required_keys",
            "gcs_missing_required_keys",
            "managed_with_extra_key",
            "byob_aws_bucket_name_not_a_string",
            "azure_adls_container_name_not_a_string",
            "negative_retention_ms",
            "bool_retention_ms",
            "non_numeric_string_retention_ms",
            "list_retention_ms",
            "error_handling_not_dict",
            "unknown_error_handling_mode",
            "target_not_allowed_outside_log",
            "target_not_a_string",
            "unhashable_storage_kind",
            "unhashable_error_handling_mode",
            "config_not_dict",
            "unknown_config_key",
        ],
    )
    def test_malformed_config_raises_before_touching_driver(
        self, handle, rel, bad_config, expected_substring
    ):
        with pytest.raises(CompilationError) as excinfo:
            tableflow.reconcile_tableflow_config(handle, rel, bad_config)
        assert expected_substring in str(excinfo.value), (
            f"Expected error containing {expected_substring!r}, got: {excinfo.value}"
        )
        # Validated before any driver call, including the TableflowApi.get check --
        # an unrelated connection/auth error there must never mask a config error.
        handle.get_tableflow_api().get.assert_not_called()
        handle.get_tableflow_api().enable.assert_not_called()

    def test_malformed_config_raises_even_when_already_enabled(self, handle, rel):
        """A malformed config must surface its own error rather than being
        swallowed by the already-enabled warn-and-return path."""
        handle.get_tableflow_api().get.side_effect = None
        handle.get_tableflow_api().get.return_value = MagicMock()
        with pytest.raises(CompilationError):
            tableflow.reconcile_tableflow_config(handle, rel, {"table_formats": "PARQUET"})
        handle.get_tableflow_api().get.assert_not_called()

    def test_malformed_config_raises_even_when_get_tableflow_would_error(self, handle, rel):
        """A malformed config must surface its own error rather than being
        masked by an unrelated connection/auth error from TableflowApi.get."""
        handle.get_tableflow_api().get.side_effect = OperationalError(
            "gateway timeout", http_status_code=504
        )
        with pytest.raises(CompilationError):
            tableflow.reconcile_tableflow_config(handle, rel, {"table_formats": "PARQUET"})
        handle.get_tableflow_api().get.assert_not_called()


class TestReraiseTableflowAuthError:
    @pytest.mark.parametrize(
        "message",
        [
            "Kafka cluster lookups require a global API key "
            "(global_api_key/global_api_secret) or auth='oauth'; neither was supplied to "
            "connect().",
            "Tableflow requires a global API key or a tableflow_api_key/tableflow_api_secret "
            "pair; neither was supplied to connect().",
        ],
    )
    def test_driver_missing_global_key_messages_are_rewritten(self, message):
        err = ProgrammingError(message)
        with pytest.raises(DbtDatabaseError, match="database_kafka_cluster_id") as exc_info:
            tableflow.reraise_tableflow_auth_error(err)
        assert exc_info.value.__cause__ is err

    def test_unrelated_programming_error_is_reraised_unchanged(self):
        err = ProgrammingError("Tableflow is not reachable with a BYOIDC bearer token")
        with pytest.raises(ProgrammingError) as exc_info:
            tableflow.reraise_tableflow_auth_error(err)
        assert exc_info.value is err
