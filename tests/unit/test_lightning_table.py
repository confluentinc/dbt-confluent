"""Unit tests for `lightning_table`: config validation, reconcile against the (mocked) RTCE API,
and `ConfluentAdapter.disable_lightning_table_if_enabled`. Mirrors `test_tableflow.py`."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from confluent_sql import RtceApi, RtcePhase, RtceTopic
from confluent_sql.exceptions import (
    OperationalError,
    ProgrammingError,
    RtceTopicAlreadyExistsError,
    RtceTopicNotFoundError,
)
from dbt_common.exceptions import CompilationError, DbtDatabaseError

from dbt.adapters.confluent import control_plane, lightning_table
from dbt.adapters.confluent.impl import ConfluentAdapter
from dbt.adapters.confluent.lightning_table import LightningTableDesiredState as Desired
from tests.unit._helpers import relation as make_relation

NOT_FOUND = RtceTopicNotFoundError("not enabled", table_name="my_table")
EXISTS = RtceTopicAlreadyExistsError("exists", table_name="my_table")
NO_KEY = ProgrammingError(
    "Lightning tables require a global API key or a cloud_api_key/cloud_api_secret pair; "
    "neither was supplied to connect()."
)
NO_CLOUD = ProgrammingError(
    "Lightning tables are scoped to a cloud and region, which can't be determined from this "
    "connection's endpoint."
)


def make_rtce_topic(description="a table", phase="ACTIVE", error_message=None) -> RtceTopic:
    status: dict = {"phase": phase}
    if error_message:
        status["error_message"] = error_message
        status["resolution"] = "Fix it."
    return RtceTopic.from_response(
        {
            "spec": {"topic_name": "my_table", "description": description},
            "status": status,
        }
    )


@pytest.fixture
def api():
    return MagicMock()


@pytest.fixture
def handle(api):
    handle = MagicMock()
    handle.get_rtce_api.return_value = api
    api.get.side_effect = NOT_FOUND  # default: not enabled yet
    return handle


@pytest.fixture
def rel():
    return make_relation("my_table")


@pytest.fixture
def logger(monkeypatch):
    mock = MagicMock()
    monkeypatch.setattr("dbt.adapters.confluent.lightning_table.logger", mock)
    monkeypatch.setattr("dbt.adapters.confluent.control_plane.logger", mock)
    return mock


class TestFromSpec:
    @pytest.mark.parametrize(
        ("config", "model_description", "expected"),
        [
            (True, "model desc", "model desc"),
            ({"description": "explicit"}, "model desc", "explicit"),
            ({"description": "explicit"}, None, "explicit"),
            ({"description": None}, "model desc", "model desc"),
            (True, "  padded  ", "padded"),  # leading and trailing whitespace is trimmed
            (True, "folded yaml block\n", "folded yaml block"),  # `>` / `|` scalars end in "\n"
            ({"description": "\n explicit \r\n\t"}, "model desc", "explicit"),
            (True, "inner  spacing\nis kept\n", "inner  spacing\nis kept"),
            (True, "x" * 2048, "x" * 2048),
            (True, "x" * 2048 + "\n\n", "x" * 2048),  # the limit applies to the trimmed text
            (True, "  " + "x" * 2048 + "  ", "x" * 2048),
        ],
    )
    def test_resolves_description(self, config, model_description, expected):
        assert Desired.from_spec(config, model_description).description == expected

    @pytest.mark.parametrize(
        ("config", "model_description", "match"),
        [
            ("yes", "d", "true or a mapping"),
            (["description"], "d", "true or a mapping"),
            (1, "d", "true or a mapping"),
            ({}, "model desc", "empty mapping"),
            (False, "model desc", "not supported yet.*reserved for turning"),
            ({"descripton": "typo"}, "d", "unknown key.*descripton.*Allowed keys: description"),
            (True, None, "non-blank description"),
            (True, "", "non-blank description"),
            # The model's own description is blank: say so, and where to fix it.
            (True, "  \n", "model's `description` is blank.*set `lightning_table.description`"),
            ({"description": None}, "  ", "model's `description` is blank"),
            # An explicit blank description is never replaced by the model's: say that.
            (
                {"description": "  "},
                "model desc",
                r"'lightning_table.description' is blank.*never replaced by the model's",
            ),
            ({"description": ""}, "model desc", "'lightning_table.description' is blank"),
            ({"description": "\n\t "}, None, "'lightning_table.description' is blank"),
            ({"description": 5}, "d", "non-blank description"),
            (True, "x" * 2049, "2049 characters.*at most 2048"),
            (True, "x" * 2049 + "\n", "2049 characters.*at most 2048"),  # counted after trimming
        ],
    )
    def test_rejects(self, config, model_description, match):
        with pytest.raises(CompilationError, match=match):
            Desired.from_spec(config, model_description)


class TestValidateName:
    @pytest.mark.parametrize("name", ["orders", "Orders_2", "a"])
    def test_ok(self, name):
        lightning_table.validate_lightning_table_name(name)

    @pytest.mark.parametrize("name", ["1orders", "my-orders", "my.orders", "orders\n", "_x", ""])
    def test_rejected(self, name):
        with pytest.raises(CompilationError, match="alias"):
            lightning_table.validate_lightning_table_name(name)

    def test_none_rejected(self):
        with pytest.raises(CompilationError, match="identifier"):
            lightning_table.validate_lightning_table_name(None)


class TestReconcile:
    def test_absent_config_makes_no_api_calls(self, handle, rel):
        lightning_table.reconcile_lightning_table_config(handle, rel, None, "d")
        handle.get_rtce_api.assert_not_called()

    @pytest.mark.parametrize(
        ("config", "match"),
        [
            (False, "not supported yet.*reserved for turning"),
            ({}, "empty mapping"),
            (0, "true or a mapping"),
            ("", "true or a mapping"),
            ([], "true or a mapping"),
        ],
    )
    def test_anything_but_a_positive_config_is_an_error_before_any_api_call(
        self, handle, rel, config, match
    ):
        with pytest.raises(CompilationError, match=match):
            lightning_table.reconcile_lightning_table_config(handle, rel, config, "d")
        handle.get_rtce_api.assert_not_called()

    def test_absent_enables_with_description(self, handle, api, rel, logger):
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "model desc")
        api.enable.assert_called_once_with("my_table", description="model desc")
        api.update.assert_not_called()
        assert "few minutes" in logger.info.call_args.args[0]

    @pytest.mark.parametrize(("phase", "warns"), [("ACTIVE", False), ("DEGRADED", True)])
    def test_enable_warns_when_it_settles_degraded(self, handle, api, rel, logger, phase, warns):
        # The driver's enable() waits for ACTIVE *or* DEGRADED and returns the topic; a new
        # table that comes up DEGRADED exists and is queryable, so it warns, never fails.
        api.enable.return_value = make_rtce_topic("d", phase=phase, error_message="lagging")
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "d")
        assert logger.warning.called is warns
        if warns:
            text = logger.warning.call_args.args[0]
            assert "DEGRADED" in text and "lagging" in text and "Fix it." in text

    @pytest.mark.parametrize(
        ("live", "model_description"),
        [("same", "same\n"), ("same", "  same  "), ("same", "same\r\n\n")],
    )
    def test_description_differing_only_in_surrounding_whitespace_never_updates(
        self, handle, api, rel, live, model_description
    ):
        """The server may normalize trailing whitespace; a description that differs from the live
        one only by that must not cause an update on every run."""
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic(live)
        lightning_table.reconcile_lightning_table_config(handle, rel, True, model_description)
        api.update.assert_not_called()
        api.enable.assert_not_called()

    def test_untrimmed_live_description_is_updated_once_to_the_trimmed_one(self, handle, api, rel):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic("same\n")
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "same")
        api.update.assert_called_once_with("my_table", description="same")

    def test_enable_sends_the_trimmed_description(self, handle, api, rel):
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "model desc\n")
        api.enable.assert_called_once_with("my_table", description="model desc")

    def test_changed_description_updates(self, handle, api, rel):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic("old")
        lightning_table.reconcile_lightning_table_config(
            handle, rel, {"description": "new"}, "model desc"
        )
        api.update.assert_called_once_with("my_table", description="new")
        api.enable.assert_not_called()

    @pytest.mark.parametrize(("phase", "warns"), [("ACTIVE", False), ("DEGRADED", True)])
    def test_update_warns_when_it_settles_degraded(self, handle, api, rel, logger, phase, warns):
        # The driver's update() waits for ACTIVE *or* DEGRADED and returns the topic; a
        # DEGRADED one must still warn, as an unchanged description would.
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic("old")
        api.update.return_value = make_rtce_topic("new", phase=phase, error_message="lagging")
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "new")
        assert logger.warning.called is warns
        if warns:
            text = logger.warning.call_args.args[0]
            assert "DEGRADED" in text and "lagging" in text and "Fix it." in text

    @pytest.mark.parametrize(
        ("phase", "warns"),
        [("ACTIVE", False), ("PENDING", False), ("FAILED", True), ("DEGRADED", True)],
    )
    def test_same_description_never_updates_and_warns_when_unhealthy(
        self, handle, api, rel, logger, phase, warns
    ):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic("same", phase=phase, error_message="boom")
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "same")
        api.update.assert_not_called()
        api.enable.assert_not_called()
        assert logger.warning.called is warns
        if warns:
            text = logger.warning.call_args.args[0]
            assert phase in text and "boom" in text and "Fix it." in text
            assert ("updates may be delayed" in text) is (phase == "DEGRADED")

    def test_unhealthy_without_error_message(self, handle, api, rel, logger):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic("same", phase="FAILED")
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "same")
        assert "no error message available" in logger.warning.call_args.args[0]

    def test_invalid_config_fails_before_any_api_call(self, handle):
        with pytest.raises(CompilationError):
            lightning_table.reconcile_lightning_table_config(
                handle, make_relation("t"), {"bogus": 1}, "d"
            )
        handle.get_rtce_api.assert_not_called()

    def test_already_exists_is_retried_until_it_clears(self, handle, api, rel, monkeypatch):
        monkeypatch.setattr(
            control_plane, "sleep_with_backoff", lambda timeout, started_at: iter(range(5))
        )
        api.enable.side_effect = [EXISTS, EXISTS, make_rtce_topic()]
        lightning_table.reconcile_lightning_table_config(handle, rel, True, "d")
        assert api.enable.call_count == 3

    def test_already_exists_that_never_clears_fails(self, handle, api, rel, monkeypatch):
        monkeypatch.setattr(
            control_plane, "sleep_with_backoff", lambda timeout, started_at: iter(range(2))
        )
        api.enable.side_effect = EXISTS
        with pytest.raises(DbtDatabaseError, match="still reports it as enabled") as exc_info:
            lightning_table.reconcile_lightning_table_config(handle, rel, True, "d")
        assert exc_info.value.__cause__ is EXISTS
        assert api.enable.call_count == 3

    def test_update_404_race_is_a_failure(self, handle, api, rel):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic("old")
        api.update.side_effect = NOT_FOUND
        with pytest.raises(DbtDatabaseError, match="disabled between"):
            lightning_table.reconcile_lightning_table_config(handle, rel, True, "new")

    @pytest.mark.parametrize(
        ("err", "match"),
        [
            (NO_KEY, "cloud_api_key.*README.md#fine-grained-credentials"),
            (NO_CLOUD, "cloud_provider.*cloud_region"),
        ],
    )
    @pytest.mark.parametrize("failing", ["get", "enable", "update"])
    def test_auth_errors_are_rewritten(self, handle, api, rel, failing, err, match):
        if failing != "get":
            api.get.side_effect = NOT_FOUND if failing == "enable" else None
            api.get.return_value = make_rtce_topic("old")
        getattr(api, failing).side_effect = err
        with pytest.raises(DbtDatabaseError, match=match) as exc_info:
            lightning_table.reconcile_lightning_table_config(handle, rel, True, "new")
        assert exc_info.value.__cause__ is err

    @pytest.mark.parametrize("failing", ["get", "enable", "update"])
    def test_unrelated_programming_error_passes_through(self, handle, api, rel, failing):
        err = ProgrammingError("SQL statement cannot be empty")
        if failing != "get":
            api.get.side_effect = NOT_FOUND if failing == "enable" else None
            api.get.return_value = make_rtce_topic("old")
        getattr(api, failing).side_effect = err
        with pytest.raises(ProgrammingError) as exc_info:
            lightning_table.reconcile_lightning_table_config(handle, rel, True, "new")
        assert exc_info.value is err

    @pytest.mark.parametrize(
        ("failing", "verb"), [("get", "checking"), ("enable", "enabling"), ("update", "updating")]
    )
    def test_other_driver_errors_are_wrapped(self, handle, api, rel, failing, verb):
        err = OperationalError("gateway timeout", http_status_code=504)
        if failing != "get":
            api.get.side_effect = NOT_FOUND if failing == "enable" else None
            api.get.return_value = make_rtce_topic("old")
        getattr(api, failing).side_effect = err
        with pytest.raises(DbtDatabaseError, match=f"Error {verb} lightning table") as exc_info:
            lightning_table.reconcile_lightning_table_config(handle, rel, True, "new")
        assert exc_info.value.__cause__ is err


class TestDisableLightningTableIfEnabled:
    @pytest.fixture
    def adapter(self, handle):
        adapter = ConfluentAdapter.__new__(ConfluentAdapter)
        adapter.connections = MagicMock()
        adapter.connections.get_thread_connection.return_value = SimpleNamespace(handle=handle)
        adapter.connections.get_thread_handle.return_value = handle
        return adapter

    def test_disables_when_enabled(self, adapter, api, rel):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic()
        adapter.disable_lightning_table_if_enabled(rel)
        assert [c[0] for c in api.method_calls] == ["get", "disable"]
        api.disable.assert_called_once_with("my_table")

    def test_no_op_when_not_enabled(self, adapter, api, rel):
        adapter.disable_lightning_table_if_enabled(rel)
        api.disable.assert_not_called()

    def test_disable_404_race_is_not_a_failure(self, adapter, api, rel):
        api.get.side_effect = None
        api.get.return_value = make_rtce_topic()
        api.disable.side_effect = NOT_FOUND
        adapter.disable_lightning_table_if_enabled(rel)

    @pytest.mark.parametrize("failing", ["get", "disable"])
    def test_errors_are_wrapped(self, adapter, api, rel, failing):
        err = OperationalError("boom", http_status_code=500)
        if failing == "disable":
            api.get.side_effect = None
            api.get.return_value = make_rtce_topic()
        getattr(api, failing).side_effect = err
        with pytest.raises(DbtDatabaseError) as exc_info:
            adapter.disable_lightning_table_if_enabled(rel)
        assert exc_info.value.__cause__ is err

    def test_auth_error_names_profile_fields(self, adapter, api, rel):
        api.get.side_effect = NO_KEY
        with pytest.raises(DbtDatabaseError, match="global_api_key"):
            adapter.disable_lightning_table_if_enabled(rel)


class TestRequireLightningTableScope:
    """The pre-DDL scope check. Uses a real `RtceApi` (with a mock requester) so the driver's
    own `cloud_scope()` resolution and error text are what's exercised, not a stand-in."""

    NONSTANDARD_ENDPOINT = "https://flink.internal.example.com"

    @staticmethod
    def adapter_with_scope(cloud_provider, cloud_region, endpoint):
        request = MagicMock()
        rtce_api = RtceApi(
            request,
            environment_id="env-1",
            resolve_kafka_cluster_id=lambda: "lkc-1",
            cloud_provider=cloud_provider,
            cloud_region=cloud_region,
            endpoint=endpoint,
        )
        handle = MagicMock()
        handle.get_rtce_api.return_value = rtce_api
        adapter = ConfluentAdapter.__new__(ConfluentAdapter)
        adapter.connections = MagicMock()
        adapter.connections.get_thread_handle.return_value = handle
        return adapter, request

    @pytest.mark.parametrize(
        ("cloud_provider", "cloud_region", "endpoint"),
        [
            pytest.param("aws", "us-west-2", None, id="supplied or inferred"),
            pytest.param("aws", "us-west-2", NONSTANDARD_ENDPOINT, id="explicit beats endpoint"),
            pytest.param(None, None, "https://flink.us-west-2.aws.confluent.cloud", id="public"),
            pytest.param(
                None, None, "https://flink.us-west-2.aws.private.confluent.cloud", id="private"
            ),
        ],
    )
    def test_resolvable_scope_passes_without_a_request(
        self, cloud_provider, cloud_region, endpoint
    ):
        adapter, request = self.adapter_with_scope(cloud_provider, cloud_region, endpoint)
        adapter.require_lightning_table_scope()
        request.assert_not_called()

    def test_unresolvable_scope_names_profile_fields_without_a_request(self):
        adapter, request = self.adapter_with_scope(None, None, self.NONSTANDARD_ENDPOINT)
        with pytest.raises(DbtDatabaseError, match="cloud_provider.*cloud_region") as exc_info:
            adapter.require_lightning_table_scope()
        assert isinstance(exc_info.value.__cause__, ProgrammingError)
        request.assert_not_called()

    def test_unrelated_programming_error_is_not_relabeled(self, handle, api):
        api.cloud_scope.side_effect = err = ProgrammingError("something else entirely")
        with pytest.raises(ProgrammingError) as exc_info:
            lightning_table.require_lightning_table_scope(handle)
        assert exc_info.value is err


class TestAdapterValidate:
    @pytest.fixture
    def adapter(self):
        return ConfluentAdapter.__new__(ConfluentAdapter)

    def test_absent_config_skips_all_checks(self, adapter):
        adapter.validate_lightning_table_config("1-bad name", None, None)

    @pytest.mark.parametrize("config", [False, {}, 0, "", []])
    def test_non_positive_config_is_rejected_not_skipped(self, adapter, config):
        with pytest.raises(CompilationError):
            adapter.validate_lightning_table_config("my_table", config, "d")

    def test_checks_name_then_description(self, adapter):
        with pytest.raises(CompilationError, match="alias"):
            adapter.validate_lightning_table_config("my-table", True, "d")
        with pytest.raises(CompilationError, match="non-blank description"):
            adapter.validate_lightning_table_config("my_table", True, None)
        adapter.validate_lightning_table_config("my_table", True, "d")
