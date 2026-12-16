"""Which credentials can call the artifact, Tableflow and lightning table control-plane routes, and the
up-front errors the adapter raises when they can't."""

from types import SimpleNamespace

import pytest
from dbt_common.exceptions import CompilationError

from dbt.adapters.confluent.impl import ConfluentAdapter
from tests.unit._helpers import make_credentials

FLINK = {"flink_api_key": "flink-key", "flink_api_secret": "flink-secret"}
GLOBAL = {"global_api_key": "global-key", "global_api_secret": "global-secret"}
CLOUD = {"cloud_api_key": "cloud-key", "cloud_api_secret": "cloud-secret"}
TABLEFLOW = {"tableflow_api_key": "tf-key", "tableflow_api_secret": "tf-secret"}
CLUSTER_ID = {"database_kafka_cluster_id": "lkc-abc123"}


def adapter_for(profile: dict) -> ConfluentAdapter:
    adapter = ConfluentAdapter.__new__(ConfluentAdapter)
    adapter.config = SimpleNamespace(credentials=make_credentials(**profile))  # type: ignore[assignment]
    return adapter


@pytest.mark.parametrize(
    ("profile", "can_use"),
    [
        pytest.param(FLINK, False, id="flink key only"),
        pytest.param({**FLINK, **TABLEFLOW, **CLUSTER_ID}, False, id="tableflow key only"),
        pytest.param({**FLINK, **CLOUD}, True, id="cloud key"),
        pytest.param(GLOBAL, True, id="global key"),
        pytest.param({"auth": "oauth"}, True, id="oauth"),
    ],
)
def test_can_use_artifact_api(profile, can_use):
    assert make_credentials(**profile).can_use_artifact_api is can_use


@pytest.mark.parametrize(
    ("profile", "can_use"),
    [
        pytest.param(FLINK, False, id="flink key only"),
        pytest.param({**FLINK, **CLOUD, **CLUSTER_ID}, False, id="cloud key only"),
        pytest.param({**FLINK, **TABLEFLOW}, False, id="tableflow key without cluster id"),
        pytest.param(
            {**FLINK, **TABLEFLOW, **CLUSTER_ID}, True, id="tableflow key and cluster id"
        ),
        pytest.param(
            {**FLINK, **TABLEFLOW, **CLOUD},
            True,
            id="tableflow key and cloud key (cluster lookup)",
        ),
        pytest.param(GLOBAL, True, id="global key"),
        pytest.param({"auth": "oauth"}, True, id="oauth"),
    ],
)
def test_can_use_tableflow(profile, can_use):
    assert make_credentials(**profile).can_use_tableflow is can_use


@pytest.mark.parametrize(
    ("profile", "can_use"),
    [
        pytest.param(FLINK, False, id="flink key only"),
        pytest.param({**FLINK, **TABLEFLOW, **CLUSTER_ID}, False, id="tableflow key only"),
        pytest.param({**FLINK, **CLOUD}, True, id="cloud key"),
        pytest.param(GLOBAL, True, id="global key"),
        pytest.param({"auth": "oauth"}, True, id="oauth"),
    ],
)
def test_can_use_lightning_table(profile, can_use):
    assert make_credentials(**profile).can_use_lightning_table is can_use


@pytest.mark.parametrize(
    ("profile", "can_infer"),
    [
        pytest.param(
            {**FLINK, "organization_id": "org", "cloud_provider": "aws", "cloud_region": "r"},
            False,
            id="flink key",
        ),
        pytest.param({**FLINK, **CLOUD}, True, id="cloud key"),
        pytest.param(GLOBAL, True, id="global key"),
        pytest.param({"auth": "oauth"}, True, id="oauth"),
    ],
)
def test_can_infer_from_control_plane(profile, can_infer):
    assert make_credentials(**profile).can_infer_from_control_plane is can_infer


class TestRequireCredentials:
    def test_artifact_credentials_missing(self):
        with pytest.raises(CompilationError, match="cloud_api_key"):
            adapter_for(FLINK).require_artifact_credentials()

    def test_tableflow_credentials_missing(self):
        with pytest.raises(CompilationError, match="database_kafka_cluster_id"):
            adapter_for({**FLINK, **TABLEFLOW}).require_tableflow_credentials()

    def test_lightning_table_credentials_missing(self):
        with pytest.raises(CompilationError, match="cloud_api_key"):
            adapter_for(FLINK).require_lightning_table_credentials()

    def test_lightning_table_credentials_present(self):
        adapter_for({**FLINK, **CLOUD}).require_lightning_table_credentials()


@pytest.mark.parametrize("feature", ["tableflow", "lightning_table"])
class TestRequireProfileSchema:
    def test_model_in_profile_schema_allowed(self, feature):
        adapter = adapter_for(GLOBAL)
        adapter.require_profile_schema(feature, adapter.config.credentials.schema)

    def test_model_in_other_schema_refused(self, feature):
        adapter = adapter_for(GLOBAL)
        other_schema = f"not-{adapter.config.credentials.schema}"
        with pytest.raises(CompilationError, match=other_schema) as excinfo:
            adapter.require_profile_schema(feature, other_schema)
        assert f"`{feature}`" in str(excinfo.value)
