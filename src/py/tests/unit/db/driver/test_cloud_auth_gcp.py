"""Unit tests for Google Cloud SQL and AlloyDB IAM auth configuration, token expiry, and handshake errors."""

import pytest

from vertebra.db.cloud.gcp import (
    AlloyDBAuthType,
    AlloyDBClusterURI,
    AlloyDBConfig,
    CloudSQLConfig,
    CloudSQLInstanceURI,
    SyncAlloyDBDialer,
    SyncCloudSQLDialer,
)


@pytest.mark.parametrize(
    ("raw_uri", "expected"),
    [
        (
            "projects/demo-proj/locations/us-central1/clusters/main/instances/primary",
            ("demo-proj", "us-central1", "main", "primary"),
        ),
        (
            "/projects/demo-proj/locations/europe-west1/clusters/c1/instances/read-1/",
            ("demo-proj", "europe-west1", "c1", "read-1"),
        ),
    ],
)
def test_alloydb_cluster_uri_parse_and_endpoint(
    raw_uri: str,
    expected: tuple[str, str, str, str],
) -> None:
    """Verify AlloyDBClusterURI parses valid resource URIs and builds the cert endpoint URL."""
    uri = AlloyDBClusterURI.parse(raw_uri)
    assert (uri.project, uri.location, uri.cluster, uri.instance) == expected
    assert uri.generate_client_cert_url() == (
        f"https://alloydb.googleapis.com/v1beta/projects/{expected[0]}"
        f"/locations/{expected[1]}/clusters/{expected[2]}:generateClientCertificate"
    )


@pytest.mark.parametrize(
    "bad_uri",
    [
        "",
        "projects/only-project",
        "projects/p/regions/us-central1/clusters/c/instances/i",
        "projects//locations/us-central1/clusters/c/instances/i",
    ],
)
def test_alloydb_cluster_uri_rejects_malformed_inputs(bad_uri: str) -> None:
    """Verify AlloyDBClusterURI rejects malformed resource strings with ValueError."""
    with pytest.raises(ValueError, match="Invalid AlloyDB instance URI"):
        AlloyDBClusterURI.parse(bad_uri)


@pytest.mark.parametrize(
    ("raw_uri", "expected_project", "expected_region", "expected_instance", "expected_cn"),
    [
        ("my-proj:us-central1:pg-main", "my-proj", "us-central1", "pg-main", "my-proj:pg-main"),
        (
            "example.com:corp-proj:us-east1:db-1",
            "example.com:corp-proj",
            "us-east1",
            "db-1",
            "example.com:corp-proj:db-1",
        ),
    ],
)
def test_cloudsql_instance_uri_parse_and_cn(
    raw_uri: str,
    expected_project: str,
    expected_region: str,
    expected_instance: str,
    expected_cn: str,
) -> None:
    """Verify CloudSQLInstanceURI parses standard and domain-scoped connection names."""
    uri = CloudSQLInstanceURI.parse(raw_uri)
    assert uri.project == expected_project
    assert uri.region == expected_region
    assert uri.instance == expected_instance
    assert uri.expected_server_cn == expected_cn
    assert uri.generate_ephemeral_cert_url() == (
        f"https://sqladmin.googleapis.com/sql/v1beta4/projects/{expected_project}"
        f"/instances/{expected_instance}:generateEphemeralCert"
    )


@pytest.mark.parametrize("bad_uri", ["", "only-one", "a:b", "a::c", "a:b:c:d:e"])
def test_cloudsql_instance_uri_rejects_malformed_inputs(bad_uri: str) -> None:
    """Verify CloudSQLInstanceURI rejects malformed connection names with ValueError."""
    with pytest.raises(ValueError, match="Invalid Cloud SQL instance connection name"):
        CloudSQLInstanceURI.parse(bad_uri)


def test_gcp_dialer_configs_validate_ip_type_and_refresh_lead() -> None:
    """Verify AlloyDBConfig and CloudSQLConfig reject invalid IP types and negative refresh leads."""
    with pytest.raises(ValueError, match="Invalid AlloyDB ip_type"):
        AlloyDBConfig(
            instance_uri="projects/p/locations/l/clusters/c/instances/i",
            ip_type="INVALID",
        )
    with pytest.raises(ValueError, match="Invalid Cloud SQL ip_type"):
        CloudSQLConfig(instance_connection_name="p:r:i", ip_type="INVALID")
    with pytest.raises(ValueError, match="refresh_lead_seconds"):
        CloudSQLConfig(instance_connection_name="p:r:i", refresh_lead_seconds=-1)


def test_cloudsql_dialer_token_refresh_expiry_and_lead_window() -> None:
    """Verify Cloud SQL dialer reports refresh needed before caching and within the lead window."""
    cfg = CloudSQLConfig(instance_connection_name="demo:us-central1:pg", refresh_lead_seconds=240)
    dialer = SyncCloudSQLDialer(cfg, token_cache=object())
    assert dialer.needs_refresh(now_ts=1000.0) is True

    dialer.cache_iam_token("gcp-token-1", expires_in_seconds=600, now_ts=1000.0)
    assert dialer.needs_refresh(now_ts=1200.0) is False
    assert dialer.needs_refresh(now_ts=1360.0) is True
    assert dialer.needs_refresh(now_ts=1601.0) is True

    dialer.close()
    assert dialer.needs_refresh(now_ts=1200.0) is True


def test_alloydb_dialer_metadata_exchange_handshake_and_permission_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AlloyDB IAM handshake framing, ambient ADC disabled handling, and rejection decoding."""
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    cfg = AlloyDBConfig(
        instance_uri="projects/demo/locations/us-central1/clusters/c1/instances/i1",
        enable_iam_auth=True,
    )
    dialer = SyncAlloyDBDialer(cfg, token_cache=object())
    iam_frame = dialer.build_handshake_frame("gcp-oauth-token")
    assert b"gcp-oauth-token" in iam_frame

    built_in_cfg = AlloyDBConfig(
        instance_uri="projects/demo/locations/us-central1/clusters/c1/instances/i1",
        enable_iam_auth=False,
    )
    built_in_dialer = SyncAlloyDBDialer(built_in_cfg, token_cache=object())
    built_in_frame = built_in_dialer.build_handshake_frame("")
    assert built_in_frame != iam_frame
    assert int(AlloyDBAuthType.IAM) == 2

    ok_frame = SyncAlloyDBDialer.encode_metadata_exchange_response(1)
    assert SyncAlloyDBDialer.decode_metadata_exchange_response(ok_frame) == (1, "")

    err_frame = SyncAlloyDBDialer.encode_metadata_exchange_response(2, "IAM token expired")
    with pytest.raises(PermissionError, match="IAM token expired"):
        SyncAlloyDBDialer.decode_metadata_exchange_response(err_frame)

    with pytest.raises(ValueError, match="Frame too short"):
        SyncAlloyDBDialer.decode_metadata_exchange_response(b"\x00\x01")
