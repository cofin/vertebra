"""Unit tests for MongoDBConfig, dialect tag exports, URL parsing, DocumentDB defaults, and validation."""

from typing import Any

import pytest

from vertebra._vertebra import NotSupportedError
from vertebra.db.adapters.mongodb._native import SyncMongoDBClient
from vertebra.db.adapters.mongodb.config import (
    MongoDBConfig,
    is_documentdb_host,
    normalize_gssapi_canonicalize_host_name,
    redact_mongodb_url,
)
from vertebra.db.adapters.mongodb.core import build_mongodb_client_kwargs
from vertebra.db.driver import MONGODB_DIALECT_TAG as DRIVER_INIT_MONGODB_TAG
from vertebra.db.driver._common import MONGODB_DIALECT_TAG as DRIVER_COMMON_MONGODB_TAG
from vertebra.typing import ImproperConfigurationError


class _StubTokenProvider:
    """Minimal DatabaseTokenProvider stub for offline config tests."""

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return "oidc-token"

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return "oidc-token"

    def invalidate(self) -> None:
        return None


def test_mongodb_dialect_tag_exports_and_defaults() -> None:
    """MONGODB_DIALECT_TAG equals 14 across driver exports and MongoDBConfig declares expected defaults."""
    assert DRIVER_COMMON_MONGODB_TAG == 14
    assert DRIVER_INIT_MONGODB_TAG == 14

    cfg = MongoDBConfig()
    assert cfg.dialect == "mongodb"
    assert cfg.dialect_tag == 14
    assert cfg.url_schemes == ("mongodb", "mongodb+srv")
    assert cfg.driver_module == "vertebra.db.adapters.mongodb.driver"
    assert cfg.sync_driver_name == "SyncMongoDBDriver"
    assert cfg.async_driver_name == "AsyncMongoDBDriver"
    assert cfg.server_selection_timeout_ms == 5000
    assert cfg.connect_timeout_ms == 10_000
    assert cfg.tls_profile == "compatible"
    assert cfg.uuid_representation == "standard"
    assert cfg.uses_tls is False


@pytest.mark.parametrize(
    ("url", "overrides", "expected"),
    [
        (
            "mongodb://cosmos-acct:secret@cosmos-acct.mongo.cosmos.azure.com:10255/orders?ssl=true&retryWrites=false&maxIdleTimeMS=120000&appName=cosmos-app",
            {},
            {
                "database": "orders",
                "tls": True,
                "retry_writes": False,
                "max_idle_time_ms": 120_000,
                "app_name": "cosmos-app",
                "uses_tls": True,
            },
        ),
        (
            "mongodb://user:pw@ords.example.oraclecloud.com:27017/admin?authMechanism=PLAIN&authSource=$external&tls=true&retryWrites=false&loadBalanced=true",
            {},
            {
                "database": "admin",
                "auth_mechanism": "PLAIN",
                "auth_source": "$external",
                "tls": True,
                "retry_writes": False,
                "load_balanced": True,
                "uses_tls": True,
            },
        ),
        (
            "mongodb+srv://cluster0.example.mongodb.net/analytics?retryReads=true&maxPoolSize=32&minPoolSize=4&serverSelectionTimeoutMS=2500&connectTimeoutMS=4000&socketTimeoutMS=15000&directConnection=false&tlsCAFile=/etc/ssl/ca.pem&tlsCertificateKeyFile=/etc/ssl/client.pem&tlsAllowInvalidCertificates=true",
            {"database": "override_db", "max_pool_size": 64},
            {
                "database": "override_db",
                "retry_reads": True,
                "max_pool_size": 64,
                "min_pool_size": 4,
                "server_selection_timeout_ms": 2500,
                "connect_timeout_ms": 4000,
                "socket_timeout_ms": 15_000,
                "direct_connection": False,
                "tls_ca_file": "/etc/ssl/ca.pem",
                "tls_cert_key_file": "/etc/ssl/client.pem",
                "tls_allow_invalid_certificates": True,
                "uses_tls": True,
            },
        ),
    ],
    ids=["cosmos", "ords", "srv-with-overrides"],
)
def test_mongodb_config_from_url_query_params_and_overrides(
    url: str,
    overrides: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    """from_url maps query options, keeps url verbatim, and applies keyword overrides with priority."""
    cfg = MongoDBConfig.from_url(url, **overrides)
    assert cfg.url == url
    for attr, expected_val in expected.items():
        assert getattr(cfg, attr) == expected_val


@pytest.mark.parametrize(
    "host",
    [
        "mycluster.cluster-abc123.us-east-1.docdb.amazonaws.com",
        "mycluster.cluster-cn123.cn-north-1.docdb.amazonaws.com.cn",
    ],
    ids=["aws-commercial", "aws-china"],
)
def test_mongodb_config_documentdb_injects_ca_and_disables_retry_writes(host: str) -> None:
    """Amazon DocumentDB hosts auto-inject the bundled RDS CA with tls=True and retry_writes=False."""
    base_url = f"mongodb://admin:secret@{host}:27017/appdb"
    assert is_documentdb_host(base_url) is True

    cfg = MongoDBConfig.from_url(base_url)
    assert cfg.tls is True
    assert cfg.uses_tls is True
    assert cfg.tls_ca_pem is not None
    assert "BEGIN CERTIFICATE" in cfg.tls_ca_pem
    assert cfg.retry_writes is False

    no_ca_cfg = MongoDBConfig.from_url(base_url, use_aws_rds_ca=False)
    assert no_ca_cfg.tls_ca_pem is None
    assert no_ca_cfg.retry_writes is False

    explicit_retry_url = f"{base_url}?retryWrites=true"
    explicit_from_url = MongoDBConfig.from_url(explicit_retry_url)
    assert explicit_from_url.retry_writes is True

    explicit_direct = MongoDBConfig(url=explicit_retry_url)
    assert explicit_direct.retry_writes is True


def test_mongodb_config_documentdb_elastic_has_no_automatic_defaults() -> None:
    """DocumentDB Elastic cluster hosts do not receive automatic CA injection or retry_writes overrides."""
    elastic_url = "mongodb://admin:secret@mycluster.us-east-1.docdb-elastic.amazonaws.com:27017/appdb"
    assert is_documentdb_host(elastic_url) is False

    cfg = MongoDBConfig.from_url(elastic_url)
    assert cfg.tls_ca_pem is None
    assert cfg.retry_writes is None
    assert cfg.tls is None


@pytest.mark.parametrize(
    ("kwargs", "exc_cls"),
    [
        ({"url": "http://localhost:27017"}, ImproperConfigurationError),
        ({"url": "postgresql://localhost:5432/db"}, ImproperConfigurationError),
        ({"server_selection_timeout_ms": 0}, ImproperConfigurationError),
        ({"connect_timeout_ms": -1}, ImproperConfigurationError),
        ({"socket_timeout_ms": 0}, ImproperConfigurationError),
        ({"max_idle_time_ms": 0}, ImproperConfigurationError),
        ({"tls_profile": "strict"}, ImproperConfigurationError),
        ({"tls_profile": "unknown"}, ImproperConfigurationError),
        ({"tls_ca_file": "/tmp/ca.pem", "tls_ca_pem": "PEM"}, ImproperConfigurationError),
        ({"oidc_callback": lambda _ctx: "tok", "token_provider": _StubTokenProvider()}, ImproperConfigurationError),
        ({"tls_allow_invalid_hostnames": True}, NotSupportedError),
    ],
    ids=[
        "http-scheme",
        "postgres-scheme",
        "zero-server-selection-timeout",
        "neg-connect-timeout",
        "zero-socket-timeout",
        "zero-max-idle",
        "tls-profile-strict",
        "tls-profile-unknown",
        "dual-ca",
        "dual-oidc",
        "invalid-hostnames",
    ],
)
def test_mongodb_config_validation_errors(kwargs: dict[str, Any], exc_cls: type[Exception]) -> None:
    """Invalid options raise ImproperConfigurationError and unsupported features raise NotSupportedError."""
    with pytest.raises(exc_cls):
        MongoDBConfig(**kwargs)


def test_mongodb_config_repr_redacts_secrets_and_pem() -> None:
    """repr() and redact_mongodb_url() never expose passwords or PEM certificate bodies."""
    url = "mongodb://alice:super-secret-pw@cluster.docdb.amazonaws.com:27017/appdb"
    assert "super-secret-pw" not in redact_mongodb_url(url)
    assert "alice:***@cluster.docdb.amazonaws.com:27017" in redact_mongodb_url(url)

    cfg = MongoDBConfig.from_url(url, password="explicit-field-secret")
    rendered = repr(cfg)
    assert "super-secret-pw" not in rendered
    assert "explicit-field-secret" not in rendered
    assert "BEGIN CERTIFICATE" not in rendered
    assert "<redacted>" in rendered


def test_mongodb_config_pool_key_stability_and_callable_unshareable() -> None:
    """Equal configs share pool keys, field changes differ, and OIDC configs return None."""
    cfg_a = MongoDBConfig(url="mongodb://localhost:27017", database="app", retry_writes=True)
    cfg_b = MongoDBConfig(url="mongodb://localhost:27017", database="app", retry_writes=True)
    cfg_diff_db = MongoDBConfig(url="mongodb://localhost:27017", database="other", retry_writes=True)
    cfg_diff_retry = MongoDBConfig(url="mongodb://localhost:27017", database="app", retry_writes=False)

    key_a = cfg_a.pool_key()
    key_b = cfg_b.pool_key()
    assert key_a is not None
    assert key_a[0] == "mongodb"
    assert key_a == key_b
    assert hash(key_a) == hash(key_b)
    assert key_a != cfg_diff_db.pool_key()
    assert key_a != cfg_diff_retry.pool_key()

    assert MongoDBConfig(oidc_callback=lambda _ctx: "tok").pool_key() is None
    assert MongoDBConfig(token_provider=_StubTokenProvider()).pool_key() is None


@pytest.mark.parametrize(
    ("config_factory", "expected_service", "expected_realm", "expected_canonicalize"),
    [
        (
            lambda: MongoDBConfig(
                auth_mechanism="GSSAPI",
                gssapi_service_name="mongodb",
                gssapi_service_realm="EXAMPLE.COM",
                gssapi_canonicalize_host_name="forward",
            ),
            "mongodb",
            "EXAMPLE.COM",
            "forward",
        ),
        (
            lambda: MongoDBConfig.from_url(
                "mongodb://user@db.example/?authMechanism=GSSAPI&authMechanismProperties=SERVICE_NAME:custom,SERVICE_REALM:CORP.NET,CANONICALIZE_HOST_NAME:true"
            ),
            "custom",
            "CORP.NET",
            "forwardAndReverse",
        ),
        (
            lambda: MongoDBConfig(
                auth_mechanism="gssapi",
                gssapi_canonicalize_host_name=False,
            ),
            None,
            None,
            "none",
        ),
        (
            lambda: MongoDBConfig.from_url(
                "mongodb://user@db.example/?authMechanism=GSSAPI&authMechanismProperties=CANONICALIZE_HOST_NAME:forwardAndReverse"
            ),
            None,
            None,
            "forwardAndReverse",
        ),
    ],
    ids=["direct-forward", "url-bool-true", "direct-bool-false", "url-forward-and-reverse"],
)
def test_mongodb_config_gssapi_options_pool_key_and_kwargs(
    config_factory: Any,
    expected_service: str | None,
    expected_realm: str | None,
    expected_canonicalize: str,
) -> None:
    """GSSAPI config and URL authMechanismProperties validate, affect pool_key(), and forward to client kwargs."""
    cfg = config_factory()
    base_cfg = MongoDBConfig(url=cfg.url, auth_mechanism="GSSAPI")

    key = cfg.pool_key()
    assert key is not None
    assert key != base_cfg.pool_key()

    kwargs = build_mongodb_client_kwargs(cfg)
    assert kwargs["auth_mechanism"] == cfg.auth_mechanism
    assert kwargs["gssapi_service_name"] == expected_service
    assert kwargs["gssapi_service_realm"] == expected_realm
    assert kwargs["gssapi_canonicalize_host_name"] == expected_canonicalize


def test_mongodb_config_gssapi_canonicalize_pool_key_equivalence() -> None:
    """Equivalent boolean and string canonicalization modes share a pool_key."""
    bool_true = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name=True)
    str_true = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name="true")
    str_forward = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name="forward")
    str_forward_reverse = MongoDBConfig(
        auth_mechanism="GSSAPI",
        gssapi_canonicalize_host_name="forwardAndReverse",
    )
    bool_false = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name=False)
    str_false = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name="false")
    str_none = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name="none")

    assert bool_true.pool_key() == str_forward_reverse.pool_key()
    assert str_true.pool_key() == str_forward_reverse.pool_key()
    assert bool_true.pool_key() != str_forward.pool_key()
    assert bool_false.pool_key() == str_none.pool_key()
    assert str_false.pool_key() == str_none.pool_key()
    assert bool_true.pool_key() != bool_false.pool_key()


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, None),
        (True, "forwardAndReverse"),
        ("true", "forwardAndReverse"),
        ("TRUE", "forwardAndReverse"),
        ("forward", "forward"),
        ("FORWARD", "forward"),
        ("forwardAndReverse", "forwardAndReverse"),
        ("forwardandreverse", "forwardAndReverse"),
        (False, "none"),
        ("false", "none"),
        ("FALSE", "none"),
        ("none", "none"),
        ("NONE", "none"),
    ],
)
def test_normalize_gssapi_canonicalize_host_name_contract(
    raw_value: str | bool | None,
    expected: str | None,
) -> None:
    """Boolean true and string 'true' map to 'forwardAndReverse' while preserving explicit modes."""
    assert normalize_gssapi_canonicalize_host_name(raw_value) == expected
    cfg = MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name=raw_value)
    kwargs = build_mongodb_client_kwargs(cfg)
    assert kwargs["gssapi_canonicalize_host_name"] == expected


@pytest.mark.parametrize(
    "factory",
    [
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_service_name=""),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_service_name="   "),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_service_name="mongo\x00db"),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_service_realm=""),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_service_realm="CORP\x00.NET"),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name="invalid"),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name=""),
        lambda: MongoDBConfig(auth_mechanism="GSSAPI", gssapi_canonicalize_host_name="forward\x00"),
        lambda: MongoDBConfig(auth_mechanism="SCRAM-SHA-256", gssapi_service_name="mongodb"),
        lambda: MongoDBConfig.from_url(
            "mongodb://user@db.example/?authMechanism=GSSAPI&authMechanismProperties=MALFORMED"
        ),
        lambda: MongoDBConfig.from_url(
            "mongodb://user@db.example/?authMechanism=GSSAPI&authMechanismProperties=CANONICALIZE_HOST_NAME:bogus"
        ),
    ],
    ids=[
        "empty-service-name",
        "blank-service-name",
        "nul-service-name",
        "empty-service-realm",
        "nul-service-realm",
        "invalid-canonicalize",
        "empty-canonicalize",
        "nul-canonicalize",
        "non-gssapi-mechanism",
        "malformed-auth-properties",
        "url-invalid-canonicalize",
    ],
)
def test_mongodb_config_gssapi_validation_errors(factory: Any) -> None:
    """Invalid GSSAPI properties and canonicalization modes raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        factory()


@pytest.mark.parametrize(
    ("cfg", "expected_socket_timeout_ms"),
    [
        (MongoDBConfig(), None),
        (MongoDBConfig(socket_timeout_ms=4500), 4500),
        (MongoDBConfig.from_url("mongodb://127.0.0.1:27017/app?socketTimeoutMS=4500"), 4500),
    ],
    ids=["default-none", "explicit-ms", "url-query-ms"],
)
def test_mongodb_config_socket_timeout_forwarding(
    cfg: MongoDBConfig,
    expected_socket_timeout_ms: int | None,
) -> None:
    """socket_timeout_ms forwards through build_mongodb_client_kwargs into SyncMongoDBClient."""
    kwargs = build_mongodb_client_kwargs(cfg)
    assert kwargs["socket_timeout_ms"] == expected_socket_timeout_ms
    client = SyncMongoDBClient(**kwargs)
    assert client is not None
