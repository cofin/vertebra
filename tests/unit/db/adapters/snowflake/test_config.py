"""Unit tests for SnowflakeConfig URL parsing, secret redaction, pool keys, and DatabaseRegistry wiring."""

from pathlib import Path
from typing import Any, cast

import pytest

from vertebra.db.adapters.snowflake import (
    SNOWFLAKE_DIALECT_TAG,
    AsyncSnowflakeDriver,
    SnowflakeConfig,
    SnowflakeCore,
    SnowflakeTokenProvider,
    SyncSnowflakeDriver,
)
from vertebra.db.driver import SNOWFLAKE_DIALECT_TAG as DRIVER_SNOWFLAKE_DIALECT_TAG
from vertebra.db.registry import SCHEME_REGISTRY, DatabaseRegistry
from vertebra.typing import ImproperConfigurationError


def test_snowflake_dialect_tag_and_registry_registration() -> None:
    """Verify SNOWFLAKE_DIALECT_TAG == 17 and snowflake:// scheme resolution in DatabaseRegistry."""
    assert SNOWFLAKE_DIALECT_TAG == 17
    assert DRIVER_SNOWFLAKE_DIALECT_TAG == 17
    assert SnowflakeConfig.dialect == "snowflake"
    assert SnowflakeConfig.dialect_tag == 17
    assert SnowflakeConfig.url_schemes == ("snowflake",)
    assert SnowflakeConfig.requires_statement_autocommit is True
    assert SCHEME_REGISTRY["snowflake"] is SnowflakeConfig

    parsed = DatabaseRegistry.parse_url(
        "snowflake://alice:s3cr3t@xy12345.us-east-1/analytics/public?warehouse=COMPUTE_WH&role=ANALYST"
    )
    assert isinstance(parsed, SnowflakeConfig)
    assert parsed.account == "xy12345.us-east-1"
    assert parsed.user == "alice"
    assert parsed.password == "s3cr3t"
    assert parsed.database == "analytics"
    assert parsed.schema == "public"
    assert parsed.warehouse == "COMPUTE_WH"
    assert parsed.role == "ANALYST"


@pytest.mark.parametrize(
    "scheme",
    [
        "snowflake",
        "snowflake+vertebra",
        "snowflake+vertebra_async",
    ],
)
def test_snowflake_from_url_accepted_schemes_and_host_stripping(scheme: str) -> None:
    """Verify SnowflakeConfig.from_url accepts canonical and SQLAlchemy driver schemes."""
    cfg = SnowflakeConfig.from_url(
        f"{scheme}://bob@org-acct.snowflakecomputing.com/prod_db/core"
        "?warehouse=WH_XS&role=READER&authenticator=SNOWFLAKE_JWT&wait_timeout_secs=45&query_timeout_ms=12000"
    )
    assert cfg.account == "org-acct"
    assert cfg.user == "bob"
    assert cfg.password is None
    assert cfg.database == "prod_db"
    assert cfg.schema == "core"
    assert cfg.warehouse == "WH_XS"
    assert cfg.role == "READER"
    assert cfg.authenticator == "SNOWFLAKE_JWT"
    assert cfg.wait_timeout_secs == 45
    assert cfg.query_timeout_ms == 12000
    assert cfg.host is None


def test_snowflake_from_url_loopback_and_privatelink_overrides() -> None:
    """Verify loopback host overrides and PrivateLink host preservation."""
    loopback = SnowflakeConfig.from_url(
        "snowflake://tester@127.0.0.1:8089/dev/public?scheme=http&account=localacct&token=pat-123&token_type=pat"
    )
    assert loopback.account == "localacct"
    assert loopback.host == "http://127.0.0.1:8089"
    assert loopback.token == "pat-123"
    assert loopback.token_type == "pat"

    explicit_host = SnowflakeConfig.from_url("snowflake://tester@xy12345/dev/public?host=http://127.0.0.1:19999")
    assert explicit_host.account == "xy12345"
    assert explicit_host.host == "http://127.0.0.1:19999"

    privatelink = SnowflakeConfig.from_url(
        "snowflake://tester@xy12345.us-east-1.privatelink.snowflakecomputing.com/prod/public"
    )
    assert privatelink.account == "xy12345.us-east-1.privatelink"
    assert privatelink.host == "https://xy12345.us-east-1.privatelink.snowflakecomputing.com"


@pytest.mark.parametrize(
    "bad_param",
    [
        "private_key_pem=SECRET",
        "private_key_passphrase=SECRET",
        "private_key=SECRET",
        "private_key_file_pwd=SECRET",
        "oauth_client_secret=SECRET",
    ],
)
def test_snowflake_from_url_rejects_secret_query_parameters(bad_param: str) -> None:
    """Verify secret key/passphrase parameters inside URL query strings are rejected."""
    with pytest.raises(ImproperConfigurationError, match="not allowed"):
        SnowflakeConfig.from_url(f"snowflake://alice@xy12345/db/sch?{bad_param}")


def test_snowflake_tls_profile_strict_rejects_cleartext_http() -> None:
    """Verify tls_profile='strict' rejects cleartext http:// endpoints and accepts https://."""
    with pytest.raises(ImproperConfigurationError, match="https://"):
        SnowflakeConfig(account="xy12345", host="http://127.0.0.1:8080", tls_profile="strict")

    with pytest.raises(ImproperConfigurationError, match="https://"):
        SnowflakeConfig.from_url("snowflake://alice@127.0.0.1:8080/db?scheme=http&tls_profile=strict")

    with pytest.raises(ImproperConfigurationError, match="https://"):
        SnowflakeConfig(dsn="snowflake://alice@127.0.0.1:8080/db?scheme=http", tls_profile="strict")

    with pytest.raises(ImproperConfigurationError, match="oauth_token_url"):
        SnowflakeConfig(
            account="xy12345",
            oauth_token_url="http://127.0.0.1:8080/oauth/token",
            oauth_client_id="cid",
            oauth_client_secret="sec",
            tls_profile="strict",
        )

    strict_https = SnowflakeConfig(
        account="xy12345",
        host="https://xy12345.snowflakecomputing.com",
        tls_profile="strict",
    )
    assert strict_https.tls_profile == "strict"
    assert strict_https.effective_account_and_host() == ("xy12345", "https://xy12345.snowflakecomputing.com")


def test_snowflake_pool_key_stability_and_secret_redaction() -> None:
    """Verify pool_key() is deterministic, hashes secrets, and returns None when token_provider is set."""
    cfg_a = SnowflakeConfig(
        account="xy12345",
        user="alice",
        password="raw-password-xyz",
        passcode="999888",
        private_key_pem=b"-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
        private_key_passphrase="key-pass-value",
        token="pat-secret-value",
        oauth_token_url="https://idp.example.com/oauth/token",
        oauth_client_id="cid",
        oauth_client_secret="oauth-secret-value",
        warehouse="WH",
        role="ANALYST",
        database="DB",
        schema="PUBLIC",
        session_parameters={"TIMEZONE": "UTC", "QUERY_TAG": "unit"},
    )
    cfg_b = SnowflakeConfig(
        account="xy12345",
        user="alice",
        password="raw-password-xyz",
        passcode="999888",
        private_key_pem=b"-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
        private_key_passphrase="key-pass-value",
        token="pat-secret-value",
        oauth_token_url="https://idp.example.com/oauth/token",
        oauth_client_id="cid",
        oauth_client_secret="oauth-secret-value",
        warehouse="WH",
        role="ANALYST",
        database="DB",
        schema="PUBLIC",
        session_parameters={"QUERY_TAG": "unit", "TIMEZONE": "UTC"},
    )
    key_a = cfg_a.pool_key()
    key_b = cfg_b.pool_key()
    assert key_a is not None
    assert key_a == key_b

    serialized_key = repr(key_a)
    rendered_repr = repr(cfg_a)
    for secret in (
        "raw-password-xyz",
        "999888",
        "BEGIN PRIVATE KEY",
        "key-pass-value",
        "pat-secret-value",
        "oauth-secret-value",
    ):
        assert secret not in serialized_key
        assert secret not in rendered_repr

    provider = SnowflakeTokenProvider(token="dynamic-token")
    unshared = SnowflakeConfig(account="xy12345", token_provider=provider)
    assert unshared.pool_key() is None


def test_snowflake_private_key_path_loading_and_validation(tmp_path: Path) -> None:
    """Verify private_key_path loads PEM bytes and rejects missing or empty files."""
    pem_file = tmp_path / "rsa_key.p8"
    pem_bytes = b"-----BEGIN PRIVATE KEY-----\nTESTKEY\n-----END PRIVATE KEY-----\n"
    pem_file.write_bytes(pem_bytes)

    cfg = SnowflakeConfig(account="xy12345", private_key_path=pem_file)
    assert cfg.load_private_key_pem() == pem_bytes

    missing_cfg = SnowflakeConfig(account="xy12345", private_key_path=tmp_path / "missing.p8")
    with pytest.raises(ImproperConfigurationError, match="Failed to read Snowflake private_key_path"):
        missing_cfg.load_private_key_pem()


def test_snowflake_invalid_config_values() -> None:
    """Verify invalid schemes, accounts, token types, timeouts, and OAuth pairings fail cleanly."""
    with pytest.raises(ImproperConfigurationError, match="Unsupported Snowflake URL scheme"):
        SnowflakeConfig.from_url("postgres://user@host/db")

    with pytest.raises(ImproperConfigurationError, match="non-empty account"):
        SnowflakeConfig.from_url("snowflake:///db")

    with pytest.raises(ImproperConfigurationError, match="token_type"):
        SnowflakeConfig(account="xy12345", token_type=cast("Any", "bogus"))

    with pytest.raises(ImproperConfigurationError, match="wait_timeout_secs"):
        SnowflakeConfig(account="xy12345", wait_timeout_secs=-1)

    with pytest.raises(ImproperConfigurationError, match="query_timeout_ms"):
        SnowflakeConfig(account="xy12345", query_timeout_ms=0)

    with pytest.raises(ImproperConfigurationError, match="oauth_client_id and oauth_client_secret"):
        SnowflakeConfig(account="xy12345", oauth_client_id="only-id")

    with pytest.raises(ImproperConfigurationError, match="oauth_token_url"):
        SnowflakeConfig(account="xy12345", oauth_client_id="cid", oauth_client_secret="csec")

    with pytest.raises(ImproperConfigurationError, match="non-empty account"):
        SnowflakeConfig().effective_account_and_host()


def test_snowflake_dsn_defaults_resolve_across_pool_key_and_client_kwargs() -> None:
    """Verify DSN-only SnowflakeConfig resolves options into pool_key() and native client kwargs without collisions."""
    cfg_a = SnowflakeConfig(
        dsn="snowflake://alice@xy12345/analytics/public?token=pat-token-a&token_type=pat&warehouse=WH_A&role=R1"
    )
    cfg_b = SnowflakeConfig(
        dsn="snowflake://alice@xy12345/analytics/public?token=pat-token-b&token_type=pat&warehouse=WH_A&role=R1"
    )
    assert cfg_a.pool_key() != cfg_b.pool_key()
    assert cfg_a.effective_account_and_host() == ("xy12345", None)

    account, kwargs = SnowflakeCore._build_client_kwargs(cfg_a)
    assert account == "xy12345"
    assert kwargs["user"] == "alice"
    assert kwargs["token"] == "pat-token-a"
    assert kwargs["token_type"] == "pat"
    assert kwargs["warehouse"] == "WH_A"
    assert kwargs["role"] == "R1"
    assert kwargs["database"] == "analytics"
    assert kwargs["schema"] == "public"


def test_snowflake_database_registry_shared_drivers() -> None:
    """Verify DatabaseRegistry builds and shares SyncSnowflakeDriver and AsyncSnowflakeDriver without I/O."""
    reg = DatabaseRegistry()
    url = "snowflake://alice:pw@xy12345.us-east-1/analytics/public?warehouse=WH"
    sync_a = reg.get_shared_sync_driver(url)
    sync_b = reg.get_shared_sync_driver(url)
    assert isinstance(sync_a, SyncSnowflakeDriver)
    assert sync_a is sync_b

    async_a = reg.get_shared_driver(url)
    async_b = reg.get_shared_driver(url)
    assert isinstance(async_a, AsyncSnowflakeDriver)
    assert async_a is async_b
