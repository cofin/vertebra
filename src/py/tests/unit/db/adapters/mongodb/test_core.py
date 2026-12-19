"""Unit tests for MongoDB adapter core helpers: OIDC adaptation, client kwargs, Arrow schema, and native loader."""

import sys
from typing import Any

import pytest

from vertebra._vertebra import NotSupportedError
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.adapters.mongodb.core import (
    adapt_oidc_callback,
    build_mongodb_client_kwargs,
    is_mongodb_auth_error,
    load_native_mongodb,
    normalize_arrow_schema,
)
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, reset_dependency_cache


class _StubTokenProvider:
    """Minimal DatabaseTokenProvider implementation returning deterministic tokens."""

    def __init__(self, token: str = "provider-oidc-token") -> None:
        self._token = token
        self.calls = 0

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        self.calls += 1
        return self._token

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        self.calls += 1
        return self._token

    def invalidate(self) -> None:
        return None


def test_adapt_oidc_callback_variants() -> None:
    """adapt_oidc_callback handles DatabaseTokenProvider, zero-arg callables, one-arg callables, and None."""
    assert adapt_oidc_callback(MongoDBConfig()) is None

    provider = _StubTokenProvider("tok-from-provider")
    adapted_provider = adapt_oidc_callback(MongoDBConfig(token_provider=provider))
    assert adapted_provider is not None
    assert adapted_provider({"version": 1}) == "tok-from-provider"
    assert provider.calls == 1

    zero_arg_calls: list[int] = []

    def _zero_arg() -> str:
        zero_arg_calls.append(1)
        return "tok-zero-arg"

    adapted_zero = adapt_oidc_callback(MongoDBConfig(oidc_callback=_zero_arg))
    assert adapted_zero is not None
    assert adapted_zero({"version": 1}) == "tok-zero-arg"
    assert len(zero_arg_calls) == 1

    seen_contexts: list[dict[str, Any]] = []

    def _one_arg(ctx: dict[str, Any]) -> str:
        seen_contexts.append(ctx)
        return "tok-one-arg"

    adapted_one = adapt_oidc_callback(MongoDBConfig(oidc_callback=_one_arg))
    assert adapted_one is not None
    assert adapted_one is _one_arg
    assert adapted_one({"idp_info": {"issuer": "https://issuer.example"}}) == "tok-one-arg"
    assert seen_contexts == [{"idp_info": {"issuer": "https://issuer.example"}}]


def test_build_kwargs_sets_oidc_mechanism_and_copies_fields() -> None:
    """build_mongodb_client_kwargs defaults OIDC mechanism, copies DocumentDB settings, and disables Rust CA injection."""
    provider = _StubTokenProvider("oidc-tok")
    docdb_cfg = MongoDBConfig.from_url(
        "mongodb://cluster.us-east-1.docdb.amazonaws.com:27017/mydb",
        token_provider=provider,
        preserve_int_types=True,
        preserve_binary=True,
        uuid_representation="unspecified",
    )
    kwargs = build_mongodb_client_kwargs(docdb_cfg)
    assert kwargs["uri"] == docdb_cfg.url
    assert kwargs["database"] == "mydb"
    assert kwargs["auth_mechanism"] == "MONGODB-OIDC"
    assert callable(kwargs["oidc_callback"])
    assert kwargs["oidc_callback"]({}) == "oidc-tok"
    assert kwargs["retry_writes"] is False
    assert kwargs["tls"] is True
    assert kwargs["tls_ca_pem"] is not None
    assert "BEGIN CERTIFICATE" in kwargs["tls_ca_pem"]
    assert kwargs["use_aws_rds_ca"] is False
    assert kwargs["preserve_int_types"] is True
    assert kwargs["preserve_binary"] is True
    assert kwargs["uuid_representation"] == "unspecified"

    plain_cfg = MongoDBConfig(url="mongodb://localhost:27017/app", auth_mechanism="SCRAM-SHA-256")
    plain_kwargs = build_mongodb_client_kwargs(plain_cfg)
    assert plain_kwargs["auth_mechanism"] == "SCRAM-SHA-256"
    assert plain_kwargs["oidc_callback"] is None
    assert plain_kwargs["use_aws_rds_ca"] is False


@pytest.mark.parametrize(
    ("raw_schema", "expected"),
    [
        (None, None),
        ({"_id": "utf8", "amount": "int64"}, [("_id", "utf8"), ("amount", "int64")]),
        ([("a", "int32"), ("b", "float64")], [("a", "int32"), ("b", "float64")]),
    ],
    ids=["none", "mapping", "sequence"],
)
def test_normalize_arrow_schema_valid(raw_schema: Any, expected: list[tuple[str, str]] | None) -> None:
    """normalize_arrow_schema converts mappings and sequences into validated pair lists."""
    assert normalize_arrow_schema(raw_schema) == expected


@pytest.mark.parametrize(
    "bad_schema",
    [
        [("a", 1)],
        [(123, "int64")],
        [("", "utf8")],
        [("a", "   ")],
        [("only_one",)],
        "not-a-schema",
        42,
    ],
    ids=[
        "non-str-type",
        "non-str-name",
        "empty-name",
        "blank-type",
        "single-element-tuple",
        "bare-str",
        "scalar-int",
    ],
)
def test_normalize_arrow_schema_rejects_invalid_entries(bad_schema: Any) -> None:
    """normalize_arrow_schema raises ImproperConfigurationError for invalid schema entries."""
    with pytest.raises(ImproperConfigurationError):
        normalize_arrow_schema(bad_schema)


def test_load_native_mongodb_raises_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """load_native_mongodb raises MissingDependencyError naming vertebra-core[mongodb] when wheel is absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.mongodb._native", None)
    reset_dependency_cache("vertebra.db.adapters.mongodb._native")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[mongodb\]") as exc_info:
            load_native_mongodb()
        assert exc_info.value.package == "vertebra-core[mongodb]"
    finally:
        reset_dependency_cache("vertebra.db.adapters.mongodb._native")


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (RuntimeError("Command failed with Authentication failed (code 18)"), True),
        (RuntimeError("Not authorized on admin to execute command"), True),
        (RuntimeError("OIDC callback returned empty token"), True),
        (RuntimeError("Connection refused"), False),
    ],
    ids=["auth-failed", "not-authorized", "oidc-error", "non-auth-error"],
)
def test_is_mongodb_auth_error(exc: BaseException, expected: bool) -> None:
    """is_mongodb_auth_error detects MongoDB authentication and authorization failures."""
    assert is_mongodb_auth_error(exc) is expected


@pytest.mark.parametrize("client_name", ["SyncMongoDBClient", "AsyncMongoDBClient"])
@pytest.mark.parametrize(
    "canonicalize_mode",
    [None, "none", "forward", "forwardAndReverse", "true", "false"],
    ids=["default", "none", "forward", "forwardAndReverse", "true", "false"],
)
def test_native_clients_accept_gssapi_kwargs_and_positional_args(
    client_name: str,
    canonicalize_mode: str | None,
) -> None:
    """SyncMongoDBClient and AsyncMongoDBClient accept GSSAPI kwargs while preserving positional callers."""
    native = load_native_mongodb()
    client_cls = getattr(native, client_name)

    client_kw = client_cls(
        "mongodb://127.0.0.1:27017/app",
        gssapi_service_name="mongodb",
        gssapi_service_realm="EXAMPLE.COM",
        gssapi_canonicalize_host_name=canonicalize_mode,
    )
    assert client_kw.closed is False

    client_pos = client_cls("mongodb://127.0.0.1:27017/app", "app")
    assert client_pos.closed is False


@pytest.mark.parametrize("client_name", ["SyncMongoDBClient", "AsyncMongoDBClient"])
@pytest.mark.parametrize(
    "bad_mode",
    ["invalid", "", "yes"],
    ids=["unknown", "empty", "yes"],
)
def test_native_clients_reject_invalid_gssapi_canonicalize_mode(
    client_name: str,
    bad_mode: str,
) -> None:
    """SyncMongoDBClient and AsyncMongoDBClient reject unsupported gssapi_canonicalize_host_name values."""
    native = load_native_mongodb()
    client_cls = getattr(native, client_name)

    with pytest.raises(ImproperConfigurationError):
        client_cls(
            "mongodb://127.0.0.1:27017/app",
            gssapi_canonicalize_host_name=bad_mode,
        )


@pytest.mark.parametrize("client_name", ["SyncMongoDBClient", "AsyncMongoDBClient"])
def test_native_clients_reject_gssapi_options_with_non_gssapi_mechanism(client_name: str) -> None:
    """SyncMongoDBClient and AsyncMongoDBClient reject gssapi_* options when auth_mechanism is not GSSAPI."""
    native = load_native_mongodb()
    client_cls = getattr(native, client_name)

    with pytest.raises(ImproperConfigurationError, match="gssapi_"):
        client_cls(
            "mongodb://127.0.0.1:27017/app",
            auth_mechanism="SCRAM-SHA-256",
            gssapi_service_name="mongodb",
        )


@pytest.mark.parametrize("client_name", ["SyncMongoDBClient", "AsyncMongoDBClient"])
def test_native_clients_gssapi_auth_mechanism_feature_gate(client_name: str) -> None:
    """SyncMongoDBClient and AsyncMongoDBClient gate auth_mechanism='GSSAPI' on GSSAPI_AUTH_COMPILED."""
    native = load_native_mongodb()
    client_cls = getattr(native, client_name)

    if native.GSSAPI_AUTH_COMPILED:
        client = client_cls(
            "mongodb://127.0.0.1:27017/app",
            auth_mechanism="GSSAPI",
            gssapi_service_name="mongodb",
            gssapi_service_realm="EXAMPLE.COM",
            gssapi_canonicalize_host_name="forward",
        )
        assert client.closed is False
    else:
        with pytest.raises(NotSupportedError, match="gssapi-auth"):
            client_cls(
                "mongodb://127.0.0.1:27017/app",
                auth_mechanism="GSSAPI",
                gssapi_service_name="mongodb",
                gssapi_service_realm="EXAMPLE.COM",
                gssapi_canonicalize_host_name="forward",
            )
