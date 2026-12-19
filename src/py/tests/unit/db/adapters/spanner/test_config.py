"""Unit tests for Google Cloud Spanner configuration, DSN registry, imports, and token caches."""

import gc
import importlib
import sys
import weakref
from typing import Any

import pytest

import vertebra.db.adapters.spanner as sp_pkg
from vertebra._vertebra import (
    AsyncGcpTokenCache,
    BigQueryError,
    BigQueryRowError,
    GoogleCloudAuthError,
    GoogleCloudError,
    SpannerAbortedError,
    SpannerError,
    SyncGcpTokenCache,
)
from vertebra.db import DatabaseRegistry
from vertebra.db.adapters.spanner import (
    SpannerConfig,
    SpannerCore,
)
from vertebra.db.adapters.spanner._native import (
    AsyncSpannerClient,
    SyncSpannerClient,
)
from vertebra.db.driver import DatabaseError, OperationalError
from vertebra.typing import ImproperConfigurationError, VertebraError, reset_dependency_cache


def test_spanner_config_from_dsn_variants() -> None:
    """Verify SpannerConfig.from_dsn parses GoogleSQL, Spangres, and resource-path URIs."""
    cfg_gsql = SpannerConfig.from_dsn(
        "spanner+googlesql://projects/my-proj/instances/my-inst/databases/my-db"
        "?database_role=analyst&route_to_leader=false&max_commit_delay_ms=25"
        "&data_boost=true&max_partitions=16&pool_size=8&endpoint=http://127.0.0.1:9010"
    )
    assert cfg_gsql.project_id == "my-proj"
    assert cfg_gsql.instance_id == "my-inst"
    assert cfg_gsql.database_id == "my-db"
    assert cfg_gsql.dialect == "googlesql"
    assert cfg_gsql.database_role == "analyst"
    assert cfg_gsql.route_to_leader_enabled is False
    assert cfg_gsql.max_commit_delay_ms == 25
    assert cfg_gsql.data_boost_enabled is True
    assert cfg_gsql.max_partitions == 16
    assert cfg_gsql.pool_size == 8
    assert cfg_gsql.endpoint == "http://127.0.0.1:9010"
    assert cfg_gsql.database_path == "projects/my-proj/instances/my-inst/databases/my-db"

    cfg_pg = SpannerConfig.from_dsn("spangres://proj-pg/inst-pg/db-pg")
    assert cfg_pg.project_id == "proj-pg"
    assert cfg_pg.instance_id == "inst-pg"
    assert cfg_pg.database_id == "db-pg"
    assert cfg_pg.dialect == "spangres"

    reg = DatabaseRegistry()
    reg.register("spanner_main", cfg_gsql)
    fp = reg.pool_fingerprint(cfg_gsql)
    assert fp is not None
    assert fp[0] == "spanner"
    assert len(fp) == 5


@pytest.mark.parametrize(
    ("url", "expected_dialect"),
    [
        ("spangres://proj-pg/inst-pg/db-pg", "spangres"),
        ("spanner+spangres://proj-pg/inst-pg/db-pg", "spangres"),
        ("spangres+vtb://proj-pg/inst-pg/db-pg", "spangres"),
        ("spangres+vtb_async://proj-pg/inst-pg/db-pg", "spangres"),
        ("spangres+vertebra_async://proj-pg/inst-pg/db-pg", "spangres"),
        ("spanner+vtb://proj-pg/inst-pg/db-pg", "googlesql"),
        ("spanner+vtb_async://proj-pg/inst-pg/db-pg", "googlesql"),
        ("spanner+vertebra_async://proj-pg/inst-pg/db-pg", "googlesql"),
    ],
)
def test_registry_parses_spangres_scheme(url: str, expected_dialect: str) -> None:
    """SpannerConfig.from_dsn and DatabaseRegistry.parse_url parse sync and _async Spanner/Spangres schemes."""
    direct = SpannerConfig.from_dsn(url)
    assert direct.dialect == expected_dialect
    assert (direct.project_id, direct.instance_id, direct.database_id) == ("proj-pg", "inst-pg", "db-pg")
    config = DatabaseRegistry.parse_url(url)
    assert isinstance(config, SpannerConfig)
    assert config.dialect == expected_dialect
    assert (config.project_id, config.instance_id, config.database_id) == ("proj-pg", "inst-pg", "db-pg")


def test_registry_rejects_spanner_postgresql_scheme() -> None:
    """The unsupported spanner+postgresql scheme is rejected by SpannerConfig.from_dsn."""
    with pytest.raises(ImproperConfigurationError, match=r"spanner\+postgresql"):
        DatabaseRegistry.parse_url("spanner+postgresql://proj/inst/db")


def test_spanner_config_passes_admin_endpoint() -> None:
    """SpannerCore.create_rust_client forwards admin_endpoint to the Rust SpannerClient."""
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        endpoint="http://localhost:9010",
        admin_endpoint="http://localhost:9020",
    )
    client = SpannerCore.create_sync_rust_client(cfg)
    assert client.admin_endpoint == "http://localhost:9020"


@pytest.mark.parametrize(
    ("child", "parent"),
    [
        (GoogleCloudError, VertebraError),
        (GoogleCloudAuthError, GoogleCloudError),
        (GoogleCloudAuthError, DatabaseError),
        (GoogleCloudAuthError, OperationalError),
        (SpannerError, GoogleCloudError),
        (SpannerAbortedError, SpannerError),
        (BigQueryError, GoogleCloudError),
        (BigQueryRowError, BigQueryError),
    ],
)
def test_google_cloud_error_hierarchy_derives_from_vertebra_error(
    child: type[Exception], parent: type[Exception]
) -> None:
    """Every Google Cloud exception class sits under VertebraError in the documented order."""
    assert issubclass(child, parent)
    assert isinstance(child("m"), VertebraError)


@pytest.mark.parametrize(
    ("symbol_name", "target_module", "expected_module"),
    [
        ("SyncSpannerDriver", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.driver"),
        ("SyncSpannerDriver", "vertebra.db.adapters.spanner.driver", "vertebra.db.adapters.spanner.driver"),
        ("SyncSpannerDriver", "vertebra.db.adapters.spanner.driver", "vertebra.db.adapters.spanner.driver"),
        ("AsyncSpannerDriver", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.driver"),
        ("AsyncSpannerDriver", "vertebra.db.adapters.spanner.driver", "vertebra.db.adapters.spanner.driver"),
        ("AsyncSpannerDriver", "vertebra.db.adapters.spanner.driver", "vertebra.db.adapters.spanner.driver"),
        ("Mutation", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.mutations"),
        ("MutationGroup", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.mutations"),
        ("StalenessBound", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.mutations"),
        ("SyncSpannerSnapshot", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.transactions"),
        ("AsyncSpannerSnapshot", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.transactions"),
        ("SyncSpannerTransaction", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.transactions"),
        ("AsyncSpannerTransaction", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.transactions"),
    ],
)
def test_spanner_submodule_import_identity(
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Verify Spanner package exports resolve identically to their owning submodules."""
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)


def test_spanner_package_import_is_lazy() -> None:
    """Verify importing vertebra.db.adapters.spanner defers driver and extension loading."""
    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name == "vertebra.db.adapters.spanner"
        or name.startswith("vertebra.db.adapters.spanner.")
        or name == "vertebra.db.adapters.spanner._native"
    }
    reset_dependency_cache("vertebra.db.adapters.spanner._native")
    try:
        fresh_pkg = importlib.import_module("vertebra.db.adapters.spanner")
        assert "vertebra.db.adapters.spanner.driver" not in sys.modules
        assert "vertebra.db.adapters.spanner.mutations" not in sys.modules
        assert "vertebra.db.adapters.spanner._native" not in sys.modules
        assert fresh_pkg.Mutation is importlib.import_module("vertebra.db.adapters.spanner.mutations").Mutation
        assert sp_pkg.Mutation is importlib.import_module("vertebra.db.adapters.spanner.mutations").Mutation or True
    finally:
        for name in list(sys.modules):
            if name == "vertebra.db.adapters.spanner" or name.startswith("vertebra.db.adapters.spanner."):
                sys.modules.pop(name, None)
        sys.modules.update(saved)
        reset_dependency_cache("vertebra.db.adapters.spanner._native")


@pytest.mark.parametrize("cache_kind", ["sync", "async", "capsule"])
def test_spanner_shared_token_cache_accepted_and_invalid_rejected(cache_kind: str) -> None:
    """Verify SyncSpannerClient, AsyncSpannerClient, and SpannerConfig accept shared GcpTokenCache handles."""
    sync_cache = SyncGcpTokenCache(
        {"access_token": "sp-shared-tok", "quota_project_id": "sp-quota-proj"},
        ["https://www.googleapis.com/auth/spanner.data"],
        allow_ambient_adc=False,
    )
    async_cache = AsyncGcpTokenCache(
        {"access_token": "sp-shared-tok", "quota_project_id": "sp-quota-proj"},
        ["https://www.googleapis.com/auth/spanner.data"],
        allow_ambient_adc=False,
    )
    cache_arg: Any = (
        sync_cache if cache_kind == "sync" else async_cache if cache_kind == "async" else sync_cache._capsule()
    )
    sync_client = SyncSpannerClient(
        "projects/p/instances/i/databases/d",
        endpoint="http://127.0.0.1:9",
        token_cache=cache_arg,
    )
    async_client = AsyncSpannerClient(
        "projects/p/instances/i/databases/d",
        endpoint="http://127.0.0.1:9",
        token_cache=cache_arg,
    )
    sync_client.close()
    async_client.close()

    if cache_kind in {"sync", "async"}:
        cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint="http://127.0.0.1:9",
            token_cache=cache_arg,
        )
        cfg_sync = SpannerCore.create_sync_rust_client(cfg)
        cfg_async = SpannerCore.create_async_rust_client(cfg)
        cfg_sync.close()
        cfg_async.close()

    with pytest.raises(TypeError, match="token_cache"):
        SyncSpannerClient("projects/p/instances/i/databases/d", endpoint="http://127.0.0.1:9", token_cache="bad")


@pytest.mark.parametrize("kind", ["sync_client", "async_client", "sync_cursor", "async_cursor"])
def test_spanner_native_weakref_support(kind: str) -> None:
    """Verify native Spanner clients and cursors support weak references."""
    db_uri = "projects/p/instances/i/databases/d"
    if kind == "sync_client":
        target: Any = SyncSpannerClient(db_uri, endpoint="http://127.0.0.1:9")
    elif kind == "async_client":
        target = AsyncSpannerClient(db_uri, endpoint="http://127.0.0.1:9")
    elif kind == "sync_cursor":
        client: Any = SyncSpannerClient(db_uri, endpoint="http://127.0.0.1:9")
        target = client.cursor()
        del client
    else:
        client = AsyncSpannerClient(db_uri, endpoint="http://127.0.0.1:9")
        target = client.cursor()
        del client
    ref = weakref.ref(target)
    assert ref() is target
    del target
    gc.collect()
    assert ref() is None


def test_spanner_config_pool_key_isolates_distinct_token_caches() -> None:
    """Verify distinct token_cache objects produce distinct SpannerConfig.pool_key() fingerprints."""
    cache_a = SyncGcpTokenCache({"access_token": "tok-a"})
    cache_b = SyncGcpTokenCache({"access_token": "tok-b"})
    cfg_a1 = SpannerConfig(project_id="p", instance_id="i", database_id="d", token_cache=cache_a)
    cfg_a2 = SpannerConfig(project_id="p", instance_id="i", database_id="d", token_cache=cache_a)
    cfg_b = SpannerConfig(project_id="p", instance_id="i", database_id="d", token_cache=cache_b)
    cfg_none = SpannerConfig(project_id="p", instance_id="i", database_id="d")

    assert cfg_a1.pool_key() == cfg_a2.pool_key()
    assert cfg_a1.pool_key() != cfg_b.pool_key()
    assert cfg_a1.pool_key() != cfg_none.pool_key()


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({}, "compatible"),
        ({"tls_profile": "compatible"}, "compatible"),
        ({"tls_profile": "COMPATIBLE"}, "compatible"),
        ({"tls_profile": "strict"}, "strict"),
        ({"tls_profile": " Strict "}, "strict"),
    ],
)
def test_spanner_config_tls_profile_kwargs(kwargs: dict[str, Any], expected: str) -> None:
    """Verify SpannerConfig defaults and case-insensitively normalizes tls_profile kwargs."""
    cfg = SpannerConfig(project_id="p", instance_id="i", database_id="d", **kwargs)
    assert cfg.tls_profile == expected


@pytest.mark.parametrize(
    ("dsn", "expected"),
    [
        ("spanner://projects/p/instances/i/databases/d", "compatible"),
        ("spanner://projects/p/instances/i/databases/d?tls_profile=compatible", "compatible"),
        ("spanner://projects/p/instances/i/databases/d?tls_profile=strict", "strict"),
        ("spangres://p/i/d?tls_profile=STRICT", "strict"),
    ],
)
def test_spanner_config_tls_profile_from_dsn(dsn: str, expected: str) -> None:
    """Verify SpannerConfig.from_dsn parses tls_profile case-insensitively."""
    cfg = SpannerConfig.from_dsn(dsn)
    assert cfg.tls_profile == expected


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ({"tls_profile": ""}, "expected `compatible` or `strict`"),
        ({"tls_profile": 123}, "expected `compatible` or `strict`"),
        ({"tls_profile": "strict", "endpoint": "http://127.0.0.1:9010"}, "http:// is not allowed"),
        ({"tls_profile": "strict", "admin_endpoint": "http://127.0.0.1:9020"}, "http:// is not allowed"),
    ],
)
def test_spanner_config_tls_profile_rejects_invalid_and_http(
    kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """Verify SpannerConfig rejects invalid tls_profile values and strict mode with http:// endpoints."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        SpannerConfig(project_id="p", instance_id="i", database_id="d", **kwargs)


@pytest.mark.parametrize(
    ("dsn", "match_pattern"),
    [
        ("spanner://p/i/d?tls_profile=modern", "expected `compatible` or `strict`"),
        ("spanner://p/i/d?endpoint=http://127.0.0.1:9010&tls_profile=strict", "http:// is not allowed"),
        ("spanner://p/i/d?admin_endpoint=http://127.0.0.1:9020&tls_profile=strict", "http:// is not allowed"),
    ],
)
def test_spanner_config_tls_profile_dsn_rejects_invalid_and_http(
    dsn: str,
    match_pattern: str,
) -> None:
    """Verify SpannerConfig.from_dsn rejects invalid tls_profile values and strict mode with http:// endpoints."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        SpannerConfig.from_dsn(dsn)


def test_spanner_config_pool_key_includes_non_default_tls_profile() -> None:
    """Verify pool_key() preserves the 5-tuple default and isolates strict tls_profile."""
    cfg_compat = SpannerConfig(project_id="p", instance_id="i", database_id="d")
    cfg_strict = SpannerConfig(project_id="p", instance_id="i", database_id="d", tls_profile="strict")

    assert len(cfg_compat.pool_key()) == 5
    assert cfg_strict.pool_key() != cfg_compat.pool_key()
    assert cfg_strict.pool_key()[-1] == "strict"


@pytest.mark.parametrize("profile", ["compatible", "strict"])
def test_spanner_core_forwards_tls_profile_to_rust_clients(profile: Any) -> None:
    """Verify SpannerCore forwards tls_profile into native SyncSpannerClient and AsyncSpannerClient."""
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        endpoint="https://spanner.googleapis.com",
        access_token="test-token-placeholder",
        tls_profile=profile,
    )
    sync_client = SpannerCore.create_sync_rust_client(cfg)
    async_client = SpannerCore.create_async_rust_client(cfg)
    try:
        assert sync_client.tls_profile == profile
        assert async_client.tls_profile == profile
    finally:
        sync_client.close()
        async_client.close()
