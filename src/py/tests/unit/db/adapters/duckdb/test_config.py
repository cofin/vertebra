"""Unit tests for DuckDB configuration, secret validation, bootstrap guards, and error attributes."""

import math
from pathlib import Path
from typing import Any, cast

import pytest

import vertebra.db.adapters.duckdb._native as native_duckdb_mod
from vertebra._vertebra import duckdb_bootstrap_statements
from vertebra.db import (
    DatabaseError,
    DataError,
    IntegrityError,
    InterfaceError,
    ProgrammingError,
)
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
    DuckDBCore,
    DuckDBSecretConfig,
    SyncDuckDBDriver,
)
from vertebra.db.adapters.duckdb._native import AsyncDuckDBClient, SyncDuckDBClient
from vertebra.extensions.sqlspec.adapters.duckdb.core import build_connection_config
from vertebra.storage import GCSConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional

native_duckdb = import_optional("vertebra.db.adapters.duckdb._native")


@pytest.mark.parametrize(
    ("bad_kwargs", "match_pattern"),
    [
        ({"path": "bad\0path.duckdb"}, "NUL"),
        ({"database": "bad\0db.duckdb"}, "NUL"),
        ({"temp_directory": "/tmp/bad\0dir"}, "NUL"),
        ({"temp_directory": "/tmp/bad\ndir"}, "CR or LF"),
        ({"config": {"custom\0key": "1"}}, "NUL"),
        ({"config": {"threads = 1; DROP TABLE x": "1"}}, "Invalid SQL identifier"),
        ({"config": {"threads": "1\0"}}, "NUL"),
        ({"config": {"threads": "1\nSET bad = '1'"}}, "CR or LF"),
        ({"init_statements": ("SELECT 1\0",)}, "NUL"),
        ({"pool_max_size": 0}, "pool_max_size"),
        ({"pool_max_size": -2}, "pool_max_size"),
    ],
    ids=[
        "nul_path",
        "nul_database",
        "nul_temp_dir",
        "newline_temp_dir",
        "nul_config_key",
        "injected_config_key",
        "nul_config_val",
        "newline_config_val",
        "nul_init_stmt",
        "zero_pool_max",
        "negative_pool_max",
    ],
)
def test_duckdb_config_and_driver_reject_invalid_inputs_pure_in_memory(
    bad_kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """`DuckDBConfig`, `SyncDuckDBDriver`, and `AsyncDuckDBDriver` reject invalid identifiers, NUL/CRLF, and non-positive pool sizes."""
    cfg = DuckDBConfig(**bad_kwargs)
    if "pool_max_size" in bad_kwargs:
        with pytest.raises(InterfaceError, match=match_pattern):
            SyncDuckDBDriver(cfg)
        with pytest.raises(InterfaceError, match=match_pattern):
            AsyncDuckDBDriver(cfg)
    else:
        with pytest.raises(InterfaceError, match=match_pattern):
            cfg.bootstrap_statements()


@pytest.mark.parametrize(
    "client_cls",
    [SyncDuckDBClient, AsyncDuckDBClient],
    ids=["sync_client", "async_client"],
)
def test_native_duckdb_client_rejects_nul_bytes_and_zero_connections(
    client_cls: type[Any],
) -> None:
    """`SyncDuckDBClient` and `AsyncDuckDBClient` raise `InterfaceError` on NUL bytes or `max_connections == 0`."""
    with pytest.raises(InterfaceError) as zero_conn_exc:
        client_cls(":memory:", max_connections=0)
    assert zero_conn_exc.value.sqlstate == "HY000"
    assert zero_conn_exc.value.is_transient is False

    with pytest.raises(InterfaceError) as nul_path_exc:
        client_cls("bad\0.duckdb")
    assert nul_path_exc.value.sqlstate == "HY000"

    with pytest.raises(InterfaceError):
        client_cls(":memory:", extensions=["bad\0ext"])


def test_duckdb_secret_redaction_and_fail_loud_extension_bootstrap() -> None:
    """Secrets are redacted in `repr()` and unknown extensions fail loudly during pool bootstrap."""
    secret = DuckDBSecretConfig(
        name="prod_s3",
        secret_type="s3",
        value={
            "key_id": "AKIAIOSFODNN7EXAMPLE",
            "secret": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "region": "us-east-1",
        },
    )
    rendered_repr = repr(secret)
    assert "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY" not in rendered_repr
    assert "<redacted>" in rendered_repr

    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="bad\0name", value={"secret": "s"}).to_create_secret_sql()

    client = SyncDuckDBClient(":memory:", max_connections=1)
    try:
        client.execute(
            "CREATE OR REPLACE SECRET vtb_secret_redaction (TYPE http, BEARER_TOKEN 'super-secret-bearer-value-99')"
        )
        assert "super-secret-bearer-value-99" not in repr(client)
        assert "super-secret-bearer-value-99" not in repr(client.to_async())
    finally:
        client.close()

    with pytest.raises(DatabaseError):
        SyncDuckDBDriver(
            DuckDBConfig(
                extensions=("nonexistent_vtb_duckdb_extension_xyz",),
                threads=1,
                pool_max_size=1,
                config={"custom_extension_repository": "file:///nonexistent"},
            )
        )


@pytest.mark.parametrize(
    ("setup_sql", "failing_sql", "expected_cls", "expected_sqlstate"),
    [
        (
            "CREATE TABLE u_err (id INTEGER PRIMARY KEY); INSERT INTO u_err VALUES (1)",
            "INSERT INTO u_err VALUES (1)",
            IntegrityError,
            "23000",
        ),
        (
            None,
            "SELECT * FROM nonexistent_table_xyz_duckdb",
            ProgrammingError,
            "42000",
        ),
        (
            None,
            "SELECT CAST('not_an_int' AS INTEGER)",
            DataError,
            "22000",
        ),
    ],
    ids=["unique_violation", "missing_table", "invalid_cast"],
)
def test_duckdb_database_error_attributes(
    setup_sql: str | None,
    failing_sql: str,
    expected_cls: type[DatabaseError],
    expected_sqlstate: str,
) -> None:
    """Raised DuckDB exceptions populate `.sqlstate`, `.vendor_code`, and `.is_transient`."""
    driver = SyncDuckDBDriver(DuckDBConfig(threads=1, pool_max_size=1))
    try:
        if setup_sql is not None:
            for stmt in setup_sql.split(";"):
                if stmt.strip():
                    driver.execute(stmt.strip())
        with pytest.raises(expected_cls) as exc_info:
            driver.select(failing_sql)
        err = exc_info.value
        assert isinstance(err, DatabaseError)
        assert err.sqlstate == expected_sqlstate
        assert err.vendor_code is None
        assert err.is_transient is False
    finally:
        driver.close()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"persistent": True, "value_provider": lambda: {"bearer_token": "tok"}},
        {"refresh_interval_seconds": True},
        {"refresh_interval_seconds": False},
        {"refresh_interval_seconds": 0.0},
        {"refresh_interval_seconds": -1.0},
        {"refresh_interval_seconds": float("nan")},
        {"refresh_interval_seconds": float("inf")},
    ],
)
def test_duckdb_secret_config_rejects_invalid_persistent_and_refresh_intervals(
    kwargs: dict[str, Any],
) -> None:
    """Verify DuckDBSecretConfig fails closed on persistent dynamic providers and invalid intervals."""
    with pytest.raises(ImproperConfigurationError):
        DuckDBSecretConfig(name="invalid_secret", secret_type="http", **kwargs)
    assert math.isfinite(DuckDBSecretConfig(name="ok_secret", secret_type="http").effective_refresh_interval())


def test_duckdb_sync_secret_provider_and_bootstrap_property_guards() -> None:
    """Verify SyncDuckDBDriver rejects async secret providers and exposes read-only bootstrap statements."""

    async def _async_secret() -> dict[str, str]:
        return {"token": "abc"}

    cfg = DuckDBConfig(
        database=":memory:",
        secrets=(
            DuckDBSecretConfig(
                name="dyn",
                secret_type="bearer",
                value_provider=_async_secret,
                persistent=False,
                required=False,
            ),
        ),
    )
    with pytest.raises(ImproperConfigurationError, match="requires a synchronous `value_provider`"):
        SyncDuckDBDriver(cfg)

    sync_drv = SyncDuckDBDriver(DuckDBConfig(database=":memory:", threads=1, pool_max_size=1))
    try:
        assert isinstance(sync_drv.executed_bootstrap_statements, tuple)
        mutable_view: Any = sync_drv
        with pytest.raises(AttributeError):
            mutable_view.executed_bootstrap_statements = ()
    finally:
        sync_drv.close()


@pytest.mark.parametrize(
    ("message", "should_invalidate"),
    [
        ("HTTP Error: unable to connect (HTTP 401)", True),
        ("HTTP Error: forbidden (HTTP 403)", True),
        ("IO Error: HTTP 401 while reading parquet", True),
        ("IO Error: http 403 denied", True),
        ("HTTP/1.1 401 Unauthorized", True),
        ("HTTP/2 403 Forbidden", True),
        ("request failed with status code 401", True),
        ("request failed with status code 403", True),
        ("401 unauthorized token expired", True),
        ("403 forbidden access denied", True),
        ("HTTP Error: not found (HTTP 404)", False),
        ("HTTP Error: internal server error (HTTP 500)", False),
        ("syntax error near 4010", False),
    ],
)
def test_duckdb_credential_rejection_pattern_matrix(message: str, should_invalidate: bool) -> None:
    """Broadened 401/403 detection matches parenthesized and unparenthesized messages case-insensitively."""
    invalidated: list[int] = []

    class _Provider:
        def invalidate(self, gen: int) -> None:
            invalidated.append(gen)

        def __call__(self) -> dict[str, str]:
            return {"bearer_token": "tok"}

    secret = DuckDBSecretConfig(name="s_pat", secret_type="http", value_provider=_Provider())
    generations = {"s_pat": 1}
    matched = DuckDBCore.invalidate_rejected_credentials(RuntimeError(message), (secret,), generations)
    assert matched is should_invalidate
    assert invalidated == ([1] if should_invalidate else [])


def test_duckdb_database_error_export_and_temporary_secret_read_only(tmp_path: Path) -> None:
    """`vertebra.db.adapters.duckdb._native` exports canonical `DatabaseError`, and `read_only=True` allows temporary secrets."""
    assert native_duckdb_mod.DatabaseError is DatabaseError
    assert "DatabaseError" in native_duckdb_mod.__all__

    persistent_sql = DuckDBSecretConfig(
        name="p_sec",
        secret_type="http",
        value={"bearer_token": "tok"},
        persistent=True,
    ).to_create_secret_sql()
    assert persistent_sql.startswith("CREATE OR REPLACE PERSISTENT SECRET p_sec (")

    db_file = tmp_path / "ro_secrets.duckdb"
    writer = SyncDuckDBDriver(DuckDBConfig(path=str(db_file), threads=1, pool_max_size=1))
    try:
        writer.execute("CREATE TABLE ro_items (id INTEGER)")
        writer.execute("INSERT INTO ro_items VALUES (7)")
    finally:
        writer.close()

    secret = DuckDBSecretConfig(name="ro_http", secret_type="http", value={"bearer_token": "ro-tok"})
    reader = SyncDuckDBDriver(
        DuckDBConfig(path=str(db_file), read_only=True, secrets=(secret,), threads=1, pool_max_size=1)
    )
    try:
        assert reader.select_value("SELECT id FROM ro_items") == 7
        reader.execute("CREATE OR REPLACE TEMPORARY SECRET ro_http_2 (TYPE http, BEARER_TOKEN 't2')")
        reader.execute("DROP TEMPORARY SECRET ro_http_2")
        with pytest.raises(DatabaseError):
            reader.execute("INSERT INTO ro_items VALUES (8)")
    finally:
        reader.close()


async def test_duckdb_driver_base_bootstrap_closed_and_loose_config_coercion() -> None:
    """Both drivers share identical bootstrap tuples, closed errors, and loose config coercion."""
    loose_cfg = DuckDBConfig(pool_max_size=cast("Any", 2.9), threads=1)
    sync_driver = SyncDuckDBDriver(loose_cfg)
    async_driver = AsyncDuckDBDriver(loose_cfg)
    try:
        assert sync_driver.executed_bootstrap_statements == async_driver.executed_bootstrap_statements
        assert sync_driver._client is not None
        assert async_driver._client is not None
        assert sync_driver._client.max_connections == 2
        assert async_driver._client.max_connections == 2
        coerced_kwargs = sync_driver._native_client_kwargs(())
        assert coerced_kwargs["max_connections"] == 2
        assert coerced_kwargs["parquet_metadata_cache"] is False
    finally:
        sync_driver.close()
        await async_driver.close()

    string_threads_cfg = DuckDBConfig(threads=cast("Any", "4"))
    with pytest.raises(TypeError):
        SyncDuckDBDriver(string_threads_cfg)
    with pytest.raises(TypeError):
        AsyncDuckDBDriver(string_threads_cfg)

    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        sync_driver.cursor()
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        sync_driver.execute_many("SELECT ?", [(1,)])
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        sync_driver.select_to_arrow("SELECT 1")
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        next(sync_driver.stream_arrow_batches("SELECT 1"))
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        sync_driver.load_from_arrow("items", [{"id": 1}])

    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        async_driver.cursor()
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await async_driver.execute_many("SELECT ?", [(1,)])
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await async_driver.select_to_arrow("SELECT 1")
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await async_driver.stream_arrow_batches("SELECT 1").__anext__()
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await async_driver.load_from_arrow("items", [{"id": 1}])

    bad_float_cfg = DuckDBConfig(pool_max_size=cast("Any", 0.5))
    with pytest.raises(InterfaceError, match="pool_max_size"):
        SyncDuckDBDriver(bad_float_cfg)
    with pytest.raises(InterfaceError, match="pool_max_size"):
        AsyncDuckDBDriver(bad_float_cfg)


async def test_async_duckdb_dynamic_secret_propagates_improper_configuration_error() -> None:
    """Optional dynamic secrets re-raise ImproperConfigurationError in AsyncDuckDBDriver, matching sync parity."""

    def _misconfigured_provider() -> dict[str, Any]:
        msg = "invalid secret provider config"
        raise ImproperConfigurationError(msg)

    def _transient_provider() -> dict[str, Any]:
        msg = "transient provider failure"
        raise RuntimeError(msg)

    bad_cfg = DuckDBConfig(
        threads=1,
        pool_max_size=1,
        secrets=(
            DuckDBSecretConfig(
                name="opt_misconfigured",
                secret_type="http",
                required=False,
                value_provider=_misconfigured_provider,
            ),
        ),
    )
    with pytest.raises(ImproperConfigurationError, match="invalid secret provider config"):
        SyncDuckDBDriver(bad_cfg)

    async_driver = AsyncDuckDBDriver(bad_cfg)
    with pytest.raises(ImproperConfigurationError, match="invalid secret provider config"):
        await async_driver.connect()
    assert async_driver.closed is True

    optional_transient_cfg = DuckDBConfig(
        threads=1,
        pool_max_size=1,
        secrets=(
            DuckDBSecretConfig(
                name="opt_transient",
                secret_type="http",
                required=False,
                value_provider=_transient_provider,
            ),
        ),
    )
    tolerant_driver = AsyncDuckDBDriver(optional_transient_cfg)
    try:
        await tolerant_driver.connect()
        assert await tolerant_driver.select_value("SELECT 1") == 1
    finally:
        await tolerant_driver.close()


def test_duckdb_secret_config_sql_builder() -> None:
    """DuckDBSecretConfig renders cloud-agnostic CREATE OR REPLACE TEMPORARY SECRET statements with escaped literals."""
    cfg = GCSConfig(bucket="lakehouse", access_token="mock-adc-bearer-token")
    token = cfg.resolve_adc_token()
    assert token == "mock-adc-bearer-token"

    sql = DuckDBSecretConfig(
        name="gcs_lake",
        secret_type="gcs",
        value={"bearer_token": token},
    ).to_create_secret_sql()
    assert sql == "CREATE OR REPLACE TEMPORARY SECRET gcs_lake (TYPE gcs, BEARER_TOKEN 'mock-adc-bearer-token')"

    scoped_sql = DuckDBSecretConfig(
        name="gcs_lake",
        secret_type="gcs",
        value={"bearer_token": token},
        scope="gs://lakehouse/curated",
    ).to_create_secret_sql()
    assert (
        scoped_sql
        == "CREATE OR REPLACE TEMPORARY SECRET gcs_lake (TYPE gcs, BEARER_TOKEN 'mock-adc-bearer-token', SCOPE 'gs://lakehouse/curated')"
    )

    multi_scoped_sql = DuckDBSecretConfig(
        name="gcs_lake",
        secret_type="gcs",
        value={"bearer_token": token},
        scope=("gs://lakehouse/raw", "gcs://lakehouse/raw"),
    ).to_create_secret_sql()
    assert (
        multi_scoped_sql
        == "CREATE OR REPLACE TEMPORARY SECRET gcs_lake (TYPE gcs, BEARER_TOKEN 'mock-adc-bearer-token', SCOPE ['gs://lakehouse/raw', 'gcs://lakehouse/raw'])"
    )

    with pytest.raises(InterfaceError, match="Invalid SQL identifier"):
        DuckDBSecretConfig(
            name="bad-name;DROP TABLE x",
            secret_type="gcs",
            value={"bearer_token": token},
        ).to_create_secret_sql()


@pytest.mark.parametrize(
    "token_val",
    ["", "   "],
    ids=["empty-token", "blank-token"],
)
def test_duckdb_secret_config_rejects_blank_sensitive_values(token_val: str) -> None:
    """Blank credential strings fail loudly instead of emitting a broken DuckDB secret."""
    with pytest.raises(ImproperConfigurationError, match="must not be empty"):
        DuckDBSecretConfig(
            name="my_secret",
            secret_type="gcs",
            value={"bearer_token": token_val},
        ).to_create_secret_sql()


@pytest.mark.parametrize(
    ("token", "expected_literal"),
    [("tok'en", "'tok''en'"), ("''", "''''''"), ("mock-oauth-token.a-b_c/d+e=", "'mock-oauth-token.a-b_c/d+e='")],
    ids=["embedded-quote", "only-quotes", "oauth-charset"],
)
def test_duckdb_secret_config_escapes_quotes(token: str, expected_literal: str) -> None:
    """Single quotes inside secret values are doubled so the literal cannot terminate early."""
    sql = DuckDBSecretConfig(
        name="gcs_lake",
        secret_type="gcs",
        value={"bearer_token": token},
    ).to_create_secret_sql()
    assert sql == f"CREATE OR REPLACE TEMPORARY SECRET gcs_lake (TYPE gcs, BEARER_TOKEN {expected_literal})"


@pytest.mark.parametrize("token", ["tok\x00en", "tok\ren", "tok\nen"], ids=["nul", "cr", "lf"])
def test_duckdb_secret_config_rejects_control_characters(token: str) -> None:
    """Secret values carrying NUL, CR, or LF characters are rejected before any SQL is rendered."""
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(
            name="gcs_lake",
            secret_type="gcs",
            value={"bearer_token": token},
        ).to_create_secret_sql()


@pytest.mark.skipif(native_duckdb is None, reason="vertebra.db.adapters.duckdb._native is not installed")
def test_duckdb_secret_config_executes_against_duckdb() -> None:
    """Rendered cloud-agnostic secrets execute cleanly against vertebra.db.adapters.duckdb._native."""
    assert native_duckdb is not None
    client = native_duckdb.SyncDuckDBClient(":memory:", max_connections=1)
    try:
        ddl = DuckDBSecretConfig(
            name="http_lake",
            secret_type="http",
            value={"bearer_token": "tok'en"},
        ).to_create_secret_sql()
        client.execute(ddl)
        cur = client.cursor()
        cur.execute("SELECT name, type FROM duckdb_secrets() WHERE name = 'http_lake'")
        row = cur.fetchone()
        assert row is not None
        assert cur.description is not None
        secret = {col[0]: val for col, val in zip(cur.description, row, strict=True)}
        assert secret == {"name": "http_lake", "type": "http"}
    finally:
        client.close()


def test_memory_bootstrap_avoids_optional_extensions() -> None:
    assert duckdb_bootstrap_statements() == ["SET memory_limit = '2048MB'", "SET threads = 4"]
    assert DuckDBConfig().bootstrap_statements() == ["SET memory_limit = '512MB'", "SET threads = 4"]


@pytest.mark.parametrize(
    ("setting", "sql"),
    [
        ("parquet_metadata_cache", "SET parquet_metadata_cache = true"),
        ("httpfs_connection_caching", "SET http_keep_alive = true"),
        ("enable_http_metadata_cache", "SET enable_http_metadata_cache = true"),
    ],
)
def test_cache_options_are_independent(setting: str, sql: str) -> None:
    options: dict[str, Any] = {setting: True}
    assert duckdb_bootstrap_statements(**options)[2:] == [sql]
    assert DuckDBConfig(**options).bootstrap_statements()[2:] == [sql]


@pytest.mark.parametrize("client_cls", [SyncDuckDBClient, AsyncDuckDBClient])
def test_native_duckdb_client_statement_cache_size_default(
    client_cls: type[SyncDuckDBClient] | type[AsyncDuckDBClient],
) -> None:
    """Each pooled connection caches up to 256 prepared statements by default."""
    client = client_cls(":memory:", max_connections=1)
    assert client.statement_cache_size == 256


@pytest.mark.parametrize("size", [0, 1, 64])
def test_native_duckdb_client_statement_cache_size_explicit(size: int) -> None:
    """A zero-sized cache still supports repeated parameterized statements."""
    with SyncDuckDBClient(":memory:", max_connections=1, statement_cache_size=size) as client:
        assert client.statement_cache_size == size
        for _ in range(3):
            assert client.fetch_value("SELECT ?::INTEGER", (7,)) == 7


@pytest.mark.parametrize(("configured", "expected"), [(64, 64), (0, 0), (-5, 0)])
def test_duckdb_driver_forwards_statement_cache_size(configured: int, expected: int) -> None:
    """The driver clamps negative configuration values before calling the native constructor."""
    driver = SyncDuckDBDriver(DuckDBConfig(statement_cache_size=configured, threads=1, pool_max_size=1))
    try:
        assert driver._native_client_kwargs(())["statement_cache_size"] == expected
    finally:
        driver.close()


def test_native_duckdb_client_rejects_negative_statement_cache_size() -> None:
    """Direct native callers must pass an unsigned capacity."""
    with pytest.raises(OverflowError):
        SyncDuckDBClient(":memory:", statement_cache_size=-1)


def test_duckdb_config_pool_defaults() -> None:
    """`DuckDBConfig` defaults to `pool_min_size=1`, `pool_max_size=10`, and `pool_recycle_seconds=None`."""
    cfg = DuckDBConfig()
    assert cfg.pool_min_size == 1
    assert cfg.pool_max_size == 10
    assert cfg.pool_recycle_seconds is None


@pytest.mark.parametrize(
    "driver_cls",
    [SyncDuckDBDriver, AsyncDuckDBDriver],
    ids=["sync_driver", "async_driver"],
)
async def test_duckdb_driver_forwards_pool_min_max_and_recycle_to_native_client(
    driver_cls: type[SyncDuckDBDriver] | type[AsyncDuckDBDriver],
) -> None:
    """Sync and async DuckDB drivers open lazily and forward min/max connections and recycle age."""
    driver = driver_cls(
        DuckDBConfig(
            database=":memory:",
            threads=1,
            pool_min_size=2,
            pool_max_size=5,
            pool_recycle_seconds=45,
        )
    )
    try:
        assert driver._client is not None
        assert driver._client.open_connections == 1
        assert driver._client.min_connections == 2
        assert driver._client.max_connections == 5
        assert driver._client.pool_recycle_seconds == 45
    finally:
        if isinstance(driver, AsyncDuckDBDriver):
            await driver.close()
        else:
            driver.close()


@pytest.mark.parametrize(
    ("bad_kwargs", "match_pattern"),
    [
        ({"pool_max_size": True}, "pool_max_size"),
        ({"pool_min_size": 0, "pool_max_size": 10}, "pool_min_size"),
        ({"pool_min_size": -1, "pool_max_size": 10}, "pool_min_size"),
        ({"pool_min_size": True, "pool_max_size": 10}, "pool_min_size"),
        ({"pool_min_size": 11, "pool_max_size": 10}, "pool_min_size"),
        ({"pool_recycle_seconds": 0}, "pool_recycle_seconds"),
        ({"pool_recycle_seconds": -1}, "pool_recycle_seconds"),
        ({"pool_recycle_seconds": True}, "pool_recycle_seconds"),
        ({"pool_recycle_seconds": 1.5}, "pool_recycle_seconds"),
        ({"pool_recycle_seconds": "10"}, "pool_recycle_seconds"),
    ],
    ids=[
        "bool_pool_max",
        "zero_pool_min",
        "negative_pool_min",
        "bool_pool_min",
        "min_exceeds_max",
        "zero_recycle",
        "negative_recycle",
        "bool_recycle",
        "float_recycle",
        "str_recycle",
    ],
)
def test_duckdb_driver_rejects_invalid_pool_sizing_and_recycle(
    bad_kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """`_DuckDBDriverBase._resolve_duckdb_config` rejects invalid pool bounds and recycle seconds with `InterfaceError`."""
    cfg = DuckDBConfig(**bad_kwargs)
    with pytest.raises(InterfaceError, match=match_pattern):
        SyncDuckDBDriver(cfg)
    with pytest.raises(InterfaceError, match=match_pattern):
        AsyncDuckDBDriver(cfg)


@pytest.mark.parametrize(
    ("connection_config", "expected_min", "expected_max", "expected_recycle"),
    [
        (
            {"database": ":memory:", "pool_min_size": 2, "pool_max_size": 4, "pool_recycle_seconds": 60},
            2,
            4,
            60,
        ),
        (
            {"dsn": "duckdb:///:memory:", "pool_min_size": 3, "pool_max_size": 6, "pool_recycle_seconds": 90},
            3,
            6,
            90,
        ),
        (
            {"database": ":memory:"},
            1,
            10,
            None,
        ),
    ],
    ids=["explicit_database", "dsn_override", "defaults"],
)
def test_duckdb_sqlspec_build_connection_config_forwards_pool_recycle_seconds(
    connection_config: dict[str, Any],
    expected_min: int,
    expected_max: int,
    expected_recycle: int | None,
) -> None:
    """SQLSpec `build_connection_config` preserves `pool_min_size`, `pool_max_size`, and `pool_recycle_seconds`."""
    cfg = build_connection_config(connection_config=connection_config)
    assert cfg.pool_min_size == expected_min
    assert cfg.pool_max_size == expected_max
    assert cfg.pool_recycle_seconds == expected_recycle
    assert "pool_recycle_seconds" not in cfg.config
