"""Unit tests for DuckDB sync and async drivers, dynamic secret rotation, Arrow streams, and dispatch."""

import asyncio
import datetime
import decimal
import logging
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import msgspec
import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pytest

import vertebra._vertebra as native_core_mod
import vertebra.db.adapters.duckdb._native as native_duckdb_mod
import vertebra.db.adapters.duckdb.driver as duckdb_async_mod
import vertebra.db.adapters.duckdb.driver as duckdb_base_mod
from tests._support import settle
from tests._support.broker import MockBroker
from tests._support.sql import CountingClient
from vertebra._vertebra import SerializationFailure
from vertebra.db import (
    ArrowCursor,
    DatabaseError,
    InterfaceError,
    NotFoundError,
    ProgrammingError,
)
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    AsyncDuckDBQueueStore,
    DuckDBConfig,
    DuckDBSecretConfig,
    SyncDuckDBDriver,
    SyncDuckDBQueueStore,
    duckdb_bootstrap_statements,
)
from vertebra.db.adapters.duckdb._native import AsyncDuckDBClient, SyncDuckDBClient
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)
from vertebra.typing import (
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import decode_json, decode_msgpack


def _duckdb_cfg(**kwargs: Any) -> DuckDBConfig:
    """Build a single-threaded, single-connection DuckDBConfig for isolated unit tests."""
    kwargs.setdefault("threads", 1)
    kwargs.setdefault("pool_max_size", 1)
    return DuckDBConfig(**kwargs)


def _sync_duckdb_driver(config: DuckDBConfig | None = None, **kwargs: Any) -> SyncDuckDBDriver:
    """Build a single-threaded SyncDuckDBDriver for fast isolated unit tests."""
    return SyncDuckDBDriver(config if config is not None else _duckdb_cfg(), **kwargs)


def _async_duckdb_driver(config: DuckDBConfig | None = None, **kwargs: Any) -> AsyncDuckDBDriver:
    """Build a single-threaded AsyncDuckDBDriver for fast isolated unit tests."""
    return AsyncDuckDBDriver(config if config is not None else _duckdb_cfg(), **kwargs)


def _sync_duckdb_client(database: str = ":memory:", **kwargs: Any) -> SyncDuckDBClient:
    """Build a single-threaded SyncDuckDBClient for fast isolated unit tests."""
    kwargs.setdefault("threads", 1)
    kwargs.setdefault("max_connections", 1)
    return SyncDuckDBClient(database, **kwargs)


def _async_duckdb_client(database: str = ":memory:", **kwargs: Any) -> AsyncDuckDBClient:
    """Build a single-threaded AsyncDuckDBClient for fast isolated unit tests."""
    kwargs.setdefault("threads", 1)
    kwargs.setdefault("max_connections", 1)
    return AsyncDuckDBClient(database, **kwargs)


@pytest.fixture(scope="module")
def _shared_sync_duckdb() -> Iterator[SyncDuckDBDriver]:
    """Share one single-threaded in-memory SyncDuckDBDriver across stateless SELECT tests."""
    driver = _sync_duckdb_driver()
    try:
        yield driver
    finally:
        driver.close()


@pytest.fixture(scope="module")
def _shared_sync_client() -> Iterator[SyncDuckDBClient]:
    """Share one single-threaded in-memory SyncDuckDBClient across fault-injecting sync tests."""
    with _sync_duckdb_client(":memory:") as client:
        yield client


async def test_duckdb_lossless_column_metadata_on_empty_result_sets() -> None:
    """`execute_with_description` and cursors preserve column names even when `0` rows match."""
    sync_driver = _sync_duckdb_driver()
    async_driver = _async_duckdb_driver()
    try:
        sync_driver.execute("CREATE TABLE empty_meta (id BIGINT, label VARCHAR, score DOUBLE)")
        rows, cols = sync_driver.execute_with_description(
            "SELECT id, label, score FROM empty_meta WHERE id > ?",
            (100,),
        )
        assert rows == []
        assert cols == ("id", "label", "score")
        assert sync_driver.execute_tuples("SELECT id, label FROM empty_meta") == []

        cur = sync_driver.cursor()
        try:
            cur.execute("SELECT id, label FROM empty_meta")
            assert cur.fetchall() == []
            assert cur.description is not None
            assert tuple(col[0] for col in cur.description) == ("id", "label")
        finally:
            cur.close()

        await async_driver.execute("CREATE TABLE empty_meta (id BIGINT, label VARCHAR, score DOUBLE)")
        arows, acols = await async_driver.execute_with_description(
            "SELECT id, label, score FROM empty_meta WHERE id > ?",
            (100,),
        )
        assert arows == []
        assert acols == ("id", "label", "score")
        assert await async_driver.execute_tuples("SELECT id, label FROM empty_meta") == []

        acur = async_driver.cursor()
        try:
            await acur.execute("SELECT id, label FROM empty_meta")
            assert await acur.fetchall() == []
            assert acur.description is not None
            assert tuple(col[0] for col in acur.description) == ("id", "label")
        finally:
            await acur.close()
    finally:
        sync_driver.close()
        await async_driver.close()


async def test_duckdb_arrow_c_stream_ipc_bytes_and_dynamic_secret_provider_rotation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`select_to_arrow` exposes `__arrow_c_stream__`, `load_from_arrow` accepts raw IPC bytes, and `value_provider` rotates secrets."""
    token_state = {"generation": 1}

    class _RotatingBearerProvider:
        @property
        def generation(self) -> int:
            return token_state["generation"]

        def __call__(self) -> dict[str, Any]:
            return {"bearer_token": f"bearer-tok-{self.generation}"}

    provider = _RotatingBearerProvider()
    secret = DuckDBSecretConfig(
        name="vtb_http_secret",
        secret_type="http",
        value_provider=provider,
        scope="https://datasets.example.com/",
    )
    sync_driver = _sync_duckdb_driver(_duckdb_cfg(secrets=(secret,)))
    try:
        sync_driver.execute("CREATE TABLE arrow_items (id BIGINT, name VARCHAR)")
        table = pa.Table.from_pydict({"id": [1, 2, 3], "name": ["a", "b", "c"]})
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        raw_ipc = sink.getvalue().to_pybytes()

        inserted = sync_driver.load_from_arrow("arrow_items", raw_ipc)
        assert inserted == 3

        with sync_driver.select_to_arrow(
            "SELECT id, name FROM arrow_items ORDER BY id",
            threshold_rows=1,
        ) as cursor:
            assert isinstance(cursor, ArrowCursor)
            assert cursor.used_shm is True
            assert hasattr(cursor, "__arrow_c_stream__")
            imported = pa.Table.from_batches(pa.RecordBatchReader._import_from_c_capsule(cursor.__arrow_c_stream__()))
            assert imported.to_pylist() == [
                {"id": 1, "name": "a"},
                {"id": 2, "name": "b"},
                {"id": 3, "name": "c"},
            ]

        with sync_driver.select_to_arrow(
            "SELECT id, name FROM arrow_items ORDER BY id",
            threshold_rows=512,
        ) as inline_cursor:
            assert isinstance(inline_cursor, ArrowCursor)
            assert inline_cursor.used_shm is False
            assert inline_cursor.to_pylist() == [
                {"id": 1, "name": "a"},
                {"id": 2, "name": "b"},
                {"id": 3, "name": "c"},
            ]

        visible = sync_driver.select_one_or_none(
            "SELECT name, type, scope FROM duckdb_secrets() WHERE name = 'vtb_http_secret'"
        )
        assert visible is not None
        assert visible["name"] == "vtb_http_secret"
        assert visible["type"] == "http"
        assert visible["scope"] == ["https://datasets.example.com/"]

        token_state["generation"] = 2
        sync_driver.select("SELECT 1 AS ok")
        assert sync_driver._secret_generations["vtb_http_secret"] == 2
        sync_driver.refresh_secrets(force=False)
        assert sync_driver._secret_generations["vtb_http_secret"] == 2
    finally:
        sync_driver.close()

    async_calls = 0

    async def _async_secret_provider() -> dict[str, Any]:
        nonlocal async_calls
        async_calls += 1
        return {"bearer_token": f"async-tok-{async_calls}"}

    async_secret = DuckDBSecretConfig(
        name="vtb_async_http_secret",
        secret_type="http",
        value_provider=_async_secret_provider,
        refresh_interval_seconds=0.001,
    )
    fake_clock = {"now": 100.0}
    monkeypatch.setattr(duckdb_async_mod, "time", SimpleNamespace(monotonic=lambda: fake_clock["now"]))
    async_driver = _async_duckdb_driver(_duckdb_cfg(secrets=(async_secret,)))
    try:
        await async_driver.select("SELECT 1 AS ok")
        assert async_calls == 1
        fake_clock["now"] += 0.005
        await async_driver.select("SELECT 2 AS ok")
        assert async_calls == 2
        await async_driver.refresh_secrets(force=False)
        assert async_calls == 2
    finally:
        await async_driver.close()


class _FaultInjectingSyncCursor:
    """Real SyncDuckDBCursor proxy raising the owning client's injected error on `execute`."""

    def __init__(self, owner: "_FaultInjectingSyncClient", inner: Any) -> None:
        self._owner = owner
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def execute(self, sql: str, params: Any = None) -> Any:
        if self._owner._query_error is not None:
            raise self._owner._query_error
        self._inner.execute(sql, params)
        return self


class _FaultInjectingSyncClient:
    """Real SyncDuckDBClient proxy injecting an HTTP error on data queries while tracking close()."""

    def __init__(
        self,
        inner: SyncDuckDBClient,
        query_error: Exception | None = None,
        *,
        close_inner: bool = True,
    ) -> None:
        self._inner = inner
        self._query_error = query_error
        self._close_inner = close_inner
        self.close_calls = 0

    def __getattr__(self, name: str) -> Any:
        method = getattr(self._inner, name)
        if not name.startswith("fetch_") and name not in {"execute_dml", "execute_many"}:
            return method

        def query(*args: Any, **kwargs: Any) -> Any:
            if self._query_error is not None:
                raise self._query_error
            return method(*args, **kwargs)

        return query

    def execute(self, sql: str, params: Any = None) -> int:
        if self._query_error is not None and "CREATE" not in sql.upper():
            raise self._query_error
        return int(self._inner.execute(sql, params))

    def cursor(self, *, lazy_begin: bool = False) -> _FaultInjectingSyncCursor:
        return _FaultInjectingSyncCursor(self, self._inner.cursor(lazy_begin=lazy_begin))

    def close(self) -> None:
        self.close_calls += 1
        if self._close_inner:
            self._inner.close()


class _FaultInjectingAsyncCursor:
    """Real AsyncDuckDBCursor proxy raising the owning client's injected error on `execute`."""

    def __init__(self, owner: "_FaultInjectingAsyncClient", inner: Any) -> None:
        self._owner = owner
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, sql: str, params: Any = None) -> Any:
        if self._owner._query_error is not None:
            raise self._owner._query_error
        await self._inner.execute(sql, params)
        return self


class _FaultInjectingAsyncClient:
    """Real AsyncDuckDBClient proxy injecting an HTTP error on data queries while tracking close()."""

    def __init__(self, inner: AsyncDuckDBClient, query_error: Exception | None = None) -> None:
        self._inner = inner
        self._query_error = query_error
        self.close_calls = 0

    def __getattr__(self, name: str) -> Any:
        method = getattr(self._inner, name)
        if not name.startswith("fetch_") and name not in {"execute_dml", "execute_many"}:
            return method

        async def query(*args: Any, **kwargs: Any) -> Any:
            if self._query_error is not None:
                raise self._query_error
            return await method(*args, **kwargs)

        return query

    async def execute(self, sql: str, params: Any = None) -> int:
        if self._query_error is not None and "CREATE" not in sql.upper():
            raise self._query_error
        return int(await self._inner.execute(sql, params))

    def cursor(self, *, lazy_begin: bool = False) -> _FaultInjectingAsyncCursor:
        return _FaultInjectingAsyncCursor(self, self._inner.cursor(lazy_begin=lazy_begin))

    async def close(self) -> None:
        self.close_calls += 1
        await self._inner.close()


class _RecordingSecretProvider:
    """Minimal stateful dynamic secret provider advancing generation lazily on fetch after invalidation."""

    def __init__(self) -> None:
        self.generation = 0
        self.invalidated: list[int] = []
        self.calls = 0
        self._stale = True

    def invalidate(self, failed_generation: int) -> None:
        self.invalidated.append(failed_generation)
        if self.generation == failed_generation:
            self._stale = True

    def __call__(self) -> dict[str, str]:
        self.calls += 1
        if self._stale:
            self.generation += 1
            self._stale = False
        return {"bearer_token": f"tok-gen-{self.generation}"}


@pytest.mark.parametrize(
    ("error_message", "expected_invalidation"),
    [
        ("HTTP Error: unable to connect (HTTP 401)", True),
        ("HTTP Error: forbidden (HTTP 403)", True),
        ("HTTP Error: not found (HTTP 404)", False),
        ("Parser Error: syntax error at or near 'FROM'", False),
    ],
)
async def test_duckdb_driver_invalidates_only_401_and_403_errors_and_rotates_next_query(
    error_message: str,
    expected_invalidation: bool,
    _shared_sync_client: SyncDuckDBClient,
) -> None:
    """Verify sync and async drivers invalidate tracked secret generations only on HTTP 401/403 errors."""
    sync_provider = _RecordingSecretProvider()
    plain_calls = 0

    def plain_callable() -> dict[str, str]:
        nonlocal plain_calls
        plain_calls += 1
        return {"bearer_token": "plain-tok"}

    sync_secrets = (
        DuckDBSecretConfig(name="s_tracked", secret_type="http", value_provider=sync_provider),
        DuckDBSecretConfig(name="s_plain", secret_type="http", value_provider=plain_callable),
    )
    sync_proxy = _FaultInjectingSyncClient(
        _shared_sync_client,
        query_error=RuntimeError(error_message),
        close_inner=False,
    )
    sync_driver = SyncDuckDBDriver(_duckdb_cfg(secrets=sync_secrets), _client=cast("SyncDuckDBClient", sync_proxy))
    try:
        assert sync_provider.calls == 1
        assert plain_calls == 1
        with pytest.raises(RuntimeError, match="Error"):
            sync_driver.select("SELECT * FROM 'https://example.invalid/data.parquet'")
        if expected_invalidation:
            assert sync_provider.invalidated == [1]
        else:
            assert sync_provider.invalidated == []
        assert sync_provider.calls == (2 if expected_invalidation else 1)
        assert plain_calls == (2 if expected_invalidation else 1)
        assert sync_provider.generation == (2 if expected_invalidation else 1)

        sync_proxy._query_error = None
        assert sync_driver.select("SELECT 42 AS answer") == [{"answer": 42}]
        assert sync_provider.calls == (2 if expected_invalidation else 1)
        assert sync_provider.generation == (2 if expected_invalidation else 1)
    finally:
        sync_driver.close()

    async_provider = _RecordingSecretProvider()
    async_secrets = (DuckDBSecretConfig(name="a_tracked", secret_type="http", value_provider=async_provider),)
    async_proxy = _FaultInjectingAsyncClient(_async_duckdb_client(":memory:"), query_error=RuntimeError(error_message))
    async_driver = AsyncDuckDBDriver(_duckdb_cfg(secrets=async_secrets), _client=cast("AsyncDuckDBClient", async_proxy))
    try:
        with pytest.raises(RuntimeError, match="Error"):
            await async_driver.select("SELECT * FROM 'https://example.invalid/data.parquet'")
        if expected_invalidation:
            assert async_provider.invalidated == [1]
        else:
            assert async_provider.invalidated == []
        assert async_provider.calls == (2 if expected_invalidation else 1)
        assert async_provider.generation == (2 if expected_invalidation else 1)

        async_proxy._query_error = None
        assert await async_driver.select("SELECT 7 AS answer") == [{"answer": 7}]
        assert async_provider.calls == (2 if expected_invalidation else 1)
        assert async_provider.generation == (2 if expected_invalidation else 1)
    finally:
        await async_driver.close()


async def test_duckdb_driver_refreshes_plain_callable_secret_without_generation_on_401() -> None:
    """Verify HTTP 401 triggers forced refresh even when the sole dynamic provider has no generation attribute."""
    sync_calls = 0

    def plain_sync_provider() -> dict[str, str]:
        nonlocal sync_calls
        sync_calls += 1
        return {"bearer_token": f"sync-tok-{sync_calls}"}

    sync_proxy = _FaultInjectingSyncClient(
        _sync_duckdb_client(":memory:"), query_error=RuntimeError("HTTP Error: unauthorized (HTTP 401)")
    )
    sync_driver = SyncDuckDBDriver(
        _duckdb_cfg(
            secrets=(DuckDBSecretConfig(name="plain_only", secret_type="http", value_provider=plain_sync_provider),)
        ),
        _client=cast("SyncDuckDBClient", sync_proxy),
    )
    try:
        assert sync_calls == 1
        with pytest.raises(RuntimeError, match="HTTP 401"):
            sync_driver.select("SELECT 1")
        assert sync_calls == 2
    finally:
        sync_driver.close()

    async_calls = 0

    def plain_async_provider() -> dict[str, str]:
        nonlocal async_calls
        async_calls += 1
        return {"bearer_token": f"async-tok-{async_calls}"}

    async_proxy = _FaultInjectingAsyncClient(
        _async_duckdb_client(":memory:"), query_error=RuntimeError("HTTP Error: forbidden (HTTP 403)")
    )
    async_driver = AsyncDuckDBDriver(
        _duckdb_cfg(
            secrets=(DuckDBSecretConfig(name="plain_async", secret_type="http", value_provider=plain_async_provider),)
        ),
        _client=cast("AsyncDuckDBClient", async_proxy),
    )
    try:
        with pytest.raises(RuntimeError, match="HTTP 403"):
            await async_driver.select("SELECT 1")
        assert async_calls == 2
    finally:
        await async_driver.close()


async def test_duckdb_driver_closes_client_when_initial_required_secret_refresh_fails() -> None:
    """Verify failed initial required=True secret refresh closes and clears _client across sync and async drivers."""

    def failing_provider() -> dict[str, str]:
        raise RuntimeError("vault unavailable")

    cfg = _duckdb_cfg(
        secrets=(DuckDBSecretConfig(name="broken_secret", secret_type="http", value_provider=failing_provider),)
    )
    sync_proxy = _FaultInjectingSyncClient(_sync_duckdb_client(":memory:"))
    with pytest.raises(RuntimeError, match="vault unavailable"):
        SyncDuckDBDriver(cfg, _client=cast("SyncDuckDBClient", sync_proxy))
    assert sync_proxy.close_calls == 1

    async_proxy = _FaultInjectingAsyncClient(_async_duckdb_client(":memory:"))
    async_driver = AsyncDuckDBDriver(cfg, _client=cast("AsyncDuckDBClient", async_proxy))
    with pytest.raises(RuntimeError, match="vault unavailable"):
        await async_driver.select("SELECT 1 AS ok")
    assert async_proxy.close_calls == 1
    assert async_driver._client is None
    await async_driver.close()
    assert async_proxy.close_calls == 1

    tx_proxy = _FaultInjectingAsyncClient(_async_duckdb_client(":memory:"))
    tx_driver = AsyncDuckDBDriver(cfg, _client=cast("AsyncDuckDBClient", tx_proxy))
    with pytest.raises(RuntimeError, match="vault unavailable"):
        async with tx_driver.transaction():
            await tx_driver.select("SELECT 1 AS ok")
    assert tx_proxy.close_calls == 1
    assert tx_driver._client is None


def test_duckdb_sync_driver_returns_native_cursor_and_drops_python_cursor() -> None:
    """`SyncDuckDBDriver.cursor()` hands out the native cursor."""
    sync_driver = _sync_duckdb_driver()
    try:
        cursor = sync_driver.cursor()
        try:
            assert type(cursor).__name__ == "SyncDuckDBCursor"
            assert isinstance(cursor, native_duckdb_mod.SyncDuckDBCursor)
            assert cursor.execute("SELECT 7 AS n").fetchall() == [(7,)]
        finally:
            cursor.close()
    finally:
        sync_driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_driver_queries_bypass_broker_leases_and_plans(mode: Literal["sync", "async"]) -> None:
    """Queries through a broker-configured driver acquire no lease and register no statement plan."""
    driver_cls: Any = {"sync": SyncDuckDBDriver, "async": AsyncDuckDBDriver}[mode]
    broker = native_core_mod.LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    driver = driver_cls(_duckdb_cfg(), broker=broker)
    try:
        assert await settle(mode, driver.execute("CREATE TABLE nolease_items (id BIGINT, name VARCHAR)")) == 0
        assert await settle(mode, driver.execute("INSERT INTO nolease_items VALUES (?, ?)", (1, "a"))) == 1
        assert (
            await settle(mode, driver.execute_many("INSERT INTO nolease_items VALUES (?, ?)", [(2, "b"), (3, "c")]))
            == 2
        )
        assert await settle(mode, driver.select("SELECT id, name FROM nolease_items ORDER BY id")) == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
            {"id": 3, "name": "c"},
        ]
        assert await settle(mode, driver.execute_tuples("SELECT count(*) FROM nolease_items")) == [(3,)]
        assert broker.stats().total_acquired == 0
        statement_cache = broker.statement_cache()
        assert statement_cache is not None
        assert statement_cache.stats().inserts == 0
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_driver_checks_dynamic_secrets_once_at_open(mode: Literal["sync", "async"]) -> None:
    """The dynamic secret provider runs at open and never on the query success path."""
    driver_cls: Any = {"sync": SyncDuckDBDriver, "async": AsyncDuckDBDriver}[mode]
    provider = _RecordingSecretProvider()
    secret = DuckDBSecretConfig(name=f"{mode}_once", secret_type="http", value_provider=provider)
    driver = driver_cls(_duckdb_cfg(secrets=(secret,)))
    try:
        await settle(mode, driver.connect())
        assert provider.calls == 1
        for index in range(10):
            assert await settle(mode, driver.select("SELECT ? AS n", (index,))) == [{"n": index}]
        assert provider.calls == 1
        assert provider.invalidated == []
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("action", "expected_error"),
    [
        ("select", ProgrammingError),
        ("execute", ProgrammingError),
        ("execute_many", ProgrammingError),
        ("execute_tuples", ProgrammingError),
    ],
)
async def test_duckdb_driver_other_errors_do_not_refresh_secrets(
    mode: Literal["sync", "async"],
    action: str,
    expected_error: type[Exception],
) -> None:
    """A syntax error raises the mapped database error without touching the secret provider."""
    driver_cls: Any = {"sync": SyncDuckDBDriver, "async": AsyncDuckDBDriver}[mode]
    provider = _RecordingSecretProvider()
    secret = DuckDBSecretConfig(name=f"{mode}_quiet", secret_type="http", value_provider=provider)
    driver = driver_cls(_duckdb_cfg(secrets=(secret,)))
    try:
        await settle(mode, driver.connect())
        with pytest.raises(expected_error) as excinfo:
            if action == "execute_many":
                await settle(mode, driver.execute_many("SELEC 1 FROM", [(1,)]))
            else:
                await settle(mode, getattr(driver, action)("SELEC 1 FROM"))
        assert isinstance(excinfo.value, DatabaseError)
        assert hasattr(excinfo.value, "sqlstate")
        assert hasattr(excinfo.value, "vendor_code")
        assert excinfo.value.is_transient is False
        assert provider.calls == 1
        assert provider.invalidated == []
        assert await settle(mode, driver.select("SELECT 1 AS ok")) == [{"ok": 1}]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("provider_fails_on_refresh", "expected_calls", "expected_notes"),
    [
        (False, 2, []),
        (True, 2, ["DuckDB secret refresh after credential rejection failed: vault unavailable"]),
    ],
    ids=["refresh_succeeds", "refresh_fails"],
)
async def test_duckdb_driver_credential_rejection_refreshes_and_reraises_original_error(
    mode: Literal["sync", "async"],
    provider_fails_on_refresh: bool,
    expected_calls: int,
    expected_notes: list[str],
    _shared_sync_client: SyncDuckDBClient,
) -> None:
    """An HTTP credential rejection invalidates and refreshes once, re-raising the original error."""
    recorder = _RecordingSecretProvider()
    fail_state = {"armed": False}

    class _ProviderBase:
        @property
        def generation(self) -> int:
            return recorder.generation

        def invalidate(self, failed_generation: int) -> None:
            recorder.invalidate(failed_generation)

        def _fetch(self) -> dict[str, str]:
            if fail_state["armed"]:
                recorder.calls += 1
                msg = "vault unavailable"
                raise RuntimeError(msg)
            return recorder()

    class _SyncProvider(_ProviderBase):
        def __call__(self) -> dict[str, str]:
            return self._fetch()

    class _AsyncProvider(_ProviderBase):
        async def __call__(self) -> dict[str, str]:
            return self._fetch()

    provider_cls: Any = {"sync": _SyncProvider, "async": _AsyncProvider}[mode]
    proxy_cls: Any = {"sync": _FaultInjectingSyncClient, "async": _FaultInjectingAsyncClient}[mode]
    driver_cls: Any = {"sync": SyncDuckDBDriver, "async": AsyncDuckDBDriver}[mode]
    rejection_msg = {
        "sync": "HTTP Error: forbidden (HTTP 403)",
        "async": "HTTP Error: unable to connect (HTTP 401)",
    }[mode]

    secret = DuckDBSecretConfig(name=f"{mode}_reject", secret_type="http", value_provider=provider_cls())
    rejection = RuntimeError(rejection_msg)
    proxy = (
        proxy_cls(_shared_sync_client, query_error=rejection, close_inner=False)
        if mode == "sync"
        else proxy_cls(_async_duckdb_client(":memory:"), query_error=rejection)
    )
    driver = driver_cls(_duckdb_cfg(secrets=(secret,)), _client=proxy)
    try:
        await settle(mode, driver.connect())
        assert recorder.calls == 1
        fail_state["armed"] = provider_fails_on_refresh
        with pytest.raises(RuntimeError) as excinfo:
            await settle(mode, driver.select("SELECT * FROM 'https://example.invalid/data.parquet'"))
        assert excinfo.value is rejection
        assert getattr(excinfo.value, "__notes__", []) == expected_notes
        assert recorder.invalidated == [1]
        assert recorder.calls == expected_calls

        proxy._query_error = None
        if provider_fails_on_refresh:
            with pytest.raises(RuntimeError, match="vault unavailable"):
                await settle(mode, driver.select("SELECT 42 AS answer"))
            fail_state["armed"] = False
            assert await settle(mode, driver.select("SELECT 42 AS answer")) == [{"answer": 42}]
            assert recorder.calls == expected_calls + 2
        else:
            assert await settle(mode, driver.select("SELECT 42 AS answer")) == [{"answer": 42}]
            assert recorder.calls == expected_calls
    finally:
        await settle(mode, driver.close())


def test_duckdb_sync_driver_rich_binds_and_execute_on_select() -> None:
    """Rich Python parameters reach the native cursor unchanged and `execute` on a query returns `0`."""
    params = (
        decimal.Decimal("12.34"),
        datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
        datetime.date(2024, 5, 6),
        uuid.UUID("12345678-1234-5678-1234-567812345678"),
        {"k": [1, 2], "n": None},
    )
    insert_sql = "INSERT INTO drv_rich VALUES (?, ?, ?, ?, ?, ?)"
    select_sql = "SELECT d, ts, dt, u, j FROM drv_rich ORDER BY id"
    sync_driver = _sync_duckdb_driver()
    try:
        assert sync_driver.execute("SELECT 1") == 0
        sync_driver.execute(
            "CREATE TABLE drv_rich (id INTEGER, d DECIMAL(10, 2), ts TIMESTAMP, dt DATE, u UUID, j VARCHAR)"
        )
        assert sync_driver.execute(insert_sql, (1, *params)) == 1
        assert sync_driver.execute_many(insert_sql, [(2, *params), (3, *params)]) == 2
        with _sync_duckdb_client(":memory:") as reference:
            reference.execute(
                "CREATE TABLE drv_rich (id INTEGER, d DECIMAL(10, 2), ts TIMESTAMP, dt DATE, u UUID, j VARCHAR)"
            )
            reference.execute(insert_sql, (1, *params))
            expected_row = reference.cursor().execute(select_sql).fetchall()[0]
        rows = sync_driver.execute_tuples(select_sql)
        assert rows == [expected_row] * 3
        assert rows[0][0] == params[0]
        assert rows[0][1] == params[1]
        assert rows[0][1].tzinfo is None
        assert rows[0][2] == params[2]
        assert isinstance(rows[0][3], uuid.UUID)
        assert rows[0][3] == params[3]
        with sync_driver.select_to_arrow(
            "SELECT id FROM drv_rich WHERE d = ? AND dt = ? ORDER BY id", (params[0], params[2])
        ) as arrow:
            assert arrow.to_pylist() == [{"id": 1}, {"id": 2}, {"id": 3}]
    finally:
        sync_driver.close()


async def test_duckdb_async_driver_returns_native_cursor_and_drops_removed_helpers() -> None:
    """`AsyncDuckDBDriver.cursor()` returns `AsyncDuckDBCursor`."""
    async_driver = _async_duckdb_driver()
    try:
        cursor = async_driver.cursor()
        try:
            assert type(cursor).__name__ == "AsyncDuckDBCursor"
            assert isinstance(cursor, native_duckdb_mod.AsyncDuckDBCursor)
            await cursor.execute("SELECT 9 AS n")
            assert await cursor.fetchall() == [(9,)]
        finally:
            await cursor.close()
        assert await async_driver.execute_with_description("CREATE TABLE async_no_rs (id INTEGER)") == ([], ())
    finally:
        await async_driver.close()


class _SingleCallRow(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Typed row schema for single-call DuckDB driver hydration tests."""

    id: int
    name: str


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_driver_single_call_counts_and_schema_hydration(mode: Literal["sync", "async"]) -> None:
    """Every sync and async DuckDB query method invokes exactly one native single-call client method."""
    driver_cls: Any = {"sync": SyncDuckDBDriver, "async": AsyncDuckDBDriver}[mode]
    counter = CountingClient(_sync_duckdb_client(":memory:") if mode == "sync" else _async_duckdb_client(":memory:"))
    driver = driver_cls(_duckdb_cfg(), _client=counter)
    try:
        counter.calls.clear()
        assert await settle(mode, driver.execute("CREATE TABLE sc_drv (id INTEGER, name VARCHAR)")) == 0
        assert counter.calls == ["execute_dml"]

        counter.calls.clear()
        assert await settle(mode, driver.execute_dml("INSERT INTO sc_drv VALUES (?, ?), (?, ?)", (1, "a", 2, "b"))) == (
            2,
            None,
        )
        assert counter.calls == ["execute_dml"]

        counter.calls.clear()
        assert (
            await settle(mode, driver.execute_many("UPDATE sc_drv SET name = ? WHERE id = ?", [("a", 1), ("b", 2)]))
            == 2
        )
        assert counter.calls == ["execute_many"]

        counter.calls.clear()
        assert await settle(mode, driver.select("SELECT id, name FROM sc_drv ORDER BY id")) == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
        ]
        assert counter.calls == ["fetch_dicts"]

        counter.calls.clear()
        assert await settle(mode, driver.select_one("SELECT id, name FROM sc_drv WHERE id = ?", (1,))) == {
            "id": 1,
            "name": "a",
        }
        assert counter.calls == ["fetch_point_dict"]

        counter.calls.clear()
        assert await settle(mode, driver.select_one_or_none("SELECT id, name FROM sc_drv WHERE id = ?", (2,))) == {
            "id": 2,
            "name": "b",
        }
        assert counter.calls == ["fetch_point_dict"]

        counter.calls.clear()
        assert await settle(mode, driver.select_one_or_none("SELECT id, name FROM sc_drv WHERE id = ?", (99,))) is None
        assert counter.calls == ["fetch_point_dict"]

        counter.calls.clear()
        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_one("SELECT id, name FROM sc_drv WHERE id = ?", (99,)))
        assert counter.calls == ["fetch_point_dict"]

        counter.calls.clear()
        assert await settle(mode, driver.select_value("SELECT count(*) FROM sc_drv")) == 2
        assert counter.calls == ["fetch_value"]

        counter.calls.clear()
        assert await settle(mode, driver.execute_with_description("SELECT id, name FROM sc_drv ORDER BY id")) == (
            [(1, "a"), (2, "b")],
            ("id", "name"),
        )
        assert counter.calls == ["fetch_rows"]

        counter.calls.clear()
        assert await settle(mode, driver.execute_tuples("SELECT id, name FROM sc_drv ORDER BY id")) == [
            (1, "a"),
            (2, "b"),
        ]
        assert counter.calls == ["fetch_rows"]

        counter.calls.clear()
        typed_rows = await settle(
            mode,
            driver.select("SELECT id, name FROM sc_drv ORDER BY id", schema_type=_SingleCallRow),
        )
        assert typed_rows == [_SingleCallRow(id=1, name="a"), _SingleCallRow(id=2, name="b")]
        assert all(isinstance(row, _SingleCallRow) for row in typed_rows)
        assert counter.calls == ["fetch_structs"]

        counter.calls.clear()
        typed_one = await settle(
            mode,
            driver.select_one("SELECT id, name FROM sc_drv WHERE id = ?", (1,), schema_type=_SingleCallRow),
        )
        assert typed_one == _SingleCallRow(id=1, name="a")
        assert isinstance(typed_one, _SingleCallRow)
        assert counter.calls == ["fetch_point_row"]

        counter.calls.clear()
        typed_opt = await settle(
            mode,
            driver.select_one_or_none(
                "SELECT id, name FROM sc_drv WHERE id = ?",
                (2,),
                schema_type=_SingleCallRow,
            ),
        )
        assert typed_opt == _SingleCallRow(id=2, name="b")
        assert isinstance(typed_opt, _SingleCallRow)
        assert counter.calls == ["fetch_point_row"]

        counter.calls.clear()
        assert (
            await settle(
                mode,
                driver.select_one_or_none(
                    "SELECT id, name FROM sc_drv WHERE id = ?",
                    (99,),
                    schema_type=_SingleCallRow,
                ),
            )
            is None
        )
        assert counter.calls == ["fetch_point_row"]

        counter.calls.clear()
        with pytest.raises(NotFoundError):
            await settle(
                mode,
                driver.select_one("SELECT id, name FROM sc_drv WHERE id = ?", (99,), schema_type=_SingleCallRow),
            )
        assert counter.calls == ["fetch_point_row"]

        counter.calls.clear()
        assert await settle(mode, driver.select_with_total("SELECT id, name FROM sc_drv ORDER BY id")) == (
            [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
            2,
        )
        assert counter.calls == ["fetch_dicts"]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "method_name",
    [
        "select",
        "select_one",
        "select_one_or_none",
        "select_value",
        "execute_with_description",
        "execute_tuples",
        "execute",
        "fetch_json_bytes",
        "fetch_msgpack_bytes",
        "fetch_raw_json_value",
        "fetch_structs",
        "execute_many",
        "execute_dml",
    ],
)
async def test_duckdb_driver_rejection_refreshes_across_all_single_call_methods(
    mode: Literal["sync", "async"],
    method_name: str,
    _shared_sync_client: SyncDuckDBClient,
) -> None:
    """Every single-call method invalidates and refreshes dynamic secrets once on HTTP 403 and re-raises."""
    proxy_cls: Any = {"sync": _FaultInjectingSyncClient, "async": _FaultInjectingAsyncClient}[mode]
    driver_cls: Any = {"sync": SyncDuckDBDriver, "async": AsyncDuckDBDriver}[mode]
    provider = _RecordingSecretProvider()
    secret = DuckDBSecretConfig(name=f"{mode}_each", secret_type="http", value_provider=provider)
    rejection = RuntimeError("HTTP Error: forbidden (HTTP 403)")
    proxy = (
        proxy_cls(_shared_sync_client, query_error=rejection, close_inner=False)
        if mode == "sync"
        else proxy_cls(_async_duckdb_client(":memory:"), query_error=rejection)
    )
    driver = driver_cls(_duckdb_cfg(secrets=(secret,)), _client=proxy)
    try:
        await settle(mode, driver.connect())
        assert provider.calls == 1
        args = {"fetch_structs": (None, _SingleCallRow), "execute_many": ([(1,)],)}.get(method_name, ())
        with pytest.raises(RuntimeError) as excinfo:
            await settle(mode, getattr(driver, method_name)("SELECT 1 AS ok", *args))
        assert excinfo.value is rejection
        assert provider.invalidated == [1]
        assert provider.calls == 2
        assert provider.generation == 2
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize(
    "method_name",
    [
        "select",
        "select_one",
        "select_one_or_none",
        "select_value",
        "execute_with_description",
        "execute_tuples",
        "execute",
        "execute_dml",
    ],
)
def test_duckdb_sync_driver_closed_raises_without_refreshing_secrets(method_name: str) -> None:
    """After `close()`, every sync query method raises `InterfaceError` without touching secret providers."""
    provider = _RecordingSecretProvider()
    secret = DuckDBSecretConfig(name="s_closed", secret_type="http", value_provider=provider)
    driver = _sync_duckdb_driver(_duckdb_cfg(secrets=(secret,)))
    assert provider.calls == 1
    driver.close()
    driver.connect()
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        getattr(driver, method_name)("SELECT 1 AS ok")
    assert provider.calls == 1
    assert provider.invalidated == []


@pytest.mark.parametrize(
    "method_name",
    [
        "select",
        "select_one",
        "select_one_or_none",
        "select_value",
        "execute_with_description",
        "execute_tuples",
        "execute",
        "execute_dml",
    ],
)
async def test_duckdb_async_driver_closed_raises_without_refreshing_secrets(method_name: str) -> None:
    """After `close()`, every async query method raises `InterfaceError` without touching secret providers."""
    provider = _RecordingSecretProvider()
    secret = DuckDBSecretConfig(name="a_closed", secret_type="http", value_provider=provider)
    driver = _async_duckdb_driver(_duckdb_cfg(secrets=(secret,)))
    await driver.connect()
    assert provider.calls == 1
    await driver.close()
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await getattr(driver, method_name)("SELECT 1 AS ok")
    assert provider.calls == 1
    assert provider.invalidated == []


async def test_duckdb_drivers_single_call_results_and_no_result_set_semantics() -> None:
    """Verify DDL, `execute_dml`, `execute` on select, `select_value`, `schema_type=dict`, and no-result statements."""
    sync_driver = _sync_duckdb_driver()
    try:
        assert sync_driver.execute("CREATE TABLE sc_res (id INTEGER, label VARCHAR)") == 0
        assert sync_driver.execute_dml("INSERT INTO sc_res VALUES (?, ?), (?, ?)", (1, "x", 2, "y")) == (2, None)
        assert sync_driver.execute("SELECT id FROM sc_res") == 0
        assert sync_driver.select_value("SELECT count(*) FROM sc_res") == 2
        assert sync_driver.select_value("SELECT count(*) FROM sc_res", value_type=str) == "2"
        dict_rows = sync_driver.select("SELECT id, label FROM sc_res ORDER BY id", schema_type=dict)
        assert dict_rows == [{"id": 1, "label": "x"}, {"id": 2, "label": "y"}]
        assert all(type(row) is dict for row in dict_rows)
        assert sync_driver.select("CREATE TABLE sc_no_rs1 (id INTEGER)") == []
        assert sync_driver.execute_with_description("CREATE TABLE sc_no_rs2 (id INTEGER)") == ([], ())
        with pytest.raises(NotFoundError):
            sync_driver.select_one("CREATE TABLE sc_no_rs3 (id INTEGER)")
        with pytest.raises(NotFoundError):
            sync_driver.select_value("CREATE TABLE sc_no_rs4 (id INTEGER)")
        assert sync_driver.select_one_or_none("CREATE TABLE sc_no_rs5 (id INTEGER)") is None
    finally:
        sync_driver.close()

    async_driver = _async_duckdb_driver()
    try:
        assert await async_driver.execute("CREATE TABLE sc_ares (id INTEGER, label VARCHAR)") == 0
        assert await async_driver.execute_dml("INSERT INTO sc_ares VALUES (?, ?), (?, ?)", (1, "x", 2, "y")) == (
            2,
            None,
        )
        assert await async_driver.execute("SELECT id FROM sc_ares") == 0
        assert await async_driver.select_value("SELECT count(*) FROM sc_ares") == 2
        assert await async_driver.select_value("SELECT count(*) FROM sc_ares", value_type=str) == "2"
        adict_rows = await async_driver.select("SELECT id, label FROM sc_ares ORDER BY id", schema_type=dict)
        assert adict_rows == [{"id": 1, "label": "x"}, {"id": 2, "label": "y"}]
        assert all(type(row) is dict for row in adict_rows)
        assert await async_driver.select("CREATE TABLE sc_ano_rs1 (id INTEGER)") == []
        assert await async_driver.execute_with_description("CREATE TABLE sc_ano_rs2 (id INTEGER)") == ([], ())
        with pytest.raises(NotFoundError):
            await async_driver.select_one("CREATE TABLE sc_ano_rs3 (id INTEGER)")
        with pytest.raises(NotFoundError):
            await async_driver.select_value("CREATE TABLE sc_ano_rs4 (id INTEGER)")
        assert await async_driver.select_one_or_none("CREATE TABLE sc_ano_rs5 (id INTEGER)") is None
    finally:
        await async_driver.close()


async def test_duckdb_async_driver_failed_startup_binds_closed_callables() -> None:
    """After a failed initial required secret refresh, every async single-call query raises `InterfaceError`."""

    def failing_provider() -> dict[str, str]:
        msg = "vault unavailable"
        raise RuntimeError(msg)

    cfg = _duckdb_cfg(
        secrets=(DuckDBSecretConfig(name="broken_single", secret_type="http", value_provider=failing_provider),)
    )
    proxy = _FaultInjectingAsyncClient(_async_duckdb_client(":memory:"))
    driver = AsyncDuckDBDriver(cfg, _client=cast("AsyncDuckDBClient", proxy))
    with pytest.raises(RuntimeError, match="vault unavailable"):
        await driver.select("SELECT 1")
    assert driver._client is None
    assert proxy.close_calls == 1
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await driver.select("SELECT 1")
    with pytest.raises(InterfaceError, match="DuckDB driver is closed"):
        await driver.execute_dml("SELECT 1")


@pytest.mark.parametrize(
    "source_kind",
    ["table", "record_batch", "reader", "stream_capsule", "array_capsule", "arrow_cursor"],
)
async def test_duckdb_load_from_arrow_accepts_c_data_interface_and_savepoint_rollback(
    source_kind: str,
) -> None:
    """Verify sync and async DuckDB load_from_arrow accept Arrow C Data Interface inputs and honor savepoint rollback."""
    base_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "label": pa.array(["alpha", "beta", "gamma"], type=pa.string()),
        }
    )

    def _make_source() -> Any:
        if source_kind == "table":
            return base_table
        if source_kind == "record_batch":
            return base_table.to_batches()[0]
        if source_kind == "reader":
            return pa.RecordBatchReader.from_batches(base_table.schema, base_table.to_batches())
        if source_kind == "stream_capsule":
            return base_table.__arrow_c_stream__()
        if source_kind == "array_capsule":
            return base_table.to_batches()[0].__arrow_c_array__()
        return ArrowCursor.from_rows([(1, "alpha"), (2, "beta"), (3, "gamma")], columns=("id", "label"))

    sync_driver = _sync_duckdb_driver()
    try:
        sync_driver.execute("CREATE TABLE items (id BIGINT, label VARCHAR)")
        assert sync_driver.load_from_arrow("items", _make_source()) == 3
        assert sync_driver.select("SELECT id, label FROM items ORDER BY id") == [
            {"id": 1, "label": "alpha"},
            {"id": 2, "label": "beta"},
            {"id": 3, "label": "gamma"},
        ]
        with sync_driver.transaction():
            sync_driver.savepoint("sp_arrow")
            assert sync_driver.load_from_arrow("items", _make_source()) == 3
            assert sync_driver.select_value("SELECT count(*) FROM items") == 6
            sync_driver.rollback_to_savepoint("sp_arrow")
            assert sync_driver.select_value("SELECT count(*) FROM items") == 3
    finally:
        sync_driver.close()

    async_driver = _async_duckdb_driver()
    try:
        await async_driver.execute("CREATE TABLE items (id BIGINT, label VARCHAR)")
        assert await async_driver.load_from_arrow("items", _make_source()) == 3
        assert await async_driver.select("SELECT id, label FROM items ORDER BY id") == [
            {"id": 1, "label": "alpha"},
            {"id": 2, "label": "beta"},
            {"id": 3, "label": "gamma"},
        ]
    finally:
        await async_driver.close()


async def test_duckdb_bind_client_direct_plain_and_secret_wrapped_slots() -> None:
    """Plain drivers bind native client methods directly; dynamic-secret drivers bind closures; close binds `_raise_closed`."""
    sync_plain = _sync_duckdb_driver()
    async_plain = _async_duckdb_driver()
    try:
        sync_client = sync_plain._client
        async_client = async_plain._client
        assert sync_client is not None
        assert async_client is not None

        assert sync_plain._fetch_dicts == sync_client.fetch_dicts
        assert sync_plain._fetch_point_dict == sync_client.fetch_point_dict
        assert sync_plain._fetch_point_row == sync_client.fetch_point_row
        assert sync_plain._fetch_rows == sync_client.fetch_rows
        assert sync_plain._fetch_value == sync_client.fetch_value
        assert sync_plain._run_dml == sync_client.execute_dml
        assert sync_plain._select_to_arrow == sync_client.select_to_arrow
        assert sync_plain._stream_arrow_batches == sync_client.stream_arrow_batches
        assert sync_plain._load_from_arrow == sync_client.load_from_arrow
        assert sync_plain._open_cursor == sync_client.cursor

        assert async_plain._fetch_dicts == async_client.fetch_dicts
        assert async_plain._fetch_point_dict == async_client.fetch_point_dict
        assert async_plain._fetch_point_row == async_client.fetch_point_row
        assert async_plain._fetch_rows == async_client.fetch_rows
        assert async_plain._fetch_value == async_client.fetch_value
        assert async_plain._run_dml == async_client.execute_dml
        assert async_plain._select_to_arrow == async_client.select_to_arrow
        assert async_plain._stream_arrow_batches == async_client.stream_arrow_batches
        assert async_plain._load_from_arrow == async_client.load_from_arrow
    finally:
        sync_plain.close()
        await async_plain.close()

    closed_hooks: tuple[object, ...] = (
        sync_plain._fetch_point_dict,
        sync_plain._fetch_point_row,
        sync_plain._run_dml,
        sync_plain._select_to_arrow,
        sync_plain._stream_arrow_batches,
        sync_plain._load_from_arrow,
        sync_plain._open_cursor,
        async_plain._fetch_point_dict,
        async_plain._fetch_point_row,
        async_plain._run_dml,
        async_plain._select_to_arrow,
        async_plain._stream_arrow_batches,
        async_plain._load_from_arrow,
    )
    for hook in closed_hooks:
        assert hook is duckdb_base_mod._raise_closed

    secret = DuckDBSecretConfig(
        name="s_bound_wrap",
        secret_type="http",
        value_provider=lambda: {"bearer_token": "tok"},
    )
    sync_sec = _sync_duckdb_driver(_duckdb_cfg(secrets=(secret,)))
    async_sec = _async_duckdb_driver(_duckdb_cfg(secrets=(secret,)))
    try:
        assert sync_sec._client is not None
        assert async_sec._client is not None
        assert sync_sec._fetch_point_dict != sync_sec._client.fetch_point_dict
        assert sync_sec._fetch_point_row != sync_sec._client.fetch_point_row
        assert sync_sec._run_dml != sync_sec._client.execute_dml
        assert sync_sec._select_to_arrow != sync_sec._client.select_to_arrow
        assert sync_sec._stream_arrow_batches != sync_sec._client.stream_arrow_batches
        assert sync_sec._load_from_arrow != sync_sec._client.load_from_arrow
        assert sync_sec._open_cursor != sync_sec._client.cursor
        assert async_sec._fetch_point_dict != async_sec._client.fetch_point_dict
        assert async_sec._fetch_point_row != async_sec._client.fetch_point_row
        assert async_sec._run_dml != async_sec._client.execute_dml
        assert sync_sec._select_to_arrow != sync_sec._client.select_to_arrow
        assert sync_sec._stream_arrow_batches != sync_sec._client.stream_arrow_batches
        assert sync_sec._load_from_arrow != sync_sec._client.load_from_arrow
        assert sync_sec._open_cursor != sync_sec._client.cursor
        assert async_sec._run_dml != async_sec._client.execute_dml
        assert async_sec._select_to_arrow != async_sec._client.select_to_arrow
        assert async_sec._stream_arrow_batches != async_sec._client.stream_arrow_batches
        assert async_sec._load_from_arrow != async_sec._client.load_from_arrow
    finally:
        sync_sec.close()
        await async_sec.close()


class _ArrowFaultSyncClient(_FaultInjectingSyncClient):
    """Sync fault-injecting client extending rejection faults to Arrow and cursor batch methods."""

    def select_to_arrow(self, sql: str, params: Any = None, **kwargs: Any) -> Any:
        if self._query_error is not None:
            raise self._query_error
        return self._inner.select_to_arrow(sql, params, **kwargs)

    def stream_arrow_batches(self, sql: str, params: Any = None, **kwargs: Any) -> Any:
        if self._query_error is not None:
            raise self._query_error
        return self._inner.stream_arrow_batches(sql, params, **kwargs)

    def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        if self._query_error is not None:
            raise self._query_error
        return int(self._inner.load_from_arrow(table, source, **kwargs))


class _ArrowFaultAsyncClient(_FaultInjectingAsyncClient):
    """Async fault-injecting client extending rejection faults to Arrow methods."""

    async def select_to_arrow(self, sql: str, params: Any = None, **kwargs: Any) -> Any:
        if self._query_error is not None:
            raise self._query_error
        return await self._inner.select_to_arrow(sql, params, **kwargs)

    async def stream_arrow_batches(self, sql: str, params: Any = None, **kwargs: Any) -> Any:
        if self._query_error is not None:
            raise self._query_error
        return await self._inner.stream_arrow_batches(sql, params, **kwargs)

    async def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        if self._query_error is not None:
            raise self._query_error
        return int(await self._inner.load_from_arrow(table, source, **kwargs))


@pytest.mark.parametrize(
    "action",
    ["select_to_arrow", "stream_arrow_batches", "load_from_arrow"],
)
async def test_duckdb_secret_bound_arrow_rejection_refreshes_once_with_note_on_failure(
    action: str,
    _shared_sync_client: SyncDuckDBClient,
) -> None:
    """Bound Arrow slots refresh secrets once on HTTP 403 and attach a note if the forced refresh fails."""
    fail_state = {"sync": False, "async": False}
    sync_rec = _RecordingSecretProvider()
    async_rec = _RecordingSecretProvider()

    class _FlakyProvider:
        def __init__(self, recorder: _RecordingSecretProvider, key: str) -> None:
            self._recorder = recorder
            self._key = key

        @property
        def generation(self) -> int:
            return self._recorder.generation

        def invalidate(self, failed_generation: int) -> None:
            self._recorder.invalidate(failed_generation)

        def __call__(self) -> dict[str, str]:
            if fail_state[self._key]:
                self._recorder.calls += 1
                msg = "secret backend down"
                raise RuntimeError(msg)
            return self._recorder()

    sync_rejection = RuntimeError("HTTP Error: forbidden (HTTP 403)")
    sync_proxy = _ArrowFaultSyncClient(_shared_sync_client, query_error=sync_rejection, close_inner=False)
    sync_driver = SyncDuckDBDriver(
        _duckdb_cfg(
            secrets=(
                DuckDBSecretConfig(name="s_arrow", secret_type="http", value_provider=_FlakyProvider(sync_rec, "sync")),
            )
        ),
        _client=cast("SyncDuckDBClient", sync_proxy),
    )
    try:
        assert sync_rec.calls == 1
        fail_state["sync"] = True
        with pytest.raises(RuntimeError) as exc_info:
            if action == "select_to_arrow":
                sync_driver.select_to_arrow("SELECT 1")
            elif action == "stream_arrow_batches":
                next(sync_driver.stream_arrow_batches("SELECT 1"))
            else:
                sync_driver.load_from_arrow("items", [{"id": 1}])
        assert exc_info.value is sync_rejection
        assert sync_rec.invalidated == [1]
        assert sync_rec.calls == 2
        assert getattr(exc_info.value, "__notes__", []) == [
            "DuckDB secret refresh after credential rejection failed: secret backend down"
        ]
    finally:
        sync_driver.close()

    async_rejection = RuntimeError("HTTP Error: forbidden (HTTP 403)")
    async_proxy = _ArrowFaultAsyncClient(_async_duckdb_client(":memory:"), query_error=async_rejection)
    async_driver = AsyncDuckDBDriver(
        _duckdb_cfg(
            secrets=(
                DuckDBSecretConfig(
                    name="a_arrow", secret_type="http", value_provider=_FlakyProvider(async_rec, "async")
                ),
            )
        ),
        _client=cast("AsyncDuckDBClient", async_proxy),
    )
    try:
        await async_driver.connect()
        assert async_rec.calls == 1
        fail_state["async"] = True
        with pytest.raises(RuntimeError) as async_exc_info:
            if action == "select_to_arrow":
                await async_driver.select_to_arrow("SELECT 1")
            elif action == "stream_arrow_batches":
                await async_driver.stream_arrow_batches("SELECT 1").__anext__()
            else:
                await async_driver.load_from_arrow("items", [{"id": 1}])
        assert async_exc_info.value is async_rejection
        assert async_rec.invalidated == [1]
        assert async_rec.calls == 2
        assert getattr(async_exc_info.value, "__notes__", []) == [
            "DuckDB secret refresh after credential rejection failed: secret backend down"
        ]
    finally:
        await async_driver.close()


_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


async def test_duckdb_execute_many_reports_affected_rows() -> None:
    """Batch counts reflect matching rows for sync and async UPDATE and DELETE."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    sync_driver = _sync_duckdb_driver()
    async_driver = _async_duckdb_driver()
    try:
        sync_driver.execute("CREATE TABLE affected_rows (value INTEGER)")
        sync_driver.execute_many("INSERT INTO affected_rows VALUES (?)", [(1,), (2,), (3,)])
        await async_driver.execute("CREATE TABLE affected_rows (value INTEGER)")
        await async_driver.execute_many("INSERT INTO affected_rows VALUES (?)", [(1,), (2,), (3,)])
        assert (
            sync_driver.execute_many("UPDATE affected_rows SET value = value + 1 WHERE value >= ?", [(0,), (0,)]) == 6
        )
        assert (
            await async_driver.execute_many("UPDATE affected_rows SET value = value + 1 WHERE value >= ?", [(0,), (0,)])
            == 6
        )
        assert sync_driver.execute_many("DELETE FROM affected_rows WHERE value >= ?", [(99,)]) == 0
        assert await async_driver.execute_many("DELETE FROM affected_rows WHERE value >= ?", [(99,)]) == 0
        assert sync_driver.execute_many("DELETE FROM affected_rows WHERE value >= ?", [(0,), (0,)]) == 3
        assert await async_driver.execute_many("DELETE FROM affected_rows WHERE value >= ?", [(0,), (0,)]) == 3
    finally:
        sync_driver.close()
        await async_driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_default_extensions_and_explicit_cache(mode: Literal["sync", "async"]) -> None:
    """An in-memory client starts with the network and parquet caches disabled."""
    client_type = SyncDuckDBClient if mode == "sync" else AsyncDuckDBClient
    client = client_type(":memory:")
    try:
        rows, _ = await settle(
            mode,
            client.fetch_rows(
                "SELECT extension_name, loaded FROM duckdb_extensions() "
                "WHERE extension_name IN ('parquet', 'httpfs') ORDER BY extension_name"
            ),
        )
        assert rows == [("httpfs", False), ("parquet", False)]
        assert not any("cache" in sql or "http_keep_alive" in sql for sql in client.bootstrap_statements)
    finally:
        await settle(mode, client.close())

    with pytest.raises(DatabaseError, match="parquet"):
        client_type(
            ":memory:",
            parquet_metadata_cache=True,
            config={"autoload_known_extensions": "false", "autoinstall_known_extensions": "false"},
        )

    client = client_type(":memory:", parquet_metadata_cache=True)
    try:
        assert "SET parquet_metadata_cache = true" in client.bootstrap_statements
        assert await settle(mode, client.fetch_value("SELECT current_setting('parquet_metadata_cache')")) is True
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_native_wire_projection(mode: Literal["sync", "async"]) -> None:
    """JSON columns carry their logical type even when aliased beside identical VARCHAR values."""
    client = _sync_duckdb_client() if mode == "sync" else _async_duckdb_client()
    text = '{"value" : [1.00]}'
    sql = "SELECT ?::JSON AS j, ?::VARCHAR AS txt, NULL::JSON AS missing"
    params = (text, text)
    expected = [{"j": {"value": [1]}, "txt": text, "missing": None}]
    try:
        json = await settle(mode, client.fetch_json_bytes(sql, params, status=201))
        packed = await settle(mode, client.fetch_msgpack_bytes(sql, params, status=202))
        assert isinstance(json, native_core_mod.RawJsonResponse)
        assert isinstance(packed, native_core_mod.RawMsgPackResponse)
        assert json.status == 201
        assert packed.status == 202
        assert text.encode() in bytes(json)
        assert decode_json(json) == decode_msgpack(packed) == expected
        decoded, names = await settle(mode, client.fetch_rows(sql, params))
        assert names == ("j", "txt", "missing")
        assert decoded == [({"value": [1]}, text, None)]
        rows, _ = await settle(mode, client.fetch_rows(sql, params, json_decode_mode="raw"))
        raw, txt, missing = rows[0]
        assert isinstance(raw, msgspec.Raw)
        assert bytes(raw) == text.encode()
        assert txt == text
        assert missing is None
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_native_raw_json_value(mode: Literal["sync", "async"]) -> None:
    """Single-value responses distinguish an absent row from SQL NULL and reject malformed JSON."""
    client = _sync_duckdb_client() if mode == "sync" else _async_duckdb_client()
    try:
        response = await settle(mode, client.fetch_raw_json_value("SELECT ?", (" [1.00] ",), status=203))
        assert response is not None
        assert response.status == 203
        assert bytes(response) == b" [1.00] "
        assert await settle(mode, client.fetch_raw_json_value("SELECT 1 WHERE FALSE")) is None
        null = await settle(mode, client.fetch_raw_json_value("SELECT NULL"))
        assert null is not None
        assert bytes(null) == b"null"
        for sql in ("SELECT 'false, true'", "SELECT 1, 2", "SELECT * FROM range(2)"):
            with pytest.raises(ValueError, match="JSON"):
                await settle(mode, client.fetch_raw_json_value(sql))
    finally:
        await settle(mode, client.close())

    with pytest.raises(ValueError, match="status"):
        await settle(mode, client.fetch_msgpack_bytes("invalid SQL", status=600))
    with pytest.raises(ValueError, match="json_decode_mode"):
        await settle(mode, client.fetch_rows("invalid SQL", json_decode_mode=cast("Any", "bad")))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_native_struct_hydration(mode: Literal["sync", "async"]) -> None:
    """Struct hydration maps projections by name and respects defaults and keyword-only fields."""

    class Record(msgspec.Struct):
        a: int
        b: int = 0
        c: int = 0

    class Document(msgspec.Struct, kw_only=True):
        key: int
        data: msgspec.Raw

    client = _sync_duckdb_client() if mode == "sync" else _async_duckdb_client()
    try:
        assert await settle(mode, client.fetch_structs("SELECT 3 AS c, 1 AS a", None, Record)) == [Record(1, 0, 3)]
        assert await settle(mode, client.fetch_structs("SELECT 2 AS b, 1 AS a", None, Record)) == [Record(1, 2)]
        documents = await settle(
            mode,
            client.fetch_structs("SELECT ?::JSON AS data, 7 AS key", ('{"k": 1}',), Document, json_decode_mode="raw"),
        )
        assert documents[0].key == 7
        assert isinstance(documents[0].data, msgspec.Raw)
        assert bytes(documents[0].data) == b'{"k": 1}'
        with pytest.raises(TypeError, match="duplicate"):
            await settle(mode, client.fetch_structs("SELECT 1 AS a, 2 AS a", None, Record))
        with pytest.raises(TypeError, match="extra"):
            await settle(mode, client.fetch_structs("SELECT 1 AS a, 2 AS extra", None, Record))
    finally:
        await settle(mode, client.close())


def test_duckdb_post_init_bootstrap_and_arrow_shm_streaming() -> None:
    """Verify DuckDB post-init SET statements (`parquet_metadata_cache`) and zero-copy Arrow SHM streaming."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    cfg = DuckDBConfig(
        path=":memory:",
        memory_limit_mb=1024,
        threads=4,
        parquet_metadata_cache=True,
        httpfs_connection_caching=True,
        enable_http_metadata_cache=True,
    )
    stmts = duckdb_bootstrap_statements(cfg)
    assert "SET memory_limit = '1024MB'" in stmts
    assert "SET threads = 4" in stmts
    assert "SET parquet_metadata_cache = true" in stmts
    assert "SET http_keep_alive = true" in stmts
    assert "SET enable_http_metadata_cache = true" in stmts

    broker = MockBroker()
    driver = SyncDuckDBDriver(cfg, broker=broker)
    assert "SET parquet_metadata_cache = true" in driver.executed_bootstrap_statements
    driver.execute("CREATE TABLE metrics (id INTEGER, score DOUBLE)")
    driver.execute("INSERT INTO metrics VALUES (1, 98.5), (2, 87.25)")
    arrow_cur = driver.select_to_arrow("SELECT id, score FROM metrics ORDER BY id", threshold_rows=1)
    assert arrow_cur.shm_region is not None
    assert arrow_cur.to_pylist() == [{"id": 1, "score": 98.5}, {"id": 2, "score": 87.25}]
    driver.close()


def test_duckdb_drivers_raise_missing_dependency_when_duckdb_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncDuckDBDriver and AsyncDuckDBDriver raise MissingDependencyError naming vertebra-core[duckdb] when absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.duckdb._native", None)
    reset_dependency_cache("vertebra.db.adapters.duckdb._native")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            SyncDuckDBDriver()
        assert exc_info.value.package == "vertebra-core[duckdb]"
        assert exc_info.value.install_package == "vertebra-core[duckdb]"
        assert exc_info.value.hint == "Install it with: uv add vertebra-core[duckdb]"

        with pytest.raises(MissingDependencyError) as async_exc:
            AsyncDuckDBDriver(DuckDBConfig(path=":memory:"))
        assert async_exc.value.package == "vertebra-core[duckdb]"
    finally:
        reset_dependency_cache("vertebra.db.adapters.duckdb._native")


def test_duckdb_driver_executes_on_duckdb_engine() -> None:
    """SyncDuckDBDriver executes DuckDB-specific SQL and honors explicit transaction commit/rollback."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    driver = _sync_duckdb_driver()
    try:
        assert driver.select("SELECT list_value(1, 2, 3) AS xs") == [{"xs": [1, 2, 3]}]
        assert driver.execute("CREATE TABLE tx_items (v INTEGER)") == 0
        assert driver.execute("INSERT INTO tx_items VALUES (1), (2)") == 2

        driver.begin()
        assert driver.execute("INSERT INTO tx_items VALUES (?)", [7]) == 1
        driver.rollback()
        assert driver.execute_tuples("SELECT count(*) FROM tx_items") == [(2,)]

        driver.begin()
        assert driver.execute("INSERT INTO tx_items VALUES (?)", [9]) == 1
        driver.commit()
        assert driver.execute_tuples("SELECT max(v) FROM tx_items") == [(9,)]

        driver.commit()
        driver.rollback()
    finally:
        driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_repeated_statements_return_identical_results(mode: Literal["sync", "async"]) -> None:
    """A reused handle binds fresh parameters for each insert and query."""
    driver = (SyncDuckDBDriver if mode == "sync" else AsyncDuckDBDriver)(DuckDBConfig(threads=1, pool_max_size=2))
    try:
        await settle(mode, driver.execute("CREATE TABLE cache_items (id INTEGER)"))
        for value in range(5):
            assert await settle(mode, driver.execute("INSERT INTO cache_items VALUES (?)", (value,))) == 1
            assert await settle(mode, driver.select_value("SELECT id FROM cache_items WHERE id = ?", (value,))) == value
            assert await settle(mode, driver.select_value("  SELECT ?::INTEGER  ", (value,))) == value
            assert await settle(mode, driver.select("SELECT 'café' AS label, :v AS n", {"v": value})) == [
                {"label": "café", "n": value}
            ]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "statements",
    [
        ("ALTER TABLE cache_items ADD COLUMN extra INTEGER",),
        ("DROP TABLE cache_items", "CREATE TABLE cache_items (id VARCHAR, name VARCHAR, extra INTEGER)"),
        ("DROP TABLE cache_items; CREATE TABLE cache_items (id VARCHAR, name VARCHAR, extra INTEGER)",),
    ],
)
async def test_duckdb_schema_changes_invalidate_cached_statements(
    mode: Literal["sync", "async"], statements: tuple[str, ...]
) -> None:
    """A cached SELECT sees the new result shape after DDL or a batch."""
    driver = (SyncDuckDBDriver if mode == "sync" else AsyncDuckDBDriver)(DuckDBConfig(threads=1, pool_max_size=2))
    try:
        await settle(mode, driver.execute("CREATE TABLE cache_items (id BIGINT, name VARCHAR)"))
        for _ in range(2):
            assert await settle(mode, driver.select("SELECT * FROM cache_items")) == []
        for statement in statements:
            await settle(mode, driver.execute(statement))
        await settle(mode, driver.execute("INSERT INTO cache_items VALUES (1, 'one', 7)"))
        rows = await settle(mode, driver.select("SELECT * FROM cache_items"))
        assert rows == [{"id": 1 if statements[0].startswith("ALTER") else "1", "name": "one", "extra": 7}]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("savepoint", [False, True])
async def test_duckdb_rollback_invalidates_cached_statements(mode: Literal["sync", "async"], savepoint: bool) -> None:
    """Statements prepared against a rolled-back table fail with a catalog error."""
    driver = (SyncDuckDBDriver if mode == "sync" else AsyncDuckDBDriver)(DuckDBConfig(threads=1, pool_max_size=2))
    try:
        await settle(mode, driver.begin())
        if savepoint:
            await settle(mode, driver.savepoint("sp"))
        await settle(mode, driver.execute("CREATE TABLE cache_items (id BIGINT)"))
        assert await settle(mode, driver.select_value("SELECT count(*) FROM cache_items")) == 0
        if savepoint:
            await settle(mode, driver.rollback_to_savepoint("sp"))
        else:
            await settle(mode, driver.rollback())
        with pytest.raises(ProgrammingError, match="cache_items"):
            await settle(mode, driver.select_value("SELECT count(*) FROM cache_items"))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_arrow_load_invalidates_cached_statements(mode: Literal["sync", "async"]) -> None:
    """The next query sees a table created by the Arrow loader."""
    driver = (SyncDuckDBDriver if mode == "sync" else AsyncDuckDBDriver)(DuckDBConfig(threads=1, pool_max_size=2))
    try:
        if isinstance(driver, AsyncDuckDBDriver):
            assert await driver.connect() is driver
        else:
            assert driver.connect() is driver
        table = pa.table({"id": [1, 2]})
        assert await settle(mode, driver.load_from_arrow("cache_items", table, create_if_missing=True)) == 2
        assert await settle(mode, driver.select("SELECT * FROM cache_items ORDER BY id")) == table.to_pylist()
    finally:
        await settle(mode, driver.close())


async def test_async_duckdb_cancelled_query_interrupts_and_recovers() -> None:
    """A cancelled query releases the only connection for the next statement."""
    driver = AsyncDuckDBDriver(DuckDBConfig(threads=1, pool_max_size=1))
    try:
        task = asyncio.create_task(driver.execute_tuples("SELECT max(random() * i) FROM range(100000000000) t(i)"))
        await asyncio.sleep(0.1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.wait_for(driver.execute_tuples("SELECT 1"), 10) == [(1,)]
    finally:
        await driver.close()


async def test_async_duckdb_unawaited_call_does_not_block_later_queries() -> None:
    """Dropping a native awaitable interrupts its worker even without an asyncio task."""
    async with AsyncDuckDBClient(":memory:", threads=1, max_connections=1) as client:
        pending = client.fetch_value("SELECT max(random() * i) FROM range(100000000000) t(i)")
        del pending
        assert await asyncio.wait_for(client.fetch_value("SELECT 1"), 10) == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_native_lazy_pool_startup_and_zero_background_threads(
    mode: Literal["sync", "async"],
) -> None:
    """Native client opens only 1 connection at startup without spawning background threads."""
    baseline_threads = threading.active_count()
    client = (
        SyncDuckDBClient(":memory:", max_connections=4, min_connections=2, pool_recycle_seconds=1)
        if mode == "sync"
        else AsyncDuckDBClient(":memory:", max_connections=4, min_connections=2, pool_recycle_seconds=1)
    )
    try:
        assert client.open_connections == 1
        assert client.min_connections == 2
        assert client.max_connections == 4
        assert client.pool_recycle_seconds == 1
        assert threading.active_count() == baseline_threads
        assert await settle(mode, client.fetch_value("SELECT 1")) == 1
        assert client.open_connections == 1
        assert threading.active_count() == baseline_threads
    finally:
        await settle(mode, client.close())

    assert client.open_connections == 0
    assert threading.active_count() == baseline_threads


def test_duckdb_native_lazy_pool_scales_and_recycles_preserving_memory_data() -> None:
    """Contended reads lazily scale readers, then expired readers shrink back while :memory: state survives."""
    baseline_threads = threading.active_count()
    client = SyncDuckDBClient(":memory:", max_connections=4, min_connections=2, pool_recycle_seconds=1)
    try:
        assert client.open_connections == 1
        assert client.execute_dml("CREATE TABLE lazy_items (id INTEGER)") == (0, None)
        assert client.execute_dml("INSERT INTO lazy_items VALUES (10), (20), (30)") == (3, None)

        barrier = threading.Barrier(4)

        def run_concurrent_read() -> int:
            barrier.wait(timeout=5)
            return int(client.fetch_value("SELECT count(*) FROM range(5000000) t(i) WHERE hash(i) > 0"))

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(run_concurrent_read) for _ in range(4)]
            counts = [fut.result(timeout=10) for fut in futures]
        assert all(count > 0 for count in counts)
        assert client.open_connections >= 2
        assert threading.active_count() == baseline_threads

        cast("Any", native_duckdb_mod)._testing.evict_idle_readers_after_seconds(client, 1.1)
        assert client.fetch_value("SELECT sum(id) FROM lazy_items") == 60
        assert client.open_connections == 1
        assert threading.active_count() == baseline_threads
    finally:
        client.close()
    assert client.open_connections == 0


@pytest.mark.parametrize("client_cls", [SyncDuckDBClient, AsyncDuckDBClient])
@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_connections": 0},
        {"max_connections": 4, "min_connections": 0},
        {"max_connections": 4, "min_connections": 5},
        {"max_connections": 4, "pool_recycle_seconds": 0},
        {"max_connections": 4, "pool_recycle_seconds": -1},
        {"max_connections": 4, "min_connections": True},
        {"max_connections": 4, "pool_recycle_seconds": True},
    ],
)
def test_duckdb_native_pool_rejects_invalid_options(
    client_cls: type[SyncDuckDBClient] | type[AsyncDuckDBClient],
    kwargs: dict[str, Any],
) -> None:
    """Invalid min_connections or pool_recycle_seconds values raise InterfaceError."""
    with pytest.raises(InterfaceError):
        client_cls(":memory:", **kwargs)


class _TypedRow(msgspec.Struct):
    v: Any


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "expected", "expected_type", "expected_tz"),
    [
        (
            "SELECT TIMESTAMP '2024-05-06 07:08:09.123456' AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('2024-05-06 07:08:09' AS TIMESTAMP_S) AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('2024-05-06 07:08:09.123' AS TIMESTAMP_MS) AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123000),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('2024-05-06 07:08:09.123456789' AS TIMESTAMP_NS) AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT TIMESTAMPTZ '2024-05-06 07:08:09.123456+00' AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123456, tzinfo=datetime.UTC),
            datetime.datetime,
            datetime.UTC,
        ),
        (
            "SELECT TIMESTAMP '1969-12-31 23:59:59.123456' AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('1969-12-31 23:59:59.123456789' AS TIMESTAMP_NS) AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT '12345678-1234-5678-1234-567812345678'::UUID AS v",
            uuid.UUID("12345678-1234-5678-1234-567812345678"),
            uuid.UUID,
            None,
        ),
    ],
    ids=[
        "timestamp",
        "timestamp_s",
        "timestamp_ms",
        "timestamp_ns",
        "timestamptz",
        "pre_1970_timestamp",
        "pre_1970_timestamp_ns",
        "uuid",
    ],
)
async def test_duckdb_driver_timestamp_units_and_uuid_roundtrip(
    mode: Literal["sync", "async"],
    sql: str,
    expected: datetime.datetime | uuid.UUID,
    expected_type: type[Any],
    expected_tz: datetime.tzinfo | None,
    _shared_sync_duckdb: SyncDuckDBDriver,
) -> None:
    """Sync and async drivers return exact `datetime` and `uuid.UUID` values across query methods."""
    driver: Any = _shared_sync_duckdb if mode == "sync" else _async_duckdb_driver()
    try:
        rows = await settle(mode, driver.select(sql))
        one = await settle(mode, driver.select_one(sql))
        scalar = await settle(mode, driver.select_value(sql))
        tuples = await settle(mode, driver.execute_tuples(sql))
        structs = await settle(mode, driver.fetch_structs(sql, None, _TypedRow))
        for val in (rows[0]["v"], one["v"], scalar, tuples[0][0], structs[0].v):
            assert isinstance(val, expected_type)
            assert val == expected
            if isinstance(val, datetime.datetime):
                assert val.tzinfo is expected_tz
    finally:
        if mode == "async":
            await driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("http_code", [401, 403])
@pytest.mark.parametrize("failures_before_success", [1, 2])
async def test_duckdb_driver_retries_once_after_401_or_403_secret_refresh(
    mode: Literal["sync", "async"],
    http_code: int,
    failures_before_success: int,
    _shared_sync_client: SyncDuckDBClient,
) -> None:
    """Transient 401/403 errors refresh dynamic secrets and succeed on the single retry; persistent errors raise."""
    recorder = _RecordingSecretProvider()
    seen_generations: list[int] = []

    class _SyncTransientClient:
        def __init__(self, inner: SyncDuckDBClient) -> None:
            self._inner = inner
            self.attempts = 0

        def __getattr__(self, name: str) -> Any:
            method = getattr(self._inner, name)
            if not name.startswith("fetch_") and name not in {"execute_dml", "execute_many"}:
                return method

            def _call(*args: Any, **kwargs: Any) -> Any:
                self.attempts += 1
                seen_generations.append(recorder.generation)
                if self.attempts <= failures_before_success:
                    msg = f"HTTP Error: rejected (HTTP {http_code})"
                    raise RuntimeError(msg)
                return method(*args, **kwargs)

            return _call

        def close(self) -> None:
            return None

    class _AsyncTransientClient:
        def __init__(self, inner: AsyncDuckDBClient) -> None:
            self._inner = inner
            self.attempts = 0

        def __getattr__(self, name: str) -> Any:
            method = getattr(self._inner, name)
            if not name.startswith("fetch_") and name not in {"execute_dml", "execute_many"}:
                return method

            async def _call(*args: Any, **kwargs: Any) -> Any:
                self.attempts += 1
                seen_generations.append(recorder.generation)
                if self.attempts <= failures_before_success:
                    msg = f"HTTP Error: rejected (HTTP {http_code})"
                    raise RuntimeError(msg)
                return await method(*args, **kwargs)

            return _call

        async def close(self) -> None:
            await self._inner.close()

    secret = DuckDBSecretConfig(name=f"{mode}_retry_{http_code}", secret_type="http", value_provider=recorder)
    proxy: Any = (
        _SyncTransientClient(_shared_sync_client)
        if mode == "sync"
        else _AsyncTransientClient(_async_duckdb_client(":memory:"))
    )
    driver: Any = (
        SyncDuckDBDriver(_duckdb_cfg(secrets=(secret,)), _client=proxy)
        if mode == "sync"
        else AsyncDuckDBDriver(_duckdb_cfg(secrets=(secret,)), _client=proxy)
    )
    try:
        await settle(mode, driver.connect())
        assert recorder.calls == 1
        if failures_before_success == 1:
            result = await settle(mode, driver.select("SELECT 42 AS answer"))
            assert result == [{"answer": 42}]
        else:
            with pytest.raises(RuntimeError, match=f"HTTP {http_code}"):
                await settle(mode, driver.select("SELECT 42 AS answer"))
        assert proxy.attempts == 2
        assert seen_generations == [1, 2]
        assert recorder.invalidated == [1]
        assert recorder.calls == 2
        assert recorder.generation == 2
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_driver_bound_point_select_hits_misses_and_types(mode: Literal["sync", "async"]) -> None:
    """Bound `select_one`, `select_one_or_none`, and `select_value` match hit/miss semantics across dict and typed rows."""
    driver: Any = _sync_duckdb_driver() if mode == "sync" else _async_duckdb_driver()
    try:
        await settle(mode, driver.execute("CREATE TABLE pt_drv (id INTEGER, name VARCHAR)"))
        await settle(mode, driver.execute_dml("INSERT INTO pt_drv VALUES (?, ?), (?, ?)", (1, "alpha", 2, None)))

        assert await settle(mode, driver.select_one("SELECT id, name FROM pt_drv WHERE id = ?", (1,))) == {
            "id": 1,
            "name": "alpha",
        }
        assert await settle(
            mode, driver.select_one("SELECT id, name FROM pt_drv WHERE id = :id", {"id": 2}, schema_type=dict)
        ) == {"id": 2, "name": None}
        assert await settle(
            mode,
            driver.select_one("SELECT id, name FROM pt_drv WHERE id = ?", (1,), schema_type=_SingleCallRow),
        ) == _SingleCallRow(id=1, name="alpha")

        assert await settle(
            mode, driver.select_one_or_none("SELECT id, name FROM pt_drv WHERE id = :id", {"id": 1})
        ) == {"id": 1, "name": "alpha"}
        assert await settle(
            mode,
            driver.select_one_or_none("SELECT id, name FROM pt_drv WHERE id = ?", (1,), schema_type=_SingleCallRow),
        ) == _SingleCallRow(id=1, name="alpha")
        assert await settle(mode, driver.select_one_or_none("SELECT id, name FROM pt_drv WHERE id = ?", (99,))) is None
        assert (
            await settle(
                mode,
                driver.select_one_or_none(
                    "SELECT id, name FROM pt_drv WHERE id = ?",
                    (99,),
                    schema_type=_SingleCallRow,
                ),
            )
            is None
        )

        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, driver.select_one("SELECT id, name FROM pt_drv WHERE id = ?", (99,)))
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(
                mode,
                driver.select_one("SELECT id, name FROM pt_drv WHERE id = ?", (99,), schema_type=_SingleCallRow),
            )

        assert await settle(mode, driver.select_value("SELECT name FROM pt_drv WHERE id = ?", (1,))) == "alpha"
        assert await settle(mode, driver.select_value("SELECT name FROM pt_drv WHERE id = :id", {"id": 2})) is None
        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_value("SELECT name FROM pt_drv WHERE id = ?", (99,)))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("http_code", [401, 403])
@pytest.mark.parametrize("include_point_methods", [True, False])
async def test_duckdb_driver_point_select_fallback_and_secret_retry(
    mode: Literal["sync", "async"],
    http_code: int,
    include_point_methods: bool,
) -> None:
    """Point-select calls support custom `_client` fallback and single 401/403 dynamic-secret retry."""
    recorder = _RecordingSecretProvider()
    method_calls: list[str] = []

    class _PointFaultSyncClient(_FaultInjectingSyncClient):
        def __init__(self, inner: SyncDuckDBClient) -> None:
            super().__init__(inner)
            self.fail_next = False

        def __getattr__(self, name: str) -> Any:
            if not include_point_methods and name in {"fetch_point_dict", "fetch_point_row"}:
                raise AttributeError(name)
            method = getattr(self._inner, name)
            if not name.startswith("fetch_") and name not in {"execute_dml", "execute_many"}:
                return method

            def query(*args: Any, **kwargs: Any) -> Any:
                method_calls.append(name)
                if self.fail_next:
                    self.fail_next = False
                    msg = f"HTTP Error: rejected (HTTP {http_code})"
                    raise RuntimeError(msg)
                return method(*args, **kwargs)

            return query

    class _PointFaultAsyncClient(_FaultInjectingAsyncClient):
        def __init__(self, inner: AsyncDuckDBClient) -> None:
            super().__init__(inner)
            self.fail_next = False

        def __getattr__(self, name: str) -> Any:
            if not include_point_methods and name in {"fetch_point_dict", "fetch_point_row"}:
                raise AttributeError(name)
            method = getattr(self._inner, name)
            if not name.startswith("fetch_") and name not in {"execute_dml", "execute_many"}:
                return method

            async def query(*args: Any, **kwargs: Any) -> Any:
                method_calls.append(name)
                if self.fail_next:
                    self.fail_next = False
                    msg = f"HTTP Error: rejected (HTTP {http_code})"
                    raise RuntimeError(msg)
                return await method(*args, **kwargs)

            return query

    secret = DuckDBSecretConfig(
        name=f"{mode}_pt_{http_code}_{include_point_methods}",
        secret_type="http",
        value_provider=recorder,
    )
    proxy: Any = (
        _PointFaultSyncClient(_sync_duckdb_client(":memory:"))
        if mode == "sync"
        else _PointFaultAsyncClient(_async_duckdb_client(":memory:"))
    )
    driver: Any = (
        SyncDuckDBDriver(_duckdb_cfg(secrets=(secret,)), _client=proxy)
        if mode == "sync"
        else AsyncDuckDBDriver(_duckdb_cfg(secrets=(secret,)), _client=proxy)
    )
    expected_dict_method = "fetch_point_dict" if include_point_methods else "fetch_dicts"
    expected_row_method = "fetch_point_row" if include_point_methods else "fetch_rows"
    try:
        await settle(mode, driver.connect())
        assert (driver._fetch_point_dict == driver._fallback_fetch_point_dict) is (not include_point_methods)
        assert (driver._fetch_point_row == driver._fallback_fetch_point_row) is (not include_point_methods)
        await settle(mode, driver.execute("CREATE TABLE pt_retry (id INTEGER, name VARCHAR)"))
        await settle(mode, driver.execute_dml("INSERT INTO pt_retry VALUES (?, ?)", (1, "ok")))

        method_calls.clear()
        proxy.fail_next = True
        assert await settle(mode, driver.select_one("SELECT id, name FROM pt_retry WHERE id = ?", (1,))) == {
            "id": 1,
            "name": "ok",
        }
        assert method_calls == [expected_dict_method, expected_dict_method]
        assert recorder.generation == 2

        method_calls.clear()
        proxy.fail_next = True
        assert await settle(
            mode,
            driver.select_one_or_none("SELECT id, name FROM pt_retry WHERE id = ?", (1,), schema_type=_SingleCallRow),
        ) == _SingleCallRow(id=1, name="ok")
        assert method_calls == [expected_row_method, expected_row_method]
        assert recorder.generation == 3

        method_calls.clear()
        proxy.fail_next = True
        assert await settle(mode, driver.select_value("SELECT name FROM pt_retry WHERE id = ?", (1,))) == "ok"
        assert method_calls == ["fetch_value", "fetch_value"]
        assert recorder.generation == 4

        method_calls.clear()
        assert (
            await settle(mode, driver.select_one_or_none("SELECT id, name FROM pt_retry WHERE id = ?", (99,))) is None
        )
        assert method_calls == [expected_dict_method]
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, driver.select_one("SELECT id, name FROM pt_retry WHERE id = ?", (99,)))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_select_one_decodes_json_with_schema_type(mode: Literal["sync", "async"]) -> None:
    """Point-select fast path (`select_one` / `select_one_or_none`) decodes JSON columns for `schema_type`."""

    class _JsonDocRow(msgspec.Struct):
        id: int
        payload: dict[str, Any] | None

    driver: Any = _sync_duckdb_driver() if mode == "sync" else _async_duckdb_driver()
    try:
        await settle(mode, driver.execute("CREATE TABLE pt_json_docs (id INTEGER, payload JSON)"))
        await settle(
            mode, driver.execute_dml("INSERT INTO pt_json_docs VALUES (?, ?)", (1, '{"tags": ["a", "b"], "n": 2}'))
        )
        await settle(mode, driver.execute_dml("INSERT INTO pt_json_docs VALUES (?, ?)", (2, None)))

        one = await settle(
            mode,
            driver.select_one("SELECT id, payload FROM pt_json_docs WHERE id = ?", (1,), schema_type=_JsonDocRow),
        )
        assert one == _JsonDocRow(id=1, payload={"tags": ["a", "b"], "n": 2})

        opt_hit = await settle(
            mode,
            driver.select_one_or_none(
                "SELECT id, payload FROM pt_json_docs WHERE id = ?",
                (2,),
                schema_type=_JsonDocRow,
            ),
        )
        assert opt_hit == _JsonDocRow(id=2, payload=None)

        opt_miss = await settle(
            mode,
            driver.select_one_or_none(
                "SELECT id, payload FROM pt_json_docs WHERE id = ?",
                (99,),
                schema_type=_JsonDocRow,
            ),
        )
        assert opt_miss is None
    finally:
        await settle(mode, driver.close())


def test_duckdb_named_memory_sharing_and_pool_key(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Named `:memory:<name>` shares state within a process without creating files and resets on last close."""
    monkeypatch.chdir(tmp_path)

    cfg = DuckDBConfig(path=":memory:shared_py")
    assert cfg.pool_key() == ("duckdb", ":memory:shared_py", False)
    assert DuckDBConfig(path=":memory:").pool_key() is None
    assert DuckDBConfig(path="").pool_key() is None

    c1 = _sync_duckdb_client(":memory:shared_py")
    c2 = _sync_duckdb_client(":memory:shared_py")
    other = _sync_duckdb_client(":memory:other_py")
    anon1 = _sync_duckdb_client(":memory:")
    anon2 = _sync_duckdb_client(":memory:")
    try:
        c1.execute("CREATE TABLE t_mem (id INTEGER, label VARCHAR)")
        c1.execute("INSERT INTO t_mem VALUES (1, 'hello')")

        assert c2.fetch_rows("SELECT id, label FROM t_mem")[0] == [(1, "hello")]
        assert list(tmp_path.iterdir()) == []

        with pytest.raises(DatabaseError):
            other.fetch_rows("SELECT * FROM t_mem")

        anon1.execute("CREATE TABLE priv_mem (id INTEGER)")
        with pytest.raises(DatabaseError):
            anon2.fetch_rows("SELECT * FROM priv_mem")

        with pytest.raises(InterfaceError):
            _sync_duckdb_client(":memory:shared_py", read_only=True)

        c1.close()
        assert c2.fetch_rows("SELECT id, label FROM t_mem")[0] == [(1, "hello")]
    finally:
        c1.close()
        c2.close()
        other.close()
        anon1.close()
        anon2.close()

    with _sync_duckdb_client(":memory:shared_py") as reopened, pytest.raises(DatabaseError):
        reopened.fetch_rows("SELECT * FROM t_mem")

    file_path = tmp_path / "persistent.duckdb"
    with _sync_duckdb_client(str(file_path)) as writer:
        writer.execute("CREATE TABLE persisted (id INTEGER)")
        writer.execute("INSERT INTO persisted VALUES (7)")
    assert file_path.exists()
    with _sync_duckdb_client(str(file_path)) as reader:
        assert reader.fetch_rows("SELECT id FROM persisted")[0] == [(7,)]


def _open_store(
    mode: Literal["sync", "async"],
    target: Literal["memory", "file"],
    tmp_path: Path,
    *,
    table_name: str = "vertebra_queue_jobs",
) -> tuple[Any, Any]:
    """Create a real DuckDB driver and queue store for the requested mode and storage target."""
    db_path = ":memory:" if target == "memory" else str(tmp_path / f"queue_{mode}.duckdb")
    config = DuckDBConfig(database=db_path, threads=1, pool_max_size=1)
    if mode == "sync":
        driver = SyncDuckDBDriver(config)
        return driver, SyncDuckDBQueueStore(driver, table_name=table_name)
    async_driver = AsyncDuckDBDriver(config)
    return async_driver, AsyncDuckDBQueueStore(async_driver, table_name=table_name)


async def _close_store(mode: Literal["sync", "async"], store: Any) -> None:
    """Close a sync or async queue store cleanly."""
    if mode == "sync":
        store.close()
    else:
        await store.aclose()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_queue_store_file_persistence(mode: Literal["sync", "async"], tmp_path: Path) -> None:
    """Verify file-backed DuckDB queue stores persist entries across close and reopen."""
    _, writer = _open_store(mode, "file", tmp_path)
    try:
        await settle(mode, writer.ensure_schema())
        await settle(mode, writer.enqueue(QueueEntry(job_id="disk-1", queue="default", task_name="t", payload=b"ok")))
    finally:
        await _close_store(mode, writer)

    _, reader = _open_store(mode, "file", tmp_path)
    try:
        claimed = await settle(mode, reader.claim(["default"], limit=1, worker_id="w-disk"))
        assert [item.job_id for item in claimed] == ["disk-1"]
        renewal = await settle(mode, reader.renew_claims(["disk-1"], worker_id="w-disk", lease_seconds=30.0))
        assert renewal.touched_job_ids == frozenset({"disk-1"})
        assert await settle(mode, reader.ack("disk-1", attempt=1, worker_id="w-disk")) is True
    finally:
        await _close_store(mode, reader)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_queue_store_core_lifecycle(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify schema idempotency, enqueue, claim, ack, nack, release, promote_scheduled, and metadata."""
    _, store = _open_store(mode, "memory", tmp_path)
    try:
        protocol_cls: Any = {"sync": SyncQueueStore, "async": AsyncQueueStore}[mode]
        release_cls: Any = {"sync": SyncQueueReleaseCapable, "async": AsyncQueueReleaseCapable}[mode]
        cancel_cls: Any = {"sync": SyncQueueCancelRequestCapable, "async": AsyncQueueCancelRequestCapable}[mode]
        assert isinstance(store, protocol_cls)
        assert isinstance(store, release_cls)
        assert isinstance(store, cancel_cls)

        await settle(mode, store.ensure_schema())
        await settle(mode, store.ensure_schema())

        assert await settle(mode, store.claim([], worker_id="w1")) == []
        with pytest.raises(ValueError, match="limit"):
            await settle(mode, store.claim(["default"], limit=0, worker_id="w1"))

        low = QueueEntry(
            job_id="job-low",
            queue="default",
            task_name="tasks.low",
            payload=b'{"kind": "low"}',
            priority=1,
            headers={"key": "idem-low"},
            metadata={"tenant": "acme", "nested": {"step": 1}},
        )
        high = QueueEntry(
            job_id="job-high",
            queue="default",
            task_name="tasks.high",
            payload=b'{"kind": "high"}',
            priority=10,
            max_attempts=2,
            headers={"idempotency_key": "idem-high"},
            metadata={"tenant": "globex", "tags": ["urgent"]},
        )
        assert await settle(mode, store.enqueue_many([low, high])) == ["job-low", "job-high"]

        by_key = await settle(mode, store.get_entry_by_key("idem-high", queue="default"))
        assert by_key is not None
        assert by_key.job_id == "job-high"
        assert by_key.metadata == {"tenant": "globex", "tags": ["urgent"]}

        claimed = await settle(mode, store.claim(["default"], limit=1, worker_id="worker-a", lease_seconds=30.0))
        assert len(claimed) == 1
        assert claimed[0].job_id == "job-high"
        assert claimed[0].worker_id == "worker-a"
        assert claimed[0].attempt == 1
        assert claimed[0].metadata == {"tenant": "globex", "tags": ["urgent"]}

        assert await settle(mode, store.release("job-high", attempt=1, worker_id="worker-a")) is True
        released_entry = await settle(mode, store.get_entry("job-high"))
        assert released_entry is not None
        assert released_entry.attempt == 1
        assert released_entry.worker_id is None

        reclaimed = await settle(mode, store.claim_job("job-high", worker_id="worker-b", expected_attempt=1))
        assert reclaimed is not None
        assert reclaimed.worker_id == "worker-b"
        assert reclaimed.attempt == 1

        assert (
            await settle(
                mode,
                store.claim_job("job-low", worker_id="worker-b", expected_attempt=99),
            )
            is None
        )

        assert (
            await settle(
                mode,
                store.nack("job-high", attempt=1, error="transient", retry_delay_s=0.0, worker_id="worker-b"),
            )
            is True
        )
        assert await settle(mode, store.promote_scheduled(limit=10, now_ms=int(time.time() * 1000) + 1000)) >= 1

        attempt_two = await settle(mode, store.claim_job("job-high", worker_id="worker-b", expected_attempt=2))
        assert attempt_two is not None
        assert attempt_two.attempt == 2
        assert (
            await settle(
                mode,
                store.nack("job-high", attempt=2, error="fatal", retry_delay_s=None, worker_id="worker-b"),
            )
            is True
        )
        assert await settle(mode, store.get_entry_status("job-high")) == "dead_letter"

        dead = await settle(mode, store.pop_dead_letter("job-high"))
        assert dead is not None
        assert dead.job_id == "job-high"
        assert dead.error == "fatal"
        assert await settle(mode, store.get_entry("job-high")) is None

        claimed_low = await settle(mode, store.claim(["default"], limit=1, worker_id="worker-c"))
        assert [item.job_id for item in claimed_low] == ["job-low"]
        assert await settle(mode, store.ack("job-low", attempt=1, worker_id="wrong-worker")) is False
        assert await settle(mode, store.ack("job-low", attempt=1, worker_id="worker-c")) is True
        assert await settle(mode, store.get_entry_status("job-low")) == "completed"

        future_ms = int(time.time() * 1000) + 60_000
        scheduled_entry = QueueEntry(
            job_id="job-sched",
            queue="default",
            task_name="tasks.later",
            payload=b"{}",
            scheduled_at_ms=future_ms,
        )
        await settle(mode, store.enqueue(scheduled_entry))
        delay = await settle(mode, store.next_due_delay(["default"]))
        assert delay is not None and delay > 0.0
        assert await settle(mode, store.claim(["default"], limit=5, worker_id="worker-c")) == []

        promoted = await settle(mode, store.promote_scheduled(limit=10, now_ms=future_ms + 1))
        assert promoted == 1
        due = await settle(mode, store.claim(["default"], limit=5, worker_id="worker-c"))
        assert [item.job_id for item in due] == ["job-sched"]
        assert await settle(mode, store.ack("job-sched", attempt=1, worker_id="worker-c")) is True

        listed = await settle(mode, store.list_entries("default", status="completed", limit=10))
        assert {item.job_id for item in listed} == {"job-low", "job-sched"}
        pruned = await settle(mode, store.cleanup_terminal(before_ms=int(time.time() * 1000) + 5000, limit=10))
        assert pruned == 2
    finally:
        await _close_store(mode, store)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_queue_store_cancel_renew_lease_and_identity(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify request_cancel, renew_claims, acquire_lease, reserve_identity, and maintenance paths."""
    driver, store = _open_store(mode, "memory", tmp_path, table_name="custom_queue_jobs")
    try:
        await settle(mode, store.ensure_schema())

        await settle(
            mode,
            store.enqueue(QueueEntry(job_id="c1", queue="work", task_name="tasks.run", payload=b"1")),
        )
        await settle(
            mode,
            store.enqueue(QueueEntry(job_id="c2", queue="work", task_name="tasks.run", payload=b"2")),
        )
        claimed = await settle(mode, store.claim(["work"], limit=2, worker_id="w-main", lease_seconds=30.0))
        assert {item.job_id for item in claimed} == {"c1", "c2"}

        assert await settle(mode, store.request_cancel("c1")) is True
        assert await settle(mode, store.request_cancel("missing-job")) is False

        renewal = await settle(
            mode, store.renew_claims(["c1", "c2", "missing"], worker_id="w-main", lease_seconds=45.0)
        )
        assert renewal == QueueHeartbeatResult(
            touched_job_ids=frozenset({"c1", "c2"}),
            missed_job_ids=frozenset({"missing"}),
            cancel_requested_job_ids=frozenset({"c1"}),
        )

        assert await settle(mode, store.heartbeat(["c2"], worker_id="w-main", lease_seconds=60.0)) == 1
        assert await settle(mode, store.touch_heartbeats(["c2"], heartbeat_at_ms=123456)) == 1
        assert await settle(mode, store.null_heartbeats(["c2"])) == 1
        assert await settle(mode, store.assign_worker("c2", worker_id="w-handoff", attempt=1)) is True
        assert await settle(mode, store.interrupt_task("c2", error="stopped")) is True
        assert await settle(mode, store.get_entry_status("c2")) == "cancelled"

        assert await settle(mode, store.release("c1", attempt=1, worker_id="w-main")) is True
        reclaimed_c1 = await settle(mode, store.claim_job("c1", worker_id="w-next"))
        assert reclaimed_c1 is not None
        after_reclaim = await settle(
            mode,
            store.renew_claims(["c1"], worker_id="w-next", lease_seconds=30.0),
        )
        assert after_reclaim.cancel_requested_job_ids == frozenset()

        now_ms = int(time.time() * 1000)
        await settle(
            mode,
            driver.execute(
                "UPDATE custom_queue_jobs SET lease_until_ms = ? WHERE job_id = ?",
                (now_ms - 5000, "c1"),
            ),
        )
        assert await settle(mode, store.reap_stale()) == 1
        reaped = await settle(mode, store.get_entry("c1"))
        assert reaped is not None
        assert reaped.attempt == 2
        assert reaped.worker_id is None

        await settle(
            mode,
            store.enqueue(
                QueueEntry(
                    job_id="exp-1",
                    queue="work",
                    task_name="tasks.exp",
                    payload=b"x",
                    expires_at_ms=now_ms - 10,
                )
            ),
        )
        assert await settle(mode, store.expire_overdue(now_ms=now_ms, limit=5)) == 1
        assert await settle(mode, store.get_entry_status("exp-1")) == "expired"
        assert await settle(mode, store.cancel("c1")) is True
        assert await settle(mode, store.get_entry_status("c1")) == "cancelled"

        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-2", ttl_seconds=60.0)) is False
        assert await settle(mode, store.release_lease("cron:digest", owner_id="node-2")) is False
        assert await settle(mode, store.release_lease("cron:digest", owner_id="node-1")) is True
        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-2", ttl_seconds=60.0)) is True

        assert (
            await settle(
                mode,
                store.reserve_identity("order:42", job_id="j-42", task_name="tasks.order", ttl_seconds=60.0),
            )
            is None
        )
        existing = await settle(
            mode,
            store.reserve_identity("order:42", job_id="j-43", task_name="tasks.order", ttl_seconds=60.0),
        )
        assert isinstance(existing, QueueReservation)
        assert existing.key == "order:42"
        assert existing.job_id == "j-42"
        assert existing.task_name == "tasks.order"

        assert await settle(mode, store.reset_identity("order:42", expected_job_id="wrong")) is False
        assert await settle(mode, store.reset_identity("order:42", expected_job_id="j-42")) is True
        assert await settle(mode, store.get_reservation("order:42")) is None

        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is False
        assert await settle(mode, store.release_unique_key("uk-1")) is True
        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is True
    finally:
        await _close_store(mode, store)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_queue_store_claim_conflict_retry_reserve_race_and_cancel_task(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify claim retries on DuckDB MVCC conflict, reserve_identity retries on empty read, and cancel_task."""
    driver, store = _open_store(mode, "memory", tmp_path)
    try:
        await settle(mode, store.ensure_schema())
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="d1", queue="default", task_name="t.a", payload=b"1"),
                    QueueEntry(job_id="d2", queue="default", task_name="t.b", payload=b"2"),
                ]
            ),
        )

        class _ConflictProxy:
            def __init__(self, inner: Any) -> None:
                self._inner = inner
                self.conflict_calls = 0
                self.force_empty_select = False

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

            def transaction(self) -> Any:
                return self._inner.transaction()

            def select(self, sql: str, parameters: Any = None) -> Any:
                if self.force_empty_select:
                    if mode == "sync":
                        return []

                    async def _empty() -> list[Any]:
                        return []

                    return _empty()
                if "UPDATE " in sql and self.conflict_calls == 0:
                    self.conflict_calls += 1
                    raise SerializationFailure("TransactionContext Error: Conflict on update")
                return self._inner.select(sql, parameters)

        proxy: Any = _ConflictProxy(driver)
        proxy_store: Any = SyncDuckDBQueueStore(proxy) if mode == "sync" else AsyncDuckDBQueueStore(proxy)
        claimed = await settle(mode, proxy_store.claim(["default"], limit=1, worker_id="w-1", lease_seconds=30.0))
        assert proxy.conflict_calls == 1
        assert [c.job_id for c in claimed] == ["d1"]

        assert await settle(mode, store.cancel_task("d1", include_running=False)) is False
        assert await settle(mode, store.get_entry_status("d1")) == "claimed"
        assert await settle(mode, store.cancel_task("d2", include_running=False)) is True
        assert await settle(mode, store.get_entry_status("d2")) == "cancelled"
        assert await settle(mode, store.cancel_task("d1", include_running=True)) is True
        assert await settle(mode, store.get_entry_status("d1")) == "cancelled"

        proxy.force_empty_select = True
        with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
            await settle(
                mode,
                proxy_store.reserve_identity("race-duck", job_id="j-race", task_name="t.race", ttl_seconds=60.0),
            )
    finally:
        await _close_store(mode, store)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_select_routes_msgspec_struct_and_falls_back(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
    _shared_sync_duckdb: SyncDuckDBDriver,
) -> None:
    """`select(..., schema_type=T)` uses native `fetch_structs` for msgspec.Struct and falls back cleanly."""

    class MetricStruct(msgspec.Struct, frozen=True):
        id: int
        label: str

    @dataclass(frozen=True)
    class MetricData:
        id: int
        label: str

    driver = _shared_sync_duckdb if mode == "sync" else _async_duckdb_driver()
    try:
        fetch_structs_calls = 0
        orig_fetch_structs = driver._fetch_structs

        def _spy_fetch_structs(*args: Any, **kwargs: Any) -> Any:
            nonlocal fetch_structs_calls
            fetch_structs_calls += 1
            return orig_fetch_structs(*args, **kwargs)

        monkeypatch.setattr(driver, "_fetch_structs", _spy_fetch_structs)
        rows = await settle(
            mode,
            driver.select("SELECT 1 AS id, 'x' AS label UNION ALL SELECT 2, 'y' ORDER BY id", schema_type=MetricStruct),
        )
        assert fetch_structs_calls == 1
        assert rows == [MetricStruct(1, "x"), MetricStruct(2, "y")]

        fallback_rows = await settle(
            mode,
            driver.select("SELECT 1 AS id, 'x' AS label, 99 AS extra", schema_type=MetricStruct),
        )
        assert fetch_structs_calls == 2
        assert fallback_rows == [MetricStruct(1, "x")]

        dc_rows = await settle(
            mode,
            driver.select("SELECT 1 AS id, 'x' AS label", schema_type=MetricData),
        )
        assert fetch_structs_calls == 2
        assert dc_rows == [MetricData(1, "x")]
    finally:
        if isinstance(driver, AsyncDuckDBDriver):
            await driver.close()


class _DuckInnerStruct(msgspec.Struct, frozen=True):
    x: int


class _DuckRenamedStruct(msgspec.Struct, frozen=True, rename="camel"):
    item_id: int


class _DuckNestedStruct(msgspec.Struct, frozen=True):
    inner: _DuckInnerStruct


class _DuckStrictStruct(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    id: int


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_select_returning_mismatch_executes_once_and_list_names(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`INSERT ... RETURNING` mismatch executes once and `execute_with_description` honors `list_names=True`."""

    class MetricStruct(msgspec.Struct, frozen=True):
        id: int
        label: str

    driver = _sync_duckdb_driver() if mode == "sync" else _async_duckdb_driver()
    try:
        rows, cols = await settle(mode, driver.execute_with_description("SELECT 1 AS id, 'x' AS label"))
        assert rows == [(1, "x")]
        assert cols == ("id", "label")
        list_rows, list_cols = await settle(
            mode, driver.execute_with_description("SELECT 1 AS id, 'x' AS label", list_names=True)
        )
        assert list_rows == [(1, "x")]
        assert list_cols == ["id", "label"]

        await settle(mode, driver.execute("CREATE TABLE metrics (id INTEGER, label VARCHAR)"))
        fetch_structs_calls: list[bool] = []
        fetch_rows_calls = 0
        orig_fetch_structs = driver._fetch_structs
        orig_fetch_rows = driver._fetch_rows

        def _spy_structs(*args: Any, **kwargs: Any) -> Any:
            fetch_structs_calls.append(bool(kwargs.get("return_raw_on_mismatch")))
            return orig_fetch_structs(*args, **kwargs)

        def _spy_rows(*args: Any, **kwargs: Any) -> Any:
            nonlocal fetch_rows_calls
            fetch_rows_calls += 1
            return orig_fetch_rows(*args, **kwargs)

        monkeypatch.setattr(driver, "_fetch_structs", _spy_structs)
        monkeypatch.setattr(driver, "_fetch_rows", _spy_rows)
        inserted = await settle(
            mode,
            driver.select(
                "INSERT INTO metrics VALUES (1, 'once') RETURNING id, label, 99 AS extra",
                schema_type=MetricStruct,
            ),
        )
        assert inserted == [MetricStruct(1, "once")]
        assert fetch_structs_calls == [True]
        assert fetch_rows_calls == 0
        assert await settle(mode, driver.select_value("SELECT count(*) FROM metrics")) == 1
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("schema_type", "raw_result", "expected"),
    [
        pytest.param(_DuckRenamedStruct, ([(5,)], ("itemId",)), [_DuckRenamedStruct(item_id=5)], id="renamed"),
        pytest.param(
            _DuckNestedStruct,
            ([({"x": 2},)], ("inner",)),
            [_DuckNestedStruct(inner=_DuckInnerStruct(x=2))],
            id="nested",
        ),
        pytest.param(_DuckStrictStruct, ([(8,)], ("id",)), [_DuckStrictStruct(id=8)], id="forbid-unknown"),
    ],
)
async def test_duckdb_select_skips_fetch_structs_for_ineligible_schemas(
    mode: Literal["sync", "async"],
    schema_type: type[Any],
    raw_result: tuple[list[tuple[Any, ...]], tuple[str, ...]],
    expected: list[Any],
    monkeypatch: pytest.MonkeyPatch,
    _shared_sync_duckdb: SyncDuckDBDriver,
) -> None:
    """Renamed, nested, and forbid_unknown_fields structs bypass DuckDB native `fetch_structs`."""
    driver = _shared_sync_duckdb if mode == "sync" else _async_duckdb_driver()
    try:
        rows_calls = 0

        def _forbid_structs(*_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("fetch_structs must not be called")

        def _fake_rows(*_args: Any, **_kwargs: Any) -> Any:
            nonlocal rows_calls
            rows_calls += 1
            if mode == "async":

                async def _coro() -> Any:
                    return raw_result

                return _coro()
            return raw_result

        monkeypatch.setattr(driver, "_fetch_structs", _forbid_structs)
        monkeypatch.setattr(driver, "_fetch_rows", _fake_rows)
        assert await settle(mode, driver.select("SELECT 1", schema_type=schema_type)) == expected
        assert rows_calls == 1
    finally:
        if isinstance(driver, AsyncDuckDBDriver):
            await driver.close()


class _PipelineAbortError(RuntimeError):
    """Sentinel error used to verify nested savepoint rollback."""


class _PipeRow(msgspec.Struct, frozen=True):
    """Typed row struct for verifying pipeline `schema_type` hydration."""

    id: int
    label: str


async def test_duckdb_savepoint_and_nested_transaction_lifecycle() -> None:
    """Sync and async drivers support savepoint creation, partial rollback, release, and nested `transaction()`."""
    sync_driver = _sync_duckdb_driver()
    async_driver = _async_duckdb_driver()
    try:
        sync_driver.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, note VARCHAR)")
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_driver.savepoint("sp_outside_tx")

        with sync_driver.transaction():
            sync_driver.execute("INSERT INTO ledger VALUES (1, 'root')")
            sync_driver.savepoint("sp1")
            sync_driver.execute("INSERT INTO ledger VALUES (2, 'branch_a')")
            sync_driver.rollback_to_savepoint("sp1")
            sync_driver.release_savepoint("sp1")
            with pytest.raises(_PipelineAbortError), sync_driver.transaction():
                sync_driver.execute("INSERT INTO ledger VALUES (3, 'nested_aborted')")
                raise _PipelineAbortError("rollback nested savepoint")
            with sync_driver.transaction():
                sync_driver.execute("INSERT INTO ledger VALUES (4, 'nested_kept')")

        assert sync_driver.execute_tuples("SELECT id, note FROM ledger ORDER BY id") == [
            (1, "root"),
            (4, "nested_kept"),
        ]

        await async_driver.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, note VARCHAR)")
        with pytest.raises((InterfaceError, ProgrammingError)):
            await async_driver.savepoint("sp_outside_tx")

        async with async_driver.transaction():
            await async_driver.execute("INSERT INTO ledger VALUES (10, 'async_root')")
            await async_driver.savepoint("sp_async")
            await async_driver.execute("INSERT INTO ledger VALUES (20, 'async_rolled_back')")
            await async_driver.rollback_to_savepoint("sp_async")
            await async_driver.release_savepoint("sp_async")
            with pytest.raises((NotFoundError, ProgrammingError)):
                await async_driver.rollback_to_savepoint("sp_unknown")
            with pytest.raises(_PipelineAbortError):
                async with async_driver.transaction():
                    await async_driver.execute("INSERT INTO ledger VALUES (30, 'async_nested_aborted')")
                    raise _PipelineAbortError("abort async nested")
            async with async_driver.transaction():
                await async_driver.execute("INSERT INTO ledger VALUES (40, 'async_nested_kept')")

        assert await async_driver.execute_tuples("SELECT id, note FROM ledger ORDER BY id") == [
            (10, "async_root"),
            (40, "async_nested_kept"),
        ]
    finally:
        sync_driver.close()
        await async_driver.close()


async def test_duckdb_secret_escaping_notfound_and_pipeline_schema() -> None:
    """Verify secret SQL escaping, native NotFoundError, and pipeline schema_type."""
    escaped_secret = DuckDBSecretConfig(
        name="s3_escaped",
        secret_type="s3",
        provider="config",
        value={
            "key_id": "kid'quote",
            "secret": "sec'quote",
            "region": "us-east-1",
            "endpoint": "127.0.0.1:9000/a'b",
            "use_ssl": False,
        },
        scope=("s3://bucket-a/", "s3://bucket-b/"),
        persistent=False,
        replace=False,
    ).to_create_secret_sql()
    assert escaped_secret.startswith("CREATE TEMPORARY SECRET IF NOT EXISTS s3_escaped (")
    assert "PROVIDER config" in escaped_secret
    assert "KEY_ID 'kid''quote'" in escaped_secret
    assert "SECRET 'sec''quote'" in escaped_secret
    assert "ENDPOINT '127.0.0.1:9000/a''b'" in escaped_secret
    assert "USE_SSL false" in escaped_secret
    assert "SCOPE ['s3://bucket-a/', 's3://bucket-b/']" in escaped_secret

    mapped = DuckDBSecretConfig.from_mapping(
        {
            "name": "mapped_r2",
            "secret_type": "r2",
            "value": {"key_id": "k1", "secret": "s1", "account_id": "acct1"},
            "scope": ["r2://lake/"],
        }
    )
    assert "ACCOUNT_ID 'acct1'" in mapped.to_create_secret_sql()
    assert "SCOPE 'r2://lake/'" in mapped.to_create_secret_sql()

    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="bad; DROP TABLE x", value={"secret": "s"}).to_create_secret_sql()
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(
            name="valid_name",
            secret_type="S3); DROP TABLE x; --",
            value={"secret": "s"},
        ).to_create_secret_sql()
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="valid_name", value={"secret": "line1\nline2"}).to_create_secret_sql()
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="valid_name", value={"bad;key": "v"}).to_create_secret_sql()

    sync_driver = _sync_duckdb_driver()
    async_driver = _async_duckdb_driver()
    try:
        sync_driver.execute("CREATE TABLE typed_rows (id INTEGER, label VARCHAR, payload VARCHAR)")
        sync_driver.execute("INSERT INTO typed_rows VALUES (?, ?, ?)", (1, "alpha", (10, 20)))

        assert sync_driver._client is not None
        assert async_driver._client is not None
        with pytest.raises(NotFoundError):
            sync_driver.select_one("SELECT id FROM typed_rows WHERE id = 999")
        with pytest.raises(NotFoundError):
            sync_driver.select_value("SELECT id FROM typed_rows WHERE id = 999")
        with pytest.raises(NotFoundError):
            await async_driver.select_one("SELECT 1 WHERE 1 = 0")
        with pytest.raises(NotFoundError):
            await async_driver.select_value("SELECT 1 WHERE 1 = 0")

        with sync_driver.pipeline() as pipe:
            pipe.select("SELECT id, label FROM typed_rows ORDER BY id", schema_type=_PipeRow)
            typed_sync = pipe.results()
        assert typed_sync == [[_PipeRow(id=1, label="alpha")]]

        await async_driver.execute("CREATE TABLE typed_rows (id INTEGER, label VARCHAR)")
        await async_driver.execute("INSERT INTO typed_rows VALUES (?, ?)", (2, "beta"))
        async with async_driver.pipeline() as apipe:
            apipe.select("SELECT id, label FROM typed_rows ORDER BY id", schema_type=_PipeRow)
            typed_async = await apipe.results()
        assert typed_async == [[_PipeRow(id=2, label="beta")]]

        gen = sync_driver.stream_arrow_batches("SELECT range AS v FROM range(10)", batch_size=2)
        first_batch = next(gen)
        assert len(first_batch) == 2
        gen.close()

        agen = async_driver.stream_arrow_batches("SELECT range AS v FROM range(10)", batch_size=2)
        afirst_batch = await agen.__anext__()
        assert len(afirst_batch) == 2
        await agen.aclose()
    finally:
        sync_driver.close()
        await async_driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_native_load_from_arrow_requires_an_existing_table_by_default(
    mode: Literal["sync", "async"],
) -> None:
    """The native client creates a missing table only when asked, like the Python driver."""
    client: Any = _sync_duckdb_client(":memory:") if mode == "sync" else _async_duckdb_client(":memory:")
    table = pa.table({"id": [1, 2]})
    try:
        with pytest.raises(DatabaseError, match="missing_items"):
            await settle(mode, client.load_from_arrow("missing_items", table))
        assert await settle(mode, client.load_from_arrow("missing_items", table, create_if_missing=True)) == 2
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize(
    ("mode", "failure_stage"),
    [
        ("sync", "provider"),
        ("sync", "execute"),
        ("async", "provider"),
    ],
)
async def test_duckdb_optional_secret_refresh_logs_debug_without_secret_value(
    mode: Literal["sync", "async"],
    failure_stage: Literal["provider", "execute"],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Optional secret refresh failures log at DEBUG with exc_info and never leak the secret value."""
    secret_value = "super-secret-bearer-token-value-999"

    def _provider() -> dict[str, str]:
        if failure_stage == "provider":
            msg = "provider unavailable"
            raise RuntimeError(msg)
        return {"bearer_token": secret_value}

    secret = DuckDBSecretConfig(
        name="opt_refresh_secret",
        secret_type="http",
        value_provider=_provider,
        required=False,
    )
    raw_client: Any = _sync_duckdb_client(":memory:") if mode == "sync" else _async_duckdb_client(":memory:")

    class _FailingExecuteClient:
        def __getattr__(self, name: str) -> Any:
            return getattr(raw_client, name)

        def execute(self, sql: str, params: Any = None) -> Any:
            msg = "ddl failed"
            raise RuntimeError(msg)

    target_client: Any = _FailingExecuteClient() if failure_stage == "execute" else raw_client
    driver_cls: Any = SyncDuckDBDriver if mode == "sync" else AsyncDuckDBDriver
    with caplog.at_level(logging.DEBUG, logger="vertebra.db.adapters.duckdb.driver"):
        driver = driver_cls(_duckdb_cfg(secrets=(secret,)), _client=target_client)
        try:
            await settle(mode, driver.connect())
        finally:
            await settle(mode, driver.close())

    debug_records = [
        rec
        for rec in caplog.records
        if rec.levelno == logging.DEBUG and "opt_refresh_secret" in rec.getMessage() and rec.exc_info is not None
    ]
    assert len(debug_records) >= 1
    assert secret_value not in caplog.text
