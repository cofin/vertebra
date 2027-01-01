"""Unit tests for the SQLSpec ``AdapterLitestarStore`` base class."""

import gc
import threading
import weakref
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal

import pytest

from vertebra.extensions.sqlspec.adapters.postgres.litestar import PostgresLitestarStore
from vertebra.extensions.sqlspec.adapters.sqlite.litestar import SQLiteLitestarStore
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore


async def test_litestar_adapter_store_branches(mode: Literal["sync", "async"], monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise AdapterLitestarStore CRUD, expiry, renewal, table-missing, and reconcile paths."""
    is_async = mode == "async"
    now = datetime.now(UTC)
    future = now + timedelta(seconds=120)
    past = now - timedelta(seconds=60)

    driver = _FakeDriver(is_async=is_async, one_row={"data": b"payload", "expires_at": future})
    cfg = _FakeConfig(driver, is_async=is_async)
    monkeypatch.setattr(_ConcreteLitestarStore, "_use_threadpool_for_sync", False)
    store = _ConcreteLitestarStore(cfg)

    assert len(store.downgrade_drops()) == 1
    await store.create_table()
    assert len(driver.scripts) == 1

    monkeypatch.setattr(_ConcreteLitestarStore, "_create_uses_script", False)
    await store.create_table()
    assert any("CREATE TABLE sessions" in sql for sql, _ in driver.executed)

    assert await store.get("k1", renew_for=60) == b"payload"
    assert any("UPDATE sessions SET expires_at" in sql for sql, _ in driver.executed)

    monkeypatch.setattr(_ConcreteLitestarStore, "_check_expiry_in_python", True)
    monkeypatch.setattr(_ConcreteLitestarStore, "_separate_write_session_on_get", True)
    driver.one_row = {"data": b"expired", "expires_at": past}
    assert await store.get("k1") is None
    assert any("DELETE FROM sessions WHERE id" in sql for sql, _ in driver.executed)

    driver.one_row = {"data": b"fresh", "expires_at": future}
    assert await store.get("k1", renew_for=30) == b"fresh"

    await store.set("k2", "hello", expires_in=60)
    await store.delete("k2")
    await store.delete_all()

    driver.one_row = {"expires_at": future}
    assert await store.exists("k2") is True
    driver.one_row = {"expires_at": past}
    assert await store.exists("k2") is False
    driver.one_row = None
    assert await store.exists("k2") is False

    monkeypatch.setattr(_ConcreteLitestarStore, "_uses_select_value", True)
    driver.value_or_none = future.isoformat()
    assert await store.exists("k2") is True
    remaining = await store.expires_in("k2")
    assert remaining is not None and remaining > 0

    driver.value_or_none = past.isoformat()
    assert await store.expires_in("k2") == 0

    driver.select_rows = [("k1",), ("k2",)]
    monkeypatch.setattr(_ConcreteLitestarStore, "_delete_expired_uses_select", True)
    assert await store.delete_expired() == 2

    monkeypatch.setattr(_ConcreteLitestarStore, "_delete_expired_uses_select", False)
    driver.execute_result = SimpleNamespace(rows_affected=3)
    assert await store.delete_expired() == 3

    driver.execute_error = RuntimeError("missing_table")
    assert await store.get("k2") is None
    await store.delete("k2")
    await store.delete_all()
    assert await store.exists("k2") is False
    assert await store.expires_in("k2") is None
    assert await store.delete_expired() == 0

    driver.execute_error = RuntimeError("fatal_db_error")
    with pytest.raises(RuntimeError, match="fatal_db_error"):
        await store.get("k2")

    assert store._coerce_bytes(None) == b""
    assert store._coerce_bytes(bytearray(b"ab")) == b"ab"
    assert store._coerce_bytes(memoryview(b"cd")) == b"cd"
    assert store._coerce_bytes("ef") == b"ef"
    assert store._row_value(("a", "b"), "col", 1) == "b"
    assert store._decode_expires_at(None) is None
    decoded_dt = store._decode_expires_at(datetime(2026, 1, 1, 0, 0, 0))
    assert decoded_dt is not None
    assert decoded_dt.tzinfo == UTC

    rec_drv = _FakeDriver(is_async=is_async, indexes=[])
    if is_async:
        await store.reconcile_companion_objects_async(rec_drv)
    else:
        store.reconcile_companion_objects_sync(rec_drv)
    assert len(rec_drv.scripts) == 1


class _FakeDataDictionary:
    """Sync/async data dictionary stub returning configured indexes."""

    def __init__(self, indexes: list[dict[str, Any]], *, is_async: bool) -> None:
        self._indexes = indexes
        self._is_async = is_async

    def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> Any:
        del table, schema
        if self._is_async:
            return self._get_indexes_async()
        return list(self._indexes)

    async def _get_indexes_async(self) -> list[dict[str, Any]]:
        return list(self._indexes)


class _FakeDriver:
    """Sync/async recording SQLSpec driver double for Litestar store tests."""

    def __init__(
        self,
        *,
        is_async: bool,
        select_rows: list[Any] | None = None,
        one_row: Any = None,
        value_or_none: Any = None,
        execute_result: Any = None,
        execute_error: Exception | None = None,
        indexes: list[dict[str, Any]] | None = None,
    ) -> None:
        self._is_async = is_async
        self.select_rows = list(select_rows or [])
        self.one_row = one_row
        self.value_or_none = value_or_none
        self.execute_result = execute_result if execute_result is not None else SimpleNamespace(rows_affected=1)
        self.execute_error = execute_error
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.scripts: list[str] = []
        self.commits = 0
        self.rollbacks = 0
        self.data_dictionary = _FakeDataDictionary(list(indexes or []), is_async=is_async)

    def execute(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._execute_async(sql, *params)
        return self._execute_sync(sql, *params)

    def execute_script(self, sql: str) -> Any:
        if self._is_async:
            return self._execute_script_async(sql)
        self.scripts.append(sql)
        return None

    def select(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_async(sql, *params)
        self.executed.append((sql, params))
        return list(self.select_rows)

    def select_one_or_none(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_one_async(sql, *params)
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.one_row

    def select_value_or_none(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_value_async(sql, *params)
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.value_or_none

    def commit(self) -> Any:
        if self._is_async:
            return self._commit_async()
        self.commits += 1
        return None

    def rollback(self) -> Any:
        if self._is_async:
            return self._rollback_async()
        self.rollbacks += 1
        return None

    def _execute_sync(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.execute_result

    async def _execute_async(self, sql: str, *params: Any) -> Any:
        return self._execute_sync(sql, *params)

    async def _execute_script_async(self, sql: str) -> None:
        self.scripts.append(sql)

    async def _select_async(self, sql: str, *params: Any) -> list[Any]:
        self.executed.append((sql, params))
        return list(self.select_rows)

    async def _select_one_async(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.one_row

    async def _select_value_async(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.value_or_none

    async def _commit_async(self) -> None:
        self.commits += 1

    async def _rollback_async(self) -> None:
        self.rollbacks += 1


class _FakeConfig:
    """Sync/async SQLSpec config double providing sessions and extension config."""

    def __init__(self, driver: _FakeDriver, *, is_async: bool) -> None:
        self.driver = driver
        self.is_async = is_async
        self.extension_config: dict[str, Any] = {}
        self.connection_config: dict[str, Any] = {}

    def provide_session(self, **_kwargs: Any) -> Any:
        if self.is_async:
            return self._async_session()
        return self._sync_session()

    @contextmanager
    def _sync_session(self) -> Iterator[_FakeDriver]:
        yield self.driver

    @asynccontextmanager
    async def _async_session(self) -> AsyncIterator[_FakeDriver]:
        yield self.driver


class _ConcreteLitestarStore(AdapterLitestarStore):
    """Concrete AdapterLitestarStore subclass exercising all base class hooks."""

    _table_missing_token = "missing_table"

    def get_companion_indexes(self) -> list[Any]:
        return [
            SimpleNamespace(
                name="idx_sessions_exp",
                table="sessions",
                schema=None,
                ddl="CREATE INDEX idx_sessions_exp ON sessions (expires_at)",
            )
        ]

    def _table_ddl(self) -> str:
        return "CREATE TABLE sessions (id TEXT PRIMARY KEY, data BLOB, expires_at TIMESTAMP)"

    def _drop_table_sql(self) -> list[str]:
        return ["DROP TABLE IF EXISTS sessions"]

    def _get_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return "SELECT data, expires_at FROM sessions WHERE id = ?", (key,)

    def _renew_query(self, key: str, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        return "UPDATE sessions SET expires_at = ? WHERE id = ?", (encoded_expires_at, key)

    def _set_query(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        return "UPSERT sessions VALUES (?, ?, ?)", (key, data, encoded_expires_at)

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return "DELETE FROM sessions WHERE id = ?", (key,)

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        return "DELETE FROM sessions", ()

    def _exists_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return "SELECT expires_at FROM sessions WHERE id = ?", (key,)

    def _expires_in_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return "SELECT expires_at FROM sessions WHERE id = ?", (key,)

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        return "DELETE FROM sessions WHERE expires_at <= ?", (now,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return self._table_missing_token in str(exc)


def test_sqlite_litestar_store_tracks_configured_drivers_with_weakset() -> None:
    """SQLiteLitestarStore tracks PRAGMA-configured drivers via WeakSet without retaining strong refs."""

    class _WeakRefDriver:
        def __init__(self) -> None:
            self.pragmas: list[str] = []

        def execute_script(self, sql: str) -> None:
            self.pragmas.append(sql)

        def execute(self, sql: str, *_args: Any) -> None:
            self.pragmas.append(sql)

    cfg = SimpleNamespace(
        extension_config={"litestar": {"pragma_profile": True}},
        provide_session=lambda: None,
    )
    store = SQLiteLitestarStore(cfg)
    driver = _WeakRefDriver()
    ref = weakref.ref(driver)

    store.prepare_schema_sync(driver)
    initial_count = len(driver.pragmas)
    assert initial_count > 0
    store.prepare_schema_sync(driver)
    assert len(driver.pragmas) == initial_count

    del driver
    gc.collect()
    assert ref() is None
    assert len(store._configured_drivers) == 0


async def test_permanent_key_not_renewed_on_python_expiry_store(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Permanent sessions (expires_at IS NULL) stay permanent when get() passes renew_for."""
    is_async = mode == "async"
    driver = _FakeDriver(is_async=is_async, one_row={"data": b"v", "expires_at": None})
    cfg = _FakeConfig(driver, is_async=is_async)
    monkeypatch.setattr(_ConcreteLitestarStore, "_use_threadpool_for_sync", False)
    monkeypatch.setattr(_ConcreteLitestarStore, "_check_expiry_in_python", True)
    store = _ConcreteLitestarStore(cfg)

    await store.set("k", b"v", expires_in=None)
    assert driver.executed[-1][1][2] is None

    assert await store.get("k", renew_for=60) == b"v"
    assert not any("UPDATE sessions SET expires_at" in sql for sql, _ in driver.executed)


async def test_separate_write_session_prepares_driver(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Separate write sessions opened during get() run driver preparation before executing."""
    is_async = mode == "async"
    past = datetime.now(UTC) - timedelta(seconds=60)
    read_driver = _FakeDriver(is_async=is_async, one_row={"data": b"old", "expires_at": past})
    write_driver = _FakeDriver(is_async=is_async)
    prepared: list[Any] = []
    session_drivers = iter((read_driver, write_driver))

    class _SplitConfig:
        def __init__(self) -> None:
            self.is_async = is_async
            self.extension_config: dict[str, Any] = {}

        def provide_session(self, **_kwargs: Any) -> Any:
            drv = next(session_drivers)
            return self._async_session(drv) if is_async else self._sync_session(drv)

        @contextmanager
        def _sync_session(self, drv: _FakeDriver) -> Iterator[_FakeDriver]:
            yield drv

        @asynccontextmanager
        async def _async_session(self, drv: _FakeDriver) -> AsyncIterator[_FakeDriver]:
            yield drv

    class _PreparingStore(_ConcreteLitestarStore):
        def _prepare_driver_sync(self, driver: Any) -> None:
            prepared.append(driver)

        async def _prepare_driver_async(self, driver: Any) -> None:
            prepared.append(driver)

    monkeypatch.setattr(_PreparingStore, "_use_threadpool_for_sync", False)
    monkeypatch.setattr(_PreparingStore, "_check_expiry_in_python", True)
    monkeypatch.setattr(_PreparingStore, "_separate_write_session_on_get", True)
    store = _PreparingStore(_SplitConfig())

    assert await store.get("expired-key") is None
    assert prepared == [read_driver, write_driver]
    assert any("DELETE FROM sessions WHERE id" in sql for sql, _ in write_driver.executed)


async def test_postgres_litestar_store_offloads_sync_config() -> None:
    """PostgresLitestarStore executes sync config queries on a worker thread."""
    main_tid = threading.get_ident()
    observed_tids: list[int] = []

    class _RecordingThreadDriver(_FakeDriver):
        def select_one_or_none(self, sql: str, *params: Any) -> Any:
            observed_tids.append(threading.get_ident())
            return super().select_one_or_none(sql, *params)

    driver = _RecordingThreadDriver(is_async=False, one_row={"data": b"pg-val", "expires_at": None})
    cfg = _FakeConfig(driver, is_async=False)
    store = PostgresLitestarStore(cfg)

    assert await store.get("pg-key") == b"pg-val"
    assert len(observed_tids) == 1
    assert observed_tids[0] != main_tid


@pytest.mark.parametrize(
    ("conn_cfg", "expected_offload"),
    [
        ({"database": "/tmp/vertebra_session_store.db"}, True),
        ({"database": ":memory:"}, False),
        ({"database": ""}, False),
        ({"database": "file:memdb1?mode=memory&cache=shared"}, False),
        ({"database": ":memory:", "check_same_thread": False}, True),
    ],
    ids=[
        "file-backed",
        "colon-memory",
        "empty-path",
        "mode-memory-uri",
        "memory-check-same-thread-false",
    ],
)
async def test_sqlite_litestar_store_sync_offload_policy(
    conn_cfg: dict[str, Any],
    expected_offload: bool,
) -> None:
    """SQLiteLitestarStore offloads file-backed DBs and keeps single-thread in-memory DBs inline."""
    main_tid = threading.get_ident()
    observed_tids: list[int] = []

    class _RecordingThreadDriver(_FakeDriver):
        def select_one_or_none(self, sql: str, *params: Any) -> Any:
            observed_tids.append(threading.get_ident())
            return super().select_one_or_none(sql, *params)

    driver = _RecordingThreadDriver(is_async=False, one_row={"data": b"sq-val", "expires_at": None})
    cfg = _FakeConfig(driver, is_async=False)
    cfg.connection_config = conn_cfg
    store = SQLiteLitestarStore(cfg)

    assert store._should_use_threadpool_for_sync() is expected_offload
    assert await store.get("sq-key") == b"sq-val"
    assert len(observed_tids) == 1
    assert (observed_tids[0] != main_tid) is expected_offload


async def test_borrowed_store_session_skips_commit(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Borrowed request-scoped store sessions (owned=False) do not commit on write."""
    is_async = mode == "async"
    driver = _FakeDriver(
        is_async=is_async, one_row={"data": b"v", "expires_at": datetime.now(UTC) + timedelta(minutes=5)}
    )
    cfg = _FakeConfig(driver, is_async=is_async)
    monkeypatch.setattr(_ConcreteLitestarStore, "_use_threadpool_for_sync", False)
    store = _ConcreteLitestarStore(cfg)

    @asynccontextmanager
    async def _borrowed_async() -> AsyncIterator[Any]:
        yield SimpleNamespace(session=driver, owned=False)

    @contextmanager
    def _borrowed_sync() -> Iterator[Any]:
        yield SimpleNamespace(session=driver, owned=False)

    monkeypatch.setattr(store, "_store_session", _borrowed_async)
    monkeypatch.setattr(store, "_store_session_sync", _borrowed_sync)

    await store.set("k", b"v", expires_in=60)
    assert await store.get("k", renew_for=60) == b"v"
    await store.delete("k")
    await store.delete_all()
    assert await store.delete_expired() == 1
    assert driver.commits == 0
