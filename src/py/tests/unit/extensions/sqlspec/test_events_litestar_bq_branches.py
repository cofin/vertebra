"""Branch-coverage tests for SQLSpec Postgres/Oracle events, Litestar store, and BigQuery core."""

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, Literal, cast

import pytest
from sqlspec.core import SQL, TypedParameter
from sqlspec.exceptions import (
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
    IntegrityError,
    MigrationError,
    NotFoundError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLParsingError,
    SQLSpecError,
)
from sqlspec.extensions.events import MAX_NOTIFY_BYTES, encode_notify_payload

from tests._support import settle
from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    NotSupportedError,
)
from vertebra.db.adapters.bigquery import BigQueryConfig
from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.sqlspec.adapters.bigquery import core as bq_core
from vertebra.extensions.sqlspec.adapters.oracle import events as oracle_events
from vertebra.extensions.sqlspec.adapters.postgres import events as pg_events
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore
from vertebra.typing import ImproperConfigurationError


class _FakeDriver:
    """Sync/async recording SQLSpec driver double for event store and Litestar store tests."""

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
        version: Any = None,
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
        self._indexes = list(indexes or [])
        self._version = version
        self.data_dictionary = _FakeDataDictionary(self._indexes, self._version, is_async=is_async)

    def execute(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._execute_async(sql, *params)
        return self._execute_sync(sql, *params)

    def _execute_sync(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.execute_result

    async def _execute_async(self, sql: str, *params: Any) -> Any:
        return self._execute_sync(sql, *params)

    def execute_script(self, sql: str) -> Any:
        if self._is_async:
            return self._execute_script_async(sql)
        self.scripts.append(sql)
        return None

    async def _execute_script_async(self, sql: str) -> None:
        self.scripts.append(sql)

    def select(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_async(sql, *params)
        self.executed.append((sql, params))
        return list(self.select_rows)

    async def _select_async(self, sql: str, *params: Any) -> list[Any]:
        self.executed.append((sql, params))
        return list(self.select_rows)

    def select_one_or_none(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_one_async(sql, *params)
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.one_row

    async def _select_one_async(self, sql: str, *params: Any) -> Any:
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

    async def _select_value_async(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.value_or_none

    def commit(self) -> Any:
        if self._is_async:
            return self._commit_async()
        self.commits += 1
        return None

    async def _commit_async(self) -> None:
        self.commits += 1

    def rollback(self) -> Any:
        if self._is_async:
            return self._rollback_async()
        self.rollbacks += 1
        return None

    async def _rollback_async(self) -> None:
        self.rollbacks += 1


class _FakeDataDictionary:
    """Sync/async data dictionary stub returning indexes and database version."""

    def __init__(self, indexes: list[dict[str, Any]], version: Any, *, is_async: bool) -> None:
        self._indexes = indexes
        self._version = version
        self._is_async = is_async

    def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> Any:
        del table, schema
        if self._is_async:
            return self._get_indexes_async()
        return list(self._indexes)

    async def _get_indexes_async(self) -> list[dict[str, Any]]:
        return list(self._indexes)

    def get_version(self, _driver: Any) -> Any:
        if self._is_async:
            return self._get_version_async()
        return self._version

    async def _get_version_async(self) -> Any:
        return self._version


class _FakeConfig:
    """Sync/async SQLSpec config double providing sessions and extension config."""

    def __init__(
        self,
        driver: _FakeDriver,
        *,
        is_async: bool,
        extension_config: dict[str, Any] | None = None,
        version_cache: Any = None,
    ) -> None:
        self.driver = driver
        self.is_async = is_async
        self.extension_config = extension_config or {}
        self._oracle_version_cache = version_cache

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


class _FakeSyncNotificationSource:
    """In-memory synchronous notification source double."""

    def __init__(
        self,
        events: list[Any] | None = None,
        *,
        listen_error: Exception | None = None,
        use_publish_aq: bool = False,
    ) -> None:
        self.subscribed: list[str] = []
        self.published: list[tuple[str, str]] = []
        self._events = list(events or [])
        self._listen_error = listen_error
        self.closed = False
        if not use_publish_aq:
            self.publish = self._publish_impl
        else:
            self.publish_aq = self._publish_impl

    def _publish_impl(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))

    def subscribe(self, channels: list[str]) -> None:
        self.subscribed.extend(channels)

    def listen(self) -> Iterator[Any]:
        if self._listen_error is not None:
            raise self._listen_error
        yield from self._events

    def close(self) -> None:
        self.closed = True


class _FakeAsyncNotificationSource:
    """In-memory asynchronous notification source double."""

    def __init__(
        self,
        events: list[Any] | None = None,
        *,
        listen_error: Exception | None = None,
        use_publish_aq: bool = False,
    ) -> None:
        self.subscribed: list[str] = []
        self.published: list[tuple[str, str]] = []
        self._events = list(events or [])
        self._listen_error = listen_error
        self.closed = False
        if not use_publish_aq:
            self.publish = self._publish_impl
        else:
            self.publish_aq = self._publish_impl

    async def _publish_impl(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))

    async def subscribe(self, channels: list[str]) -> None:
        self.subscribed.extend(channels)

    async def listen(self) -> AsyncIterator[Any]:
        if self._listen_error is not None:
            raise self._listen_error
        for ev in self._events:
            yield ev

    async def aclose(self) -> None:
        self.closed = True


class _FakeTxSession:
    """Transaction handle recording commit and rollback calls."""

    def __init__(self, *, is_async: bool) -> None:
        self._is_async = is_async
        self.commits = 0
        self.rollbacks = 0

    def commit(self) -> Any:
        if self._is_async:
            return self._commit_async()
        self.commits += 1
        return None

    async def _commit_async(self) -> None:
        self.commits += 1

    def rollback(self) -> Any:
        if self._is_async:
            return self._rollback_async()
        self.rollbacks += 1
        return None

    async def _rollback_async(self) -> None:
        self.rollbacks += 1


class _MemoryVersionCache:
    """Simple mutable Oracle version cache for queue store tests."""

    def __init__(self, version: Any = None, *, resolved: bool = False, compatible_major: int | None = None) -> None:
        self.version = version
        self.resolved = resolved
        self.compatible_major = compatible_major

    def set(self, version: Any) -> None:
        self.version = version
        self.resolved = True


class _ConcreteLitestarStore(AdapterLitestarStore):
    """Concrete AdapterLitestarStore subclass exercising all base class hooks."""

    _table_missing_token = "missing_table"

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

    def get_companion_indexes(self) -> list[Any]:
        return [
            SimpleNamespace(
                name="idx_sessions_exp",
                table="sessions",
                schema=None,
                ddl="CREATE INDEX idx_sessions_exp ON sessions (expires_at)",
            )
        ]


async def test_postgres_event_queue_store_ddl_and_reconcile(mode: Literal["sync", "async"]) -> None:
    """Exercise PostgresEventQueueStore DDL, storage params, schema targets, and companion reconcile."""
    is_async = mode == "async"
    driver = _FakeDriver(is_async=is_async, indexes=[])
    cfg = _FakeConfig(
        driver,
        is_async=is_async,
        extension_config={
            "events": {
                "queue_table": "app_schema.events_queue",
                "fillfactor": 75,
                "autovacuum_vacuum_scale_factor": 0.04,
            }
        },
    )
    store = pg_events.PostgresEventQueueStore(cast("Any", cfg))

    create_stmts = store.create_statements()
    assert len(create_stmts) == 2
    assert "CREATE TABLE IF NOT EXISTS" in create_stmts[0]
    assert "fillfactor" in create_stmts[0]
    assert "WHERE status = 'pending'" in create_stmts[1]
    assert len(store.drop_statements()) == 2
    assert len(store.downgrade_drops()) == 2
    assert len(store.get_schema_targets()) == 1
    assert store._column_types() == ("JSONB", "JSONB", "TIMESTAMPTZ")
    assert store._string_type(32) == "VARCHAR(32)"
    assert store._index_existence_target() == ("app_schema", "events_queue")
    assert store._wrap_create_statement("CREATE INDEX x", "index") == "CREATE INDEX x"

    reconcile_fn = store.reconcile_companion_objects_async if is_async else store.reconcile_companion_objects_sync
    await settle(mode, reconcile_fn(driver))
    assert len(driver.scripts) == 1

    driver_existing = _FakeDriver(
        is_async=is_async,
        indexes=[{"table_name": "events_queue", "index_name": store._index_name(), "schema_name": "app_schema"}],
    )
    await settle(mode, reconcile_fn(driver_existing))
    assert driver_existing.scripts == []


async def test_postgres_events_backend_inline_spill_ack_nack_and_errors(mode: Literal["sync", "async"]) -> None:
    """Exercise Postgres sync/async events backends across inline notify, spill hydration, ack/nack, and errors."""
    is_async = mode == "async"
    now = datetime.now(UTC)
    inline_ev = SimpleNamespace(
        channel="orders",
        payload=encode_notify_payload("ev-inline", {"ok": True}, {"src": "unit"}),
        sender_id="1",
    )
    spill_ev = SimpleNamespace(
        channel="orders",
        payload=pg_events._encode_spill_wakeup("ev-spill"),
        sender_id="1",
    )
    driver = _FakeDriver(
        is_async=is_async,
        one_row={
            "event_id": "ev-spill",
            "channel": "orders",
            "payload_json": '{"big": true}',
            "metadata_json": '{"trace": 1}',
            "attempts": 0,
            "available_at": now,
            "created_at": now,
        },
    )
    cfg = _FakeConfig(driver, is_async=is_async)
    source: Any = (
        _FakeAsyncNotificationSource([inline_ev, spill_ev])
        if is_async
        else _FakeSyncNotificationSource([inline_ev, spill_ev])
    )
    backend: Any = (
        pg_events.PostgresAsyncEventsBackend(cast("Any", cfg), source=source)
        if is_async
        else pg_events.PostgresSyncEventsBackend(cast("Any", cfg), source=source)
    )

    ids = await settle(mode, backend.publish_many([("orders", {"k": 1}, None)]))
    assert len(ids) == 1
    assert len(source.published) == 1

    oversized_id = await settle(mode, backend.publish("orders", {"blob": "x" * (MAX_NOTIFY_BYTES + 256)}, {"m": 1}))
    assert oversized_id
    assert any("INSERT INTO" in sql for sql, _ in driver.executed)

    msg_inline = await settle(mode, backend.dequeue("orders", 0.05))
    assert msg_inline is not None
    assert msg_inline.event_id == "ev-inline"

    await settle(mode, backend.nack("unknown-id"))
    await settle(mode, backend.nack("ev-inline"))
    redelivered = await settle(mode, backend.dequeue("orders", 0.05))
    assert redelivered is not None
    assert redelivered.attempts == 2
    await settle(mode, backend.ack("ev-inline"))

    msg_spill = await settle(mode, backend.dequeue("orders", 0.05))
    assert msg_spill is not None
    assert msg_spill.event_id == "ev-spill"
    assert msg_spill.payload == {"big": True}
    await settle(mode, backend.ack("ev-spill"))
    assert any("SET status = 'acked'" in sql for sql, _ in driver.executed)

    driver.execute_error = RuntimeError('relation "sqlspec_event_queue" does not exist')
    await settle(mode, backend.ack("ev-missing-table"))

    driver.execute_error = RuntimeError("connection lost")
    with pytest.raises(RuntimeError, match="connection lost"):
        await settle(mode, backend.ack("ev-err"))

    await settle(mode, backend.shutdown())
    assert await settle(mode, backend.dequeue("orders", 0.0)) is None
    with pytest.raises(RuntimeError, match="shut down"):
        await settle(mode, backend.publish("orders", {"a": 1}, None))

    err_source: Any = (
        _FakeAsyncNotificationSource(listen_error=RuntimeError("pg listen failed"))
        if is_async
        else _FakeSyncNotificationSource(listen_error=RuntimeError("pg listen failed"))
    )
    err_backend: Any = (
        pg_events.PostgresAsyncEventsBackend(
            cast("Any", _FakeConfig(_FakeDriver(is_async=is_async), is_async=is_async)), source=err_source
        )
        if is_async
        else pg_events.PostgresSyncEventsBackend(
            cast("Any", _FakeConfig(_FakeDriver(is_async=is_async), is_async=is_async)), source=err_source
        )
    )
    with pytest.raises(RuntimeError, match="pg listen failed"):
        await settle(mode, err_backend.dequeue("orders", 0.05))
    await settle(mode, err_backend.shutdown())


def test_postgres_event_helpers_edge_cases() -> None:
    """Exercise Postgres spill marker, row conversion, and notify payload decode helpers."""
    assert pg_events._decode_spill_marker({"__vtb_spilled__": True, "event_id": "abc"}) == "abc"
    assert pg_events._decode_spill_marker(bytearray(pg_events._encode_spill_wakeup("xyz").encode("utf-8"))) == "xyz"
    assert pg_events._decode_spill_marker("not-json") is None
    assert pg_events._decode_spill_marker(123) is None

    now = datetime.now(UTC)
    row_msg = pg_events._row_to_event_message(("id1", "", "42", None, 2, now, now), "fallback_ch")
    assert row_msg.channel == "fallback_ch"
    assert row_msg.payload == {"value": 42}
    assert row_msg.attempts == 3

    dict_msg = pg_events._decode_pg_notify_event("ch", {"event_id": "e1", "payload": [1, 2], "metadata": "bad"})
    assert dict_msg.payload == {"value": [1, 2]}
    assert dict_msg.metadata is None


async def test_oracle_event_queue_store_and_native_reconcile(mode: Literal["sync", "async"]) -> None:
    """Exercise OracleEventQueueStore DDL, version cache, target validation, and AQ/TxEventQ reconcile."""
    is_async = mode == "async"
    ver23 = SimpleNamespace(major=23)
    cache = _MemoryVersionCache()
    driver = _FakeDriver(is_async=is_async, version=ver23, indexes=[])
    cfg = _FakeConfig(
        driver,
        is_async=is_async,
        extension_config={"events": {"queue_table": "app.ora_events", "backend": "aq"}},
        version_cache=cache,
    )
    store = oracle_events.OracleEventQueueStore(cast("Any", cfg))

    prep_fn = store.prepare_schema_async if is_async else store.prepare_schema_sync
    await settle(mode, prep_fn(driver))
    assert cache.resolved is True
    assert store._column_types()[0] == "JSON"
    assert store._string_type(64) == "VARCHAR2(64)"
    assert store._index_existence_target() == ("app", "ora_events")
    assert len(store.create_statements()) == 2
    assert len(store.drop_statements()) == 2
    assert len(store.downgrade_drops()) == 2
    assert len(store.get_schema_targets()) == 1

    reconcile_comp = store.reconcile_companion_objects_async if is_async else store.reconcile_companion_objects_sync
    await settle(mode, reconcile_comp(driver))
    assert len(driver.scripts) == 1

    assert store.native_backend_targets("table_queue") == ()
    assert store.native_backend_targets("aq") == ("SQLSPEC_EVENTS_QUEUE",)

    old_cfg = _FakeConfig(
        driver, is_async=is_async, version_cache=_MemoryVersionCache(SimpleNamespace(major=19), resolved=True)
    )
    with pytest.raises(MigrationError, match="Oracle 21c or newer"):
        oracle_events.OracleEventQueueStore._oracle_native_backend_targets(old_cfg, {}, "aq")

    for bad_settings in (
        {"aq_queue": 123},
        {"aq_channels": "orders"},
        {"aq_queue": "Q_{channel}"},
        {"aq_queue": "FIXED_Q", "aq_channels": ["orders"]},
        {"aq_queue": "Q_{channel}", "aq_channels": [42]},
        {"aq_queue": "Q_{channel}", "aq_channels": ["bad channel!"]},
        {"aq_queue": "SCHEMA.QUEUE"},
    ):
        with pytest.raises(MigrationError):
            oracle_events.OracleEventQueueStore._oracle_native_backend_targets(cfg, bad_settings, "aq")

    expanded = oracle_events.OracleEventQueueStore._oracle_native_backend_targets(
        cfg, {"aq_queue": "EV_{channel}", "aq_channels": ["orders", "orders", "billing"]}, "txeventq"
    )
    assert expanded == ("EV_ORDERS", "EV_BILLING")

    reconcile_native = store.reconcile_native_backend_async if is_async else store.reconcile_native_backend_sync
    await settle(mode, reconcile_native(driver, "aq", (), create_schema=True))

    running_drv = _FakeDriver(
        is_async=is_async, select_rows=[{"name": "Q1", "enqueue_enabled": "YES", "dequeue_enabled": "YES"}]
    )
    await settle(mode, reconcile_native(running_drv, "aq", ("Q1",), create_schema=False))

    stopped_drv = _FakeDriver(is_async=is_async, select_rows=[("Q1", "NO", "NO")])
    with pytest.raises(MigrationError, match="is stopped"):
        await settle(mode, reconcile_native(stopped_drv, "aq", ("Q1",), create_schema=False))
    await settle(mode, reconcile_native(stopped_drv, "aq", ("Q1",), create_schema=True))
    assert any("START_QUEUE" in sql for sql, _ in stopped_drv.executed)

    missing_drv = _FakeDriver(is_async=is_async, select_rows=[])
    with pytest.raises(MigrationError, match="does not exist"):
        await settle(mode, reconcile_native(missing_drv, "aq", ("Q1",), create_schema=False))

    await settle(mode, reconcile_native(missing_drv, "aq", ("Q1",), create_schema=True))
    assert any("CREATE_QUEUE_TABLE" in sql for sql, _ in missing_drv.executed)
    assert any("CREATE_QUEUE(" in sql for sql, _ in missing_drv.executed)

    tx_drv = _FakeDriver(is_async=is_async, select_rows=[])
    await settle(mode, reconcile_native(tx_drv, "txeventq", ("Q2",), create_schema=True))
    assert any("CREATE_TRANSACTIONAL_EVENT_QUEUE" in sql for sql, _ in tx_drv.executed)

    priv_drv = _FakeDriver(
        is_async=is_async, select_rows=[], execute_error=RuntimeError("ORA-01031: insufficient privileges")
    )
    with pytest.raises(MigrationError, match="AQ_ADMINISTRATOR_ROLE"):
        await settle(mode, reconcile_native(priv_drv, "txeventq", ("Q2",), create_schema=True))


async def test_oracle_events_backend_source_and_table_paths(mode: Literal["sync", "async"]) -> None:
    """Exercise Oracle sync/async events backends across AQ source and durable table paths."""
    is_async = mode == "async"
    now = datetime.now(UTC)
    ev = SimpleNamespace(
        channel="orders",
        payload=oracle_events._encode_aq_frame("ev-1", {"ok": 1}, {"m": "v"}),
        sender_id="1",
    )
    tx_session = _FakeTxSession(is_async=is_async)
    source: Any = _FakeAsyncNotificationSource([ev]) if is_async else _FakeSyncNotificationSource([ev])
    cfg = _FakeConfig(_FakeDriver(is_async=is_async), is_async=is_async)
    backend: Any = (
        oracle_events.OracleAsyncEventsBackend(cast("Any", cfg), source=source, aq_session=tx_session)
        if is_async
        else oracle_events.OracleSyncEventsBackend(cast("Any", cfg), source=source, aq_session=tx_session)
    )

    pub_ids = await settle(mode, backend.publish_many([("orders", {"x": 1}, None)]))
    assert len(pub_ids) == 1
    msg = await settle(mode, backend.dequeue("orders", 0.05))
    assert msg is not None
    assert msg.event_id == "ev-1"
    await settle(mode, backend.ack("ev-1"))
    assert tx_session.commits == 1

    ev2 = SimpleNamespace(channel="orders", payload={"event_id": "ev-2", "payload": {"n": 2}}, sender_id="1")
    source2: Any = (
        _FakeAsyncNotificationSource([ev2], use_publish_aq=True)
        if is_async
        else _FakeSyncNotificationSource([ev2], use_publish_aq=True)
    )
    backend2: Any = (
        oracle_events.OracleAsyncEventsBackend(cast("Any", cfg), source=source2)
        if is_async
        else oracle_events.OracleSyncEventsBackend(cast("Any", cfg), source=source2)
    )
    msg2 = await settle(mode, backend2.dequeue("orders", 0.05))
    assert msg2 is not None
    await settle(mode, backend2.nack("ev-2"))
    assert len(source2.published) == 1
    await settle(mode, backend2.shutdown())
    await settle(mode, backend.shutdown())

    table_drv = _FakeDriver(
        is_async=is_async,
        one_row={
            "event_id": "row-1",
            "channel": "jobs",
            "payload_json": '{"job": 7}',
            "metadata_json": None,
            "attempts": 1,
            "available_at": now,
            "created_at": now,
        },
    )
    table_cfg = _FakeConfig(
        table_drv,
        is_async=is_async,
        extension_config={"events": {"retry_backoff_seconds": 2.5}},
    )
    table_backend: Any = (
        oracle_events.OracleAsyncEventsBackend(cast("Any", table_cfg))
        if is_async
        else oracle_events.OracleSyncEventsBackend(cast("Any", table_cfg))
    )
    await settle(mode, table_backend.publish("jobs", {"job": 7}, None))
    claimed = await settle(mode, table_backend.dequeue("jobs", 0.0))
    assert claimed is not None
    assert claimed.event_id == "row-1"
    await settle(mode, table_backend.nack("row-1"))
    assert any("NUMTODSINTERVAL" in sql for sql, _ in table_drv.executed)

    table_drv.one_row = None
    assert await settle(mode, table_backend.dequeue("jobs", 0.0)) is None
    assert table_drv.rollbacks >= 1

    table_drv.execute_error = RuntimeError("ORA-00942: table or view does not exist")
    await settle(mode, table_backend.ack("row-1"))
    await settle(mode, table_backend.shutdown())

    assert oracle_events._parse_aq_attempts(True) == 1
    assert oracle_events._parse_aq_attempts(3) == 3
    decoded_scalar = oracle_events._decode_aq_event("ch", b"123")
    assert decoded_scalar.payload == {"value": 123}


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
        await store._run_companion_reconcile_async(rec_drv)
    else:
        store._run_companion_reconcile_sync(rec_drv)
    assert len(rec_drv.scripts) == 1


def test_bigquery_core_parameters_scripts_config_and_exceptions() -> None:
    """Exercise BigQuery core typed encoding, script detection, config resolution, and exception mapping."""
    assert bq_core.build_profile().name == "BigQuery"
    assert bq_core.default_statement_config() is not None

    encoded = bq_core.encode_typed_bigquery_parameters(
        {
            "json_obj": TypedParameter({"a": 1}, original_type=dict),
            "flag": TypedParameter(True),
            "num": TypedParameter(7),
            "flt": TypedParameter(1.5),
            "dec": TypedParameter(Decimal("12.34")),
            "raw": TypedParameter(memoryview(b"abc")),
            "ts": TypedParameter(datetime(2026, 1, 1, tzinfo=UTC)),
            "dt": TypedParameter(date(2026, 1, 1)),
            "tm": TypedParameter(time(12, 30)),
            "empty_arr": TypedParameter([]),
            "int_arr": TypedParameter([1, 2]),
            "struct_val": TypedParameter({"x": TypedParameter(5), "y": "ok"}, semantic_name="STRUCT"),
            "mv": memoryview(b"z"),
        }
    )
    assert encoded["json_obj"]["type"] == "JSON"
    assert encoded["flag"]["type"] == "BOOL"
    assert encoded["num"]["type"] == "INT64"
    assert encoded["flt"]["type"] == "FLOAT64"
    assert encoded["dec"]["type"] == "NUMERIC"
    assert encoded["raw"] == {"type": "BYTES", "value": b"abc"}
    assert encoded["ts"]["type"] == "TIMESTAMP"
    assert encoded["dt"]["type"] == "DATE"
    assert encoded["tm"]["type"] == "TIME"
    assert encoded["empty_arr"] == {"type": "ARRAY<STRING>", "values": []}
    assert encoded["int_arr"] == {"type": "ARRAY<INT64>", "values": [1, 2]}
    assert encoded["struct_val"]["fields"]["x"] == {"type": "INT64", "value": 5}
    assert encoded["mv"] == b"z"

    assert bq_core.encode_typed_bigquery_parameters(None) is None
    assert bq_core.encode_typed_bigquery_parameters([memoryview(b"a")]) == [b"a"]
    assert bq_core.encode_typed_bigquery_parameters(99) == 99
    assert bq_core.encode_typed_bigquery_many(None) == []
    assert bq_core.encode_typed_bigquery_many([{"a": 1}]) == [{"a": 1}]
    assert bq_core.encode_typed_bigquery_many({"a": 1}) == [{"a": 1}]

    sql_text, params = bq_core.compile_bigquery_statement(
        SQL("SELECT 1", statement_config=bq_core.BIGQUERY_STATEMENT_CONFIG)
    )
    assert "SELECT 1" in sql_text
    assert params is None

    assert bq_core.is_compound_googlesql_script("") is False
    assert bq_core.is_compound_googlesql_script("SELECT 'BEGIN END' -- DECLARE x") is False
    assert bq_core.is_compound_googlesql_script("DECLARE x INT64 DEFAULT 1; SELECT x;") is True
    assert bq_core.is_compound_googlesql_script("BEGIN SELECT 1; END;") is True

    assert bq_core.positive_int_or_none(None, "x") is None
    assert bq_core.positive_int_or_none(5, "x") == 5
    for bad_int in (0, -1, True, "5"):
        with pytest.raises(ImproperConfigurationError):
            bq_core.positive_int_or_none(bad_int, "x")

    assert bq_core.quote_bigquery_identifier(" my_col ") == "`my_col`"
    with pytest.raises(ImproperConfigurationError):
        bq_core.quote_bigquery_identifier("   ")

    nested_src = SimpleNamespace(
        connection_instance=SimpleNamespace(config=SimpleNamespace(effective_project_id="p-eff", dataset_id="ds1"))
    )
    assert bq_core.resolve_project_id(nested_src) == "p-eff"
    assert bq_core.resolve_dataset_id(nested_src) == "ds1"
    assert bq_core.qualify_store_table(nested_src, "events") == "`p-eff`.`ds1`.`events`"
    assert bq_core.qualify_store_table({"dataset_id": "ds2"}, "events") == "`ds2`.`events`"
    assert bq_core.qualify_store_table({}, "ds3.events") == "`ds3`.`events`"

    part, opts = bq_core.bigquery_partition_clauses(
        "created_at", enabled=True, expiration_days=7, require_filter=True, cluster_by=("channel",)
    )
    assert "PARTITION BY DATE(created_at)" in part
    assert "CLUSTER BY channel" in part
    assert "partition_expiration_days = 7" in opts
    assert "require_partition_filter = TRUE" in opts
    assert bq_core.bigquery_partition_clauses("created_at", enabled=False, cluster_by=("id",)) == (
        "\nCLUSTER BY id",
        "",
    )

    existing_cfg = BigQueryConfig(project_id="proj-a")
    assert bq_core.resolve_bigquery_config(existing_cfg) is existing_cfg
    assert bq_core.resolve_bigquery_config("bigquery://proj-b/ds-b").project_id == "proj-b"
    with pytest.raises(ImproperConfigurationError, match="bigquery:// or bq://"):
        bq_core.resolve_bigquery_config("postgres://localhost/db")
    mapped_cfg = bq_core.resolve_bigquery_config(
        {"project": "proj-c", "dataset": "ds-c", "statement_cache_size": 32, "rest_endpoint": "http://localhost:9050"}
    )
    assert mapped_cfg.project_id == "proj-c"
    assert mapped_cfg.dataset_id == "ds-c"

    assert bq_core.parse_utc_timestamp(None).tzinfo == UTC
    assert bq_core.parse_utc_timestamp(datetime(2026, 1, 1)).tzinfo == UTC
    assert bq_core.parse_utc_timestamp(1_700_000_000).tzinfo == UTC
    assert bq_core.parse_utc_timestamp("2026-01-01T00:00:00Z").tzinfo == UTC
    with pytest.raises(DataError):
        bq_core.parse_utc_timestamp(object())

    job_cfg = SimpleNamespace(
        query_parameters=[
            SimpleNamespace(name="p1", value=10, type_="INT64"),
            SimpleNamespace(name="arr", values=[1, 2], array_type="INT64"),
            SimpleNamespace(
                name="st",
                sub_parameters={"a": SimpleNamespace(name=None, value="v", type_="STRING")},
            ),
            SimpleNamespace(
                name="st_seq",
                sub_parameters=[SimpleNamespace(name="k", value=1, type_="INT64")],
            ),
            SimpleNamespace(name=None, value="pos", type_=None),
        ],
        maximum_bytes_billed=1024,
        labels={"env": "test"},
        destination="p.d.t",
        write_disposition="WRITE_TRUNCATE",
    )
    merged, job_kwargs = bq_core.extract_bigquery_job_config({"base": 1}, job_cfg)
    assert isinstance(merged, dict)
    assert merged["p1"] == {"type": "INT64", "value": 10}
    assert merged["arr"] == {"type": "ARRAY<INT64>", "values": [1, 2]}
    assert merged["st"]["type"] == "STRUCT"
    assert merged["st_seq"]["fields"]["k"] == {"type": "INT64", "value": 1}
    assert job_kwargs == {
        "maximum_bytes_billed": 1024,
        "job_labels": {"env": "test"},
        "destination_table": "p.d.t",
        "write_disposition": "WRITE_TRUNCATE",
    }

    assert bq_core.is_bigquery_table_missing(NotFoundError("missing")) is True
    assert bq_core.is_bigquery_table_missing(RuntimeError("HTTP 404 table not found")) is True
    assert bq_core.is_bigquery_table_missing(RuntimeError("other")) is False

    existing_err = SQLSpecError("already")
    assert bq_core.map_bigquery_exception(existing_err) is existing_err
    assert isinstance(bq_core.map_bigquery_exception(NotSupportedError("no")), DialectNotSupportedError)
    assert isinstance(bq_core.map_bigquery_exception(GoogleCloudAuthError("auth")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryRowError("row")), DataError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 403 denied")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 404 missing")), NotFoundError)
    assert isinstance(
        bq_core.map_bigquery_exception(RuntimeError("HTTP 408 query deadline exceeded")), QueryTimeoutError
    )
    assert isinstance(
        bq_core.map_bigquery_exception(RuntimeError("HTTP 408 connect timed out")), ConnectionTimeoutError
    )
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 409 already exists")), IntegrityError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 503 unavailable")), OperationalError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 400 syntax error")), SQLParsingError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 400 bad value")), DataError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("permission denied")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("table does not exist")), NotFoundError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("invalid query")), SQLParsingError)
    assert isinstance(bq_core.map_bigquery_exception(GoogleCloudError("network error")), DatabaseConnectionError)
    assert isinstance(bq_core.map_bigquery_exception(DatabaseError("generic failure")), OperationalError)
    assert bq_core.map_bigquery_exception(ValueError("plain")) is None


def test_bigquery_connection_and_query_job_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise BigQueryConnection wrapper methods and BigQueryConnectionQueryJob accessors."""
    calls: list[str] = []

    class _FakeBQDriver:
        project_id = "proj-x"
        dataset_id = "ds-x"
        config = SimpleNamespace(location="EU")
        last_query_metadata = {
            "job_id": "job-1",
            "session_id": "sess-1",
            "total_bytes_processed": 512,
            "total_bytes_billed": 1024,
            "cache_hit": True,
            "num_dml_affected_rows": 2,
        }

        def connect(self) -> None:
            calls.append("connect")

        def close(self) -> None:
            calls.append("close")

        def select(self, _sql: str, _params: Any = None, **_kw: Any) -> list[dict[str, Any]]:
            calls.append("select")
            return [{"id": 1, "name": "a"}]

        def cursor(self, **_kw: Any) -> str:
            calls.append("cursor")
            return "cur"

        def execute(self, _sql: str, _params: Any = None, **_kw: Any) -> int:
            calls.append("execute")
            return 3

        def execute_with_description(
            self, _sql: str, _params: Any = None, **_kw: Any
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            calls.append("execute_with_description")
            return [(1,)], ("id",)

        def execute_script(self, _sql: str, _params: Any = None) -> list[dict[str, Any]]:
            calls.append("execute_script")
            return [{"ok": True}]

        def dry_run(self, _sql: str, _params: Any = None) -> dict[str, int]:
            calls.append("dry_run")
            return {"bytes": 10}

        def select_to_arrow(self, _sql: str, _params: Any = None, **_kw: Any) -> str:
            calls.append("select_to_arrow")
            return "arrow"

        def load_from_arrow(self, _table: str, _data: Any, **_kw: Any) -> int:
            calls.append("load_from_arrow")
            return 4

        def begin(self) -> None:
            calls.append("begin")

        def commit(self) -> None:
            calls.append("commit")

        def rollback(self) -> None:
            calls.append("rollback")

        def _after_query(self, _meta: dict[str, Any]) -> None:
            calls.append("_after_query")

    with bq_core.BigQueryConnection(_FakeBQDriver()) as conn:
        assert conn.project == "proj-x"
        assert conn.dataset_id == "ds-x"
        assert conn.location == "EU"
        job = conn.query("SELECT 1", job_config=SimpleNamespace(maximum_bytes_billed=2048))
        assert job.job_id == "job-1"
        assert job.session_id == "sess-1"
        assert job.total_bytes_processed == 512
        assert job.total_bytes_billed == 1024
        assert job.cache_hit is True
        assert job.num_dml_affected_rows == 2
        assert job.result() == [{"id": 1, "name": "a"}]
        assert list(job) == [{"id": 1, "name": "a"}]
        assert len(job) == 1

        explicit_cursor = SimpleNamespace(to_arrow_table=lambda: "explicit-arrow")
        job_with_cursor = bq_core.BigQueryConnectionQueryJob([{"id": 1}], {}, arrow_cursor=cast("Any", explicit_cursor))
        assert job_with_cursor.to_arrow() == "explicit-arrow"
        monkeypatch.setattr(
            ArrowCursor,
            "from_rows",
            staticmethod(lambda _rows, **_kw: SimpleNamespace(to_arrow_table=lambda: "fallback-arrow")),
        )
        assert job.to_arrow() == "fallback-arrow"

        assert conn.cursor() == "cur"
        assert conn.execute("DELETE FROM t", job_config=SimpleNamespace(labels={"k": "v"})) == 3
        assert conn.execute("DELETE FROM t") == 3
        assert conn.execute_with_description("SELECT 1") == ([(1,)], ("id",))
        assert conn.select("SELECT 1") == [{"id": 1, "name": "a"}]
        assert conn.execute_script("BEGIN SELECT 1; END;") == [{"ok": True}]
        assert conn.dry_run("SELECT 1") == {"bytes": 10}
        assert conn.select_to_arrow("SELECT 1") == "arrow"
        assert conn.load_from_arrow("t", []) == 4
        conn.begin()
        conn.commit()
        conn.rollback()
        conn._after_query({})

    assert "connect" in calls and "close" in calls
