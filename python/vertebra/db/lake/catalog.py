"""Sync and async Python lakehouse catalog, table, scan, and projection wrappers."""

import asyncio
import concurrent.futures
import contextlib
import inspect
import logging
import sqlite3
import sys
import threading
from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, cast

from vertebra.db.lake.config import (
    DuckLakeCatalogConfig,
    IcebergCatalogConfig,
    LakeScanOptions,
    LakeWriteOptions,
)
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import encode_json

if TYPE_CHECKING:
    from vertebra.db.arrow import ArrowCursor

__all__ = (
    "AsyncLakeCatalog",
    "AsyncLakeTable",
    "LakeScanHandle",
    "ProjectionResult",
    "SyncLakeCatalog",
    "SyncLakeTable",
    "TableSnapshot",
    "project_ducklake_to_iceberg",
    "project_iceberg_to_ducklake",
)

_LOGGER = logging.getLogger(__name__)


def _load_native() -> Any:
    """Lazy-load the optional `vertebra.db.lake._native` companion extension."""
    return ensure_module("vertebra.db.lake._native", package="vertebra-core[lake]", extra="lake")


def _parse_identifier(
    identifier: str | Sequence[str],
) -> tuple[list[str], str]:
    """Split a dotted string or sequence identifier into `(namespace, name)`."""
    if isinstance(identifier, str):
        parts = [seg.strip() for seg in identifier.split(".") if seg.strip()]
    else:
        parts = [str(seg).strip() for seg in identifier if str(seg).strip()]
    if not parts:
        msg = "table identifier must not be empty"
        raise ValueError(msg)
    return parts[:-1], parts[-1]


def _parse_namespace(namespace: str | Sequence[str]) -> list[str]:
    """Split a dotted namespace string or sequence into non-empty path segments."""
    if isinstance(namespace, str):
        parts = [seg.strip() for seg in namespace.split(".") if seg.strip()]
    else:
        parts = [str(seg).strip() for seg in namespace if str(seg).strip()]
    if not parts:
        msg = "namespace must not be empty"
        raise ValueError(msg)
    return parts


def _normalize_schema(
    schema: Any,
) -> list[tuple[str, str, bool]]:
    """Normalize a column sequence or Arrow schema into `(name, type_str, nullable)` tuples."""
    if hasattr(schema, "names") and hasattr(schema, "field"):
        out: list[tuple[str, str, bool]] = []
        for idx in range(len(schema)):
            field = schema.field(idx)
            out.append((str(field.name), _arrow_field_type_str(field.type), bool(field.nullable)))
        return out
    normalized: list[tuple[str, str, bool]] = []
    for item in schema:
        if len(item) == 2:
            col_name, col_type = item
            normalized.append((str(col_name), str(col_type), True))
        elif len(item) == 3:
            col_name, col_type, nullable = item
            normalized.append((str(col_name), str(col_type), bool(nullable)))
        else:
            msg = "schema columns must be (name, type) or (name, type, nullable) tuples"
            raise ValueError(msg)
    return normalized


def _arrow_field_type_str(arrow_type: Any) -> str:
    """Map a PyArrow DataType object to a canonical lakehouse type string."""
    raw = str(arrow_type).strip().lower()
    mapping = {
        "bool": "boolean",
        "int8": "int32",
        "int16": "int32",
        "int32": "int32",
        "int64": "int64",
        "float": "float32",
        "halffloat": "float32",
        "double": "float64",
        "string": "string",
        "large_string": "string",
        "utf8": "string",
        "binary": "binary",
        "large_binary": "binary",
        "date32[day]": "date",
        "time64[us]": "time",
        "timestamp[us]": "timestamp",
    }
    if raw in mapping:
        return mapping[raw]
    if raw.startswith("timestamp[us,"):
        return "timestamptz"
    if raw.startswith("decimal128("):
        return raw.replace("decimal128(", "decimal(", 1)
    if raw == "fixed_size_binary[16]":
        return "uuid"
    return raw


def _serialize_filter(filter_spec: Mapping[str, Any] | None) -> str | None:
    """Encode a scan filter dictionary via Vertebra's serializer."""
    if filter_spec is None:
        return None
    return encode_json(dict(filter_spec))


class TableSnapshot(FrozenBaseStruct, frozen=True):
    """Point-in-time snapshot summary for an Iceberg or DuckLake table."""

    snapshot_id: int
    parent_snapshot_id: int | None = None
    sequence_number: int = 0
    timestamp_ms: int = 0
    manifest_list: str | None = None
    summary: dict[str, str] = {}

    @classmethod
    def _from_native(cls, native: Any) -> "TableSnapshot":
        return cls(
            snapshot_id=int(native.snapshot_id),
            parent_snapshot_id=(int(native.parent_snapshot_id) if native.parent_snapshot_id is not None else None),
            sequence_number=int(native.sequence_number),
            timestamp_ms=int(native.timestamp_ms),
            manifest_list=str(native.manifest_list) if native.manifest_list is not None else None,
            summary=dict(native.summary),
        )


class ProjectionResult(FrozenBaseStruct, frozen=True):
    """Metadata-only Iceberg <-> DuckLake projection summary."""

    snapshot: TableSnapshot
    referenced_data_files: int
    referenced_delete_files: int
    bytes_copied: int = 0

    @classmethod
    def _from_native_dict(cls, payload: Mapping[str, Any]) -> "ProjectionResult":
        return cls(
            snapshot=TableSnapshot._from_native(payload["snapshot"]),
            referenced_data_files=int(payload["referenced_data_files"]),
            referenced_delete_files=int(payload["referenced_delete_files"]),
            bytes_copied=int(payload["bytes_copied"]),
        )


class LakeScanHandle:
    """Zero-copy Arrow scan handle supporting Arrow C Stream, ArrowCursor, PyArrow, and Polars."""

    __slots__ = ("_native_stream",)

    def __init__(self, native_stream: Any) -> None:
        self._native_stream = native_stream

    @property
    def columns(self) -> list[str]:
        """Return the projected column names of the scan stream."""
        return list(self._native_stream.columns)

    def __arrow_c_schema__(self) -> object:
        """Export the Arrow C Schema PyCapsule."""
        return self._native_stream.__arrow_c_schema__()

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Export the Arrow C ArrayStream PyCapsule."""
        return self._native_stream.__arrow_c_stream__(requested_schema)

    def to_arrow_cursor(
        self,
        *,
        shm_name_hint: str | None = None,
        inline_threshold_rows: int | None = None,
    ) -> "ArrowCursor":
        """Materialize the scan stream into a Vertebra `ArrowCursor` over `VTBARROW` SHM."""
        arrow_mod = ensure_module("vertebra.db.arrow", package="vertebra-core")
        cursor_cls = arrow_mod.ArrowCursor
        raw = self._native_stream.to_shm_cursor(shm_name_hint, inline_threshold_rows)
        if isinstance(raw, cursor_cls):
            return cast("ArrowCursor", raw)
        if arrow_mod.is_shm_arrow_buffer(raw):
            return cast("ArrowCursor", cursor_cls(raw, used_shm=True))
        return cast("ArrowCursor", cursor_cls(raw))

    def to_arrow_table(self) -> Any:
        """Materialize the scan stream into a `pyarrow.Table` via the Arrow C Stream Interface."""
        pa = ensure_module("pyarrow", package="pyarrow")
        return pa.table(self)

    def to_polars(self) -> Any:
        """Materialize the scan stream into a `polars.DataFrame` via the Arrow C Stream Interface."""
        pl = ensure_module("polars", package="polars")
        result = pl.from_arrow(self)
        if isinstance(result, pl.Series):
            return result.struct.unnest()
        return result


class _StdlibSqliteTransaction:
    """Transaction handle backed by Python's standard-library `sqlite3` connection."""

    __slots__ = ("_conn", "_lock", "_released")

    def __init__(self, conn: sqlite3.Connection, lock: threading.Lock) -> None:
        self._conn = conn
        self._lock = lock
        self._released = False

    def query(self, sql: str, params: Sequence[Any]) -> tuple[list[str], list[list[Any]]]:
        cur = self._conn.execute(sql, tuple(params))
        try:
            cols = [desc[0] for desc in (cur.description or ())]
            rows = [list(row) for row in cur.fetchall()]
            return cols, rows
        finally:
            with contextlib.suppress(Exception):
                cur.close()

    def execute(self, sql: str, params: Sequence[Any]) -> int:
        cur = self._conn.execute(sql, tuple(params))
        try:
            return max(0, int(cur.rowcount or 0))
        finally:
            with contextlib.suppress(Exception):
                cur.close()

    def commit(self) -> None:
        if not self._released:
            self._released = True
            try:
                try:
                    self._conn.commit()
                except BaseException:
                    with contextlib.suppress(Exception):
                        self._conn.rollback()
                    raise
            finally:
                self._lock.release()

    def rollback(self) -> None:
        if not self._released:
            self._released = True
            try:
                self._conn.rollback()
            finally:
                self._lock.release()


class _StdlibSqliteBridge:
    """Fallback DuckLake SQL bridge using Python stdlib `sqlite3` when `vertebra-sqlite` is absent."""

    __slots__ = ("_closed", "_conn", "_lock")

    def __init__(self, path: str) -> None:
        self._conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self._lock = threading.Lock()
        self._closed = False

    def begin(self) -> _StdlibSqliteTransaction:
        self._lock.acquire()
        try:
            self._conn.execute("BEGIN IMMEDIATE")
        except BaseException:
            self._lock.release()
            raise
        return _StdlibSqliteTransaction(self._conn, self._lock)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            with contextlib.suppress(Exception):
                self._conn.close()


class _VertebraSyncDriverTransaction:
    """Transaction handle delegating DuckLake catalog queries to a Vertebra sync SQL driver."""

    __slots__ = ("_driver", "_lock", "_released")

    def __init__(self, driver: Any, lock: threading.Lock) -> None:
        self._driver = driver
        self._lock = lock
        self._released = False

    def query(self, sql: str, params: Sequence[Any]) -> tuple[list[str], list[list[Any]]]:
        bound = tuple(params) if params else None
        if hasattr(self._driver, "execute_with_description"):
            rows, cols = self._driver.execute_with_description(sql, bound)
            return [str(c) for c in cols], [list(row) for row in rows]
        cursor = self._driver.cursor()
        try:
            cursor.execute(sql, bound)
            cols = [desc[0] for desc in (cursor.description or ())]
            rows = [list(row) for row in cursor.fetchall()]
            return cols, rows
        finally:
            with contextlib.suppress(Exception):
                cursor.close()

    def execute(self, sql: str, params: Sequence[Any]) -> int:
        res = self._driver.execute(sql, tuple(params) if params else None)
        return int(res) if isinstance(res, int) else 0

    def commit(self) -> None:
        if not self._released:
            self._released = True
            try:
                try:
                    self._driver.commit()
                except BaseException:
                    with contextlib.suppress(Exception):
                        self._driver.rollback()
                    raise
            finally:
                self._lock.release()

    def rollback(self) -> None:
        if not self._released:
            self._released = True
            try:
                self._driver.rollback()
            finally:
                self._lock.release()


class _VertebraSyncDriverBridge:
    """DuckLake SQL bridge wrapping any Vertebra synchronous SQL driver."""

    __slots__ = ("_driver", "_lock")

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._lock = threading.Lock()

    def begin(self) -> _VertebraSyncDriverTransaction:
        self._lock.acquire()
        try:
            if hasattr(self._driver, "begin"):
                self._driver.begin()
            else:
                self._driver.execute("BEGIN")
        except BaseException:
            self._lock.release()
            raise
        return _VertebraSyncDriverTransaction(self._driver, self._lock)


def _set_future_result(fut: concurrent.futures.Future[Any], value: Any) -> None:
    if not fut.done():
        with contextlib.suppress(concurrent.futures.InvalidStateError):
            fut.set_result(value)


def _set_future_exception(fut: concurrent.futures.Future[Any], exc: BaseException) -> None:
    if not fut.done():
        with contextlib.suppress(concurrent.futures.InvalidStateError):
            fut.set_exception(exc)


def _attach_actor_failure_callback(
    task_future: concurrent.futures.Future[None],
    reply: concurrent.futures.Future[Any],
    default_message: str,
) -> None:
    def _on_done(fut: concurrent.futures.Future[None]) -> None:
        if not reply.done():
            exc: BaseException | None = None
            if not fut.cancelled():
                with contextlib.suppress(Exception):
                    exc = fut.exception()
            if exc is None:
                exc = RuntimeError(default_message)
            _set_future_exception(reply, exc)

    task_future.add_done_callback(_on_done)
    if task_future.done():
        _on_done(task_future)


async def _run_async_driver_query(driver: Any, sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[list[Any]]]:
    bound = params or None
    if hasattr(driver, "execute_with_description"):
        rows, cols = await driver.execute_with_description(sql, bound)
        return [str(c) for c in cols], [list(r) for r in rows]
    cur = driver.cursor()
    try:
        await cur.execute(sql, bound)
        cols = [desc[0] for desc in (cur.description or ())]
        rows = [list(r) for r in await cur.fetchall()]
        return cols, rows
    finally:
        with contextlib.suppress(Exception):
            await cur.close()


async def _dispatch_async_tx_command(
    driver: Any,
    op: str,
    payload: Any,
    reply: concurrent.futures.Future[Any],
) -> bool:
    try:
        if op == "query":
            sql, params = payload
            _set_future_result(reply, await _run_async_driver_query(driver, sql, params))
            return False
        if op == "execute":
            sql, params = payload
            res = await driver.execute(sql, params or None)
            _set_future_result(reply, int(res) if isinstance(res, int) else 0)
            return False
        if op == "commit":
            try:
                await driver.commit()
            except BaseException:
                with contextlib.suppress(Exception):
                    await driver.rollback()
                raise
            _set_future_result(reply, None)
            return True
        if op == "rollback":
            await driver.rollback()
            _set_future_result(reply, None)
            return True
    except Exception as exc:
        _LOGGER.debug("Async DuckLake %s failed", op, exc_info=True)
        _set_future_exception(reply, exc)
        return op in {"commit", "rollback"}
    except BaseException as exc:
        _set_future_exception(reply, exc)
        raise
    return False


async def _run_async_tx_actor(
    driver: Any,
    begin_ready: concurrent.futures.Future[asyncio.Queue[tuple[str, Any, concurrent.futures.Future[Any]]]],
    actor_done: threading.Event,
) -> None:
    queue: asyncio.Queue[tuple[str, Any, concurrent.futures.Future[Any]]] = asyncio.Queue()
    tx_open = False
    finished = False
    try:
        try:
            if hasattr(driver, "connect") and getattr(driver, "_client", True) is None:
                await driver.connect()
            if hasattr(driver, "begin"):
                await driver.begin()
            else:
                await driver.execute("BEGIN")
            tx_open = True
        except Exception as exc:
            _LOGGER.debug("Async DuckLake transaction begin failed", exc_info=True)
            _set_future_exception(begin_ready, exc)
            return
        except BaseException as exc:
            _set_future_exception(begin_ready, exc)
            raise
        _set_future_result(begin_ready, queue)

        while True:
            op, payload, reply = await queue.get()
            if op in {"commit", "rollback"}:
                finished = True
            should_exit = await _dispatch_async_tx_command(driver, op, payload, reply)
            if should_exit:
                return
    finally:
        try:
            if tx_open and not finished:
                finished = True
                with contextlib.suppress(Exception):
                    await driver.rollback()
            while not queue.empty():
                try:
                    _, _, pending_reply = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                else:
                    _set_future_exception(
                        pending_reply,
                        RuntimeError("async DuckLake transaction actor terminated unexpectedly"),
                    )
        finally:
            actor_done.set()


class _VertebraAsyncDriverTransaction:
    """Single-task async transaction handle keeping one `contextvars.Context` from begin to end."""

    __slots__ = ("_actor_done", "_cmd_queue", "_lock", "_loop", "_loop_thread_id", "_released", "_task_future")

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        loop_thread_id: int | None,
        lock: threading.Lock,
        cmd_queue: asyncio.Queue[tuple[str, Any, concurrent.futures.Future[Any]]],
        task_future: concurrent.futures.Future[None],
        actor_done: threading.Event,
    ) -> None:
        self._loop = loop
        self._loop_thread_id = loop_thread_id
        self._lock = lock
        self._cmd_queue = cmd_queue
        self._task_future = task_future
        self._actor_done = actor_done
        self._released = False

    def _dispatch(self, op: str, payload: Any) -> Any:
        if self._loop_thread_id is not None and threading.get_ident() == self._loop_thread_id:
            msg = "cannot synchronously await an async SQL driver from its own event loop thread"
            raise RuntimeError(msg)
        if self._task_future.done() or self._loop.is_closed():
            msg = "async DuckLake transaction actor is no longer running"
            raise RuntimeError(msg)
        reply: concurrent.futures.Future[Any] = concurrent.futures.Future()
        _attach_actor_failure_callback(
            self._task_future,
            reply,
            "async DuckLake transaction actor terminated unexpectedly",
        )
        if reply.done():
            return reply.result()
        try:
            self._loop.call_soon_threadsafe(self._cmd_queue.put_nowait, (op, payload, reply))
        except RuntimeError as exc:
            _set_future_exception(reply, exc)
            raise
        return reply.result()

    def query(self, sql: str, params: Sequence[Any]) -> tuple[list[str], list[list[Any]]]:
        return cast("tuple[list[str], list[list[Any]]]", self._dispatch("query", (sql, tuple(params))))

    def execute(self, sql: str, params: Sequence[Any]) -> int:
        return int(self._dispatch("execute", (sql, tuple(params))))

    def commit(self) -> None:
        if not self._released:
            self._released = True
            try:
                self._dispatch("commit", None)
                with contextlib.suppress(BaseException):
                    self._task_future.result()
                if not self._loop.is_closed():
                    self._actor_done.wait(timeout=5.0)
            finally:
                self._lock.release()

    def rollback(self) -> None:
        if not self._released:
            self._released = True
            try:
                if not self._task_future.done() and not self._loop.is_closed():
                    self._dispatch("rollback", None)
                with contextlib.suppress(BaseException):
                    self._task_future.result()
                if not self._loop.is_closed():
                    self._actor_done.wait(timeout=5.0)
            finally:
                self._lock.release()


class _VertebraAsyncDriverBridge:
    """DuckLake SQL bridge wrapping any Vertebra asynchronous SQL driver."""

    __slots__ = ("_closed", "_driver", "_lock", "_loop", "_loop_thread", "_loop_thread_id", "_owns_loop")

    def __init__(self, driver: Any, *, prefer_running_loop: bool = False) -> None:
        self._driver = driver
        self._lock = threading.Lock()
        self._closed = False
        self._loop_thread: threading.Thread | None = None
        self._loop_thread_id: int | None = None

        running_loop: asyncio.AbstractEventLoop | None = None
        if prefer_running_loop:
            with contextlib.suppress(RuntimeError):
                running_loop = asyncio.get_running_loop()

        if running_loop is not None and not running_loop.is_closed():
            self._loop = running_loop
            self._loop_thread_id = threading.get_ident()
            self._owns_loop = False
        else:
            ready = threading.Event()
            holder: dict[str, Any] = {}

            def _run_loop() -> None:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                holder["loop"] = loop
                holder["tid"] = threading.get_ident()
                ready.set()
                try:
                    loop.run_forever()
                finally:
                    loop.close()

            thread = threading.Thread(target=_run_loop, name="vtb-lake-async-sql", daemon=True)
            thread.start()
            ready.wait()
            self._loop = cast("asyncio.AbstractEventLoop", holder["loop"])
            self._loop_thread_id = cast("int", holder["tid"])
            self._loop_thread = thread
            self._owns_loop = True

    def begin(self) -> _VertebraAsyncDriverTransaction:
        if self._loop_thread_id is not None and threading.get_ident() == self._loop_thread_id:
            msg = "cannot synchronously begin an async SQL driver transaction on its own event loop thread"
            raise RuntimeError(msg)
        if self._loop.is_closed():
            msg = "async DuckLake SQL driver event loop is closed"
            raise RuntimeError(msg)
        self._lock.acquire()
        begin_ready: concurrent.futures.Future[asyncio.Queue[tuple[str, Any, concurrent.futures.Future[Any]]]] = (
            concurrent.futures.Future()
        )
        actor_done = threading.Event()
        task_future: concurrent.futures.Future[None] | None = None
        try:
            task_future = asyncio.run_coroutine_threadsafe(
                _run_async_tx_actor(self._driver, begin_ready, actor_done),
                self._loop,
            )
            _attach_actor_failure_callback(
                task_future,
                begin_ready,
                "async DuckLake transaction actor terminated during begin",
            )
            cmd_queue = begin_ready.result()
        except BaseException:
            if task_future is not None and not task_future.done():
                task_future.cancel()
            if not self._loop.is_closed():
                actor_done.wait(timeout=5.0)
            self._lock.release()
            raise
        return _VertebraAsyncDriverTransaction(
            self._loop,
            self._loop_thread_id,
            self._lock,
            cmd_queue,
            task_future,
            actor_done,
        )

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._owns_loop and not self._loop.is_closed():
                self._loop.call_soon_threadsafe(self._loop.stop)
                if self._loop_thread is not None and self._loop_thread.is_alive():
                    self._loop_thread.join(timeout=5.0)


def _is_async_driver(driver: Any) -> bool:
    """Return True when `driver` is an `AsyncDatabaseDriver` or exposes coroutine SQL methods."""
    async_mod = sys.modules.get("vertebra.db.driver._async")
    if async_mod is not None:
        async_cls = getattr(async_mod, "AsyncDatabaseDriver", None)
        if async_cls is not None and isinstance(driver, async_cls):
            return True
    begin_fn = getattr(driver, "begin", None)
    if inspect.iscoroutinefunction(begin_fn):
        return True
    exec_fn = getattr(driver, "execute", None)
    return inspect.iscoroutinefunction(exec_fn)


def _strip_sqlite_uri(url: str) -> str:
    """Extract a filesystem path or `:memory:` from a `sqlite://` URL."""
    trimmed = url.strip()
    if trimmed.startswith("sqlite:///"):
        return trimmed[len("sqlite:///") :]
    if trimmed.startswith("sqlite://"):
        rest = trimmed[len("sqlite://") :]
        return ":memory:" if rest in ("", ":memory:", "/:memory:") else rest
    return trimmed


def _infer_dialect(config: DuckLakeCatalogConfig) -> str:
    """Resolve the DuckLake SQL dialect from explicit config, driver type, or URL scheme."""
    if config.dialect is not None:
        return config.dialect
    if config.driver is not None:
        driver_name = type(config.driver).__name__.lower()
        if "postgres" in driver_name:
            return "postgres"
        if "duckdb" in driver_name:
            return "duckdb"
        if "mysql" in driver_name or "mariadb" in driver_name:
            return "mysql"
        if "oracle" in driver_name:
            return "oracle"
        if "sqlite" in driver_name:
            return "sqlite"
    if config.metadata_url:
        lower = config.metadata_url.strip().lower()
        if lower.startswith(("postgres://", "postgresql://")):
            return "postgres"
        if lower.startswith(("mysql://", "mariadb://")):
            return "mysql"
        if lower.startswith("oracle://"):
            return "oracle"
        if lower.startswith("duckdb://"):
            return "duckdb"
        return "sqlite"
    return "sqlite"


def _build_ducklake_sql_bridge(
    config: DuckLakeCatalogConfig,
    *,
    prefer_running_loop: bool = False,
) -> tuple[Any, str, Any | None, Any | None]:
    """Construct a SQL transaction bridge, dialect string, and owned resource references.

    Returns ``(bridge, dialect, owned_bridge, owned_driver)``. Caller-supplied drivers are
    never placed in ``owned_driver``.
    """
    dialect = _infer_dialect(config)
    if config.driver is not None:
        if _is_async_driver(config.driver):
            async_bridge = _VertebraAsyncDriverBridge(
                config.driver,
                prefer_running_loop=prefer_running_loop,
            )
            return async_bridge, dialect, async_bridge, None
        return _VertebraSyncDriverBridge(config.driver), dialect, None, None

    if config.metadata_url is None:
        msg = "DuckLakeCatalogConfig requires either 'driver' or 'metadata_url'"
        raise ValueError(msg)

    if dialect == "sqlite":
        path = _strip_sqlite_uri(config.metadata_url)
        sqlite_native = import_optional("vertebra.db.adapters.sqlite._native")
        if sqlite_native is not None:
            sqlite_mod = import_optional("vertebra.db.adapters.sqlite")
            if sqlite_mod is not None:
                driver = sqlite_mod.SyncSQLiteDriver(sqlite_mod.SQLiteConfig(path=path))
                return _VertebraSyncDriverBridge(driver), "sqlite", None, driver
        stdlib_bridge = _StdlibSqliteBridge(path)
        return stdlib_bridge, "sqlite", stdlib_bridge, None

    msg = (
        f"DuckLake catalog for dialect '{dialect}' requires passing an active Vertebra SQL "
        "driver via DuckLakeCatalogConfig(driver=...)"
    )
    raise ValueError(msg)


class SyncLakeTable:
    """Synchronous handle to an Apache Iceberg or DuckLake table."""

    __slots__ = ("_native",)

    def __init__(self, native_table: Any) -> None:
        self._native = native_table

    @property
    def namespace(self) -> list[str]:
        """Return the table's namespace path segments."""
        return list(self._native.namespace)

    @property
    def name(self) -> str:
        """Return the table name."""
        return str(self._native.name)

    @property
    def columns(self) -> list[str]:
        """Return the table's ordered column names."""
        return list(self._native.columns)

    def current_snapshot(self) -> TableSnapshot | None:
        """Return the current snapshot or `None` when the table has no commits."""
        snap = self._native.current_snapshot()
        return TableSnapshot._from_native(snap) if snap is not None else None

    def snapshots(self) -> list[TableSnapshot]:
        """Return all known snapshots ordered chronologically."""
        return [TableSnapshot._from_native(s) for s in self._native.snapshots()]

    def scan(
        self,
        *,
        options: LakeScanOptions | None = None,
        columns: Sequence[str] | None = None,
        filter: Mapping[str, Any] | None = None,
        snapshot_id: int | None = None,
        as_of_timestamp_ms: int | None = None,
        batch_size: int | None = None,
        limit: int | None = None,
    ) -> LakeScanHandle:
        """Plan and execute a streaming Arrow scan over this table."""
        eff_cols = (
            list(columns)
            if columns is not None
            else (list(options.columns) if options and options.columns is not None else None)
        )
        eff_filter = filter if filter is not None else (options.filter if options else None)
        eff_snap = snapshot_id if snapshot_id is not None else (options.snapshot_id if options else None)
        eff_ts = (
            as_of_timestamp_ms if as_of_timestamp_ms is not None else (options.as_of_timestamp_ms if options else None)
        )
        eff_bs = batch_size if batch_size is not None else (options.batch_size if options else None)
        eff_lim = limit if limit is not None else (options.limit if options else None)
        stream = self._native.scan(
            eff_cols,
            _serialize_filter(eff_filter),
            eff_snap,
            eff_ts,
            eff_bs,
            eff_lim,
        )
        return LakeScanHandle(stream)

    def append(
        self,
        data: Any,
        *,
        options: LakeWriteOptions | None = None,
    ) -> TableSnapshot:
        """Atomically append an Arrow Table, RecordBatch, ArrowCursor, or IPC bytes."""
        compression = options.compression if options is not None else None
        max_row_group_size = options.max_row_group_size if options is not None else None
        snap = self._native.append(data, compression, max_row_group_size)
        return TableSnapshot._from_native(snap)

    def flush_inlined_data(self) -> TableSnapshot | None:
        """Flush inlined DuckLake SQL rows into a Parquet data file."""
        snap = self._native.flush_inlined_data()
        return TableSnapshot._from_native(snap) if snap is not None else None


class AsyncLakeTable:
    """Asynchronous handle to an Apache Iceberg or DuckLake table."""

    __slots__ = ("_native",)

    def __init__(self, native_table: Any) -> None:
        self._native = native_table

    @property
    def namespace(self) -> list[str]:
        """Return the table's namespace path segments."""
        return list(self._native.namespace)

    @property
    def name(self) -> str:
        """Return the table name."""
        return str(self._native.name)

    @property
    def columns(self) -> list[str]:
        """Return the table's ordered column names."""
        return list(self._native.columns)

    def current_snapshot(self) -> TableSnapshot | None:
        """Return the current snapshot or `None` when the table has no commits."""
        snap = self._native.current_snapshot()
        return TableSnapshot._from_native(snap) if snap is not None else None

    def snapshots(self) -> list[TableSnapshot]:
        """Return all known snapshots ordered chronologically."""
        return [TableSnapshot._from_native(s) for s in self._native.snapshots()]

    async def scan(
        self,
        *,
        options: LakeScanOptions | None = None,
        columns: Sequence[str] | None = None,
        filter: Mapping[str, Any] | None = None,
        snapshot_id: int | None = None,
        as_of_timestamp_ms: int | None = None,
        batch_size: int | None = None,
        limit: int | None = None,
    ) -> LakeScanHandle:
        """Asynchronously plan and execute a streaming Arrow scan over this table."""
        eff_cols = (
            list(columns)
            if columns is not None
            else (list(options.columns) if options and options.columns is not None else None)
        )
        eff_filter = filter if filter is not None else (options.filter if options else None)
        eff_snap = snapshot_id if snapshot_id is not None else (options.snapshot_id if options else None)
        eff_ts = (
            as_of_timestamp_ms if as_of_timestamp_ms is not None else (options.as_of_timestamp_ms if options else None)
        )
        eff_bs = batch_size if batch_size is not None else (options.batch_size if options else None)
        eff_lim = limit if limit is not None else (options.limit if options else None)
        stream = await self._native.scan(
            eff_cols,
            _serialize_filter(eff_filter),
            eff_snap,
            eff_ts,
            eff_bs,
            eff_lim,
        )
        return LakeScanHandle(stream)

    async def append(
        self,
        data: Any,
        *,
        options: LakeWriteOptions | None = None,
    ) -> TableSnapshot:
        """Asynchronously append an Arrow Table, RecordBatch, ArrowCursor, or IPC bytes."""
        compression = options.compression if options is not None else None
        max_row_group_size = options.max_row_group_size if options is not None else None
        snap = await self._native.append(data, compression, max_row_group_size)
        return TableSnapshot._from_native(snap)

    async def flush_inlined_data(self) -> TableSnapshot | None:
        """Asynchronously flush inlined DuckLake SQL rows into a Parquet data file."""
        snap = await self._native.flush_inlined_data()
        return TableSnapshot._from_native(snap) if snap is not None else None


class SyncLakeCatalog:
    """Synchronous lakehouse catalog supporting Apache Iceberg and DuckLake backends."""

    __slots__ = ("_closed", "_config", "_native", "_owned_bridge", "_owned_driver")

    def __init__(self, config: IcebergCatalogConfig | DuckLakeCatalogConfig) -> None:
        self._config = config
        self._owned_bridge: Any | None = None
        self._owned_driver: Any | None = None
        self._closed = False
        native = _load_native()
        if isinstance(config, IcebergCatalogConfig):
            if config.mode == "rest":
                self._native = native.SyncLakeCatalog.iceberg_rest(
                    config.uri,
                    warehouse=config.warehouse,
                    prefix=config.prefix,
                    bearer_token=config.bearer_token,
                    oauth2_client_id=config.oauth2_client_id,
                    oauth2_client_secret=config.oauth2_client_secret,
                    oauth2_scope=config.oauth2_scope,
                    oauth2_token_url=config.oauth2_token_url,
                    sigv4_service=config.sigv4_service,
                    sigv4_region=config.sigv4_region,
                    sigv4_access_key_id=config.sigv4_access_key_id,
                    sigv4_secret_access_key=config.sigv4_secret_access_key,
                    sigv4_session_token=config.sigv4_session_token,
                    storage_options=dict(config.storage_options) or None,
                    headers=dict(config.headers) or None,
                    timeout_secs=config.timeout_secs,
                )
            else:
                self._native = native.SyncLakeCatalog.iceberg_storage(
                    config.warehouse,
                    storage_options=dict(config.storage_options) or None,
                )
        else:
            bridge, dialect, owned_bridge, owned_driver = _build_ducklake_sql_bridge(
                config,
                prefer_running_loop=False,
            )
            self._owned_bridge = owned_bridge
            self._owned_driver = owned_driver
            try:
                self._native = native.SyncLakeCatalog.ducklake(
                    bridge,
                    dialect,
                    config.data_path,
                    storage_options=dict(config.storage_options) or None,
                    data_inlining_row_limit=config.data_inlining_row_limit,
                )
            except BaseException:
                self._close_owned_resources()
                raise

    def _close_owned_resources(self) -> None:
        owned_bridge = self._owned_bridge
        owned_driver = self._owned_driver
        self._owned_bridge = None
        self._owned_driver = None
        if owned_bridge is not None and hasattr(owned_bridge, "close"):
            with contextlib.suppress(Exception):
                owned_bridge.close()
        if owned_driver is not None and hasattr(owned_driver, "close"):
            with contextlib.suppress(Exception):
                owned_driver.close()

    def close(self) -> None:
        """Stop internal DuckLake SQL actors and close catalog-owned bridges and drivers."""
        if not self._closed:
            self._closed = True
            if hasattr(self._native, "close"):
                with contextlib.suppress(Exception):
                    self._native.close()
            self._close_owned_resources()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def list_namespaces(self, parent: str | Sequence[str] | None = None) -> list[list[str]]:
        """List child namespaces under `parent` or all top-level namespaces."""
        parsed_parent = _parse_namespace(parent) if parent is not None else None
        return list(self._native.list_namespaces(parsed_parent))

    def create_namespace(
        self,
        namespace: str | Sequence[str],
        properties: Mapping[str, str] | None = None,
    ) -> None:
        """Create a namespace in the catalog."""
        ns = _parse_namespace(namespace)
        self._native.create_namespace(ns, dict(properties) if properties is not None else None)

    def list_tables(self, namespace: str | Sequence[str]) -> list[tuple[list[str], str]]:
        """List tables belonging to `namespace`."""
        ns = _parse_namespace(namespace)
        return list(self._native.list_tables(ns))

    def load_table(self, identifier: str | Sequence[str]) -> SyncLakeTable:
        """Load an existing table by dotted name or sequence identifier."""
        ns, name = _parse_identifier(identifier)
        return SyncLakeTable(self._native.load_table(ns, name))

    def create_table(
        self,
        identifier: str | Sequence[str],
        schema: Any,
        *,
        partition_fields: Sequence[tuple[int, int, str, str]] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> SyncLakeTable:
        """Create a new table in the catalog."""
        ns, name = _parse_identifier(identifier)
        cols = _normalize_schema(schema)
        parts = list(partition_fields) if partition_fields is not None else None
        props = dict(properties) if properties is not None else None
        return SyncLakeTable(self._native.create_table(ns, name, cols, parts, props))

    def drop_table(self, identifier: str | Sequence[str]) -> None:
        """Drop a table from the catalog."""
        ns, name = _parse_identifier(identifier)
        self._native.drop_table(ns, name)


class AsyncLakeCatalog:
    """Asynchronous lakehouse catalog supporting Apache Iceberg and DuckLake backends."""

    __slots__ = ("_closed", "_config", "_native", "_owned_bridge", "_owned_driver")

    def __init__(self, config: IcebergCatalogConfig | DuckLakeCatalogConfig) -> None:
        self._config = config
        self._owned_bridge: Any | None = None
        self._owned_driver: Any | None = None
        self._closed = False
        native = _load_native()
        if isinstance(config, IcebergCatalogConfig):
            if config.mode == "rest":
                self._native = native.AsyncLakeCatalog.iceberg_rest(
                    config.uri,
                    warehouse=config.warehouse,
                    prefix=config.prefix,
                    bearer_token=config.bearer_token,
                    oauth2_client_id=config.oauth2_client_id,
                    oauth2_client_secret=config.oauth2_client_secret,
                    oauth2_scope=config.oauth2_scope,
                    oauth2_token_url=config.oauth2_token_url,
                    sigv4_service=config.sigv4_service,
                    sigv4_region=config.sigv4_region,
                    sigv4_access_key_id=config.sigv4_access_key_id,
                    sigv4_secret_access_key=config.sigv4_secret_access_key,
                    sigv4_session_token=config.sigv4_session_token,
                    storage_options=dict(config.storage_options) or None,
                    headers=dict(config.headers) or None,
                    timeout_secs=config.timeout_secs,
                )
            else:
                self._native = native.AsyncLakeCatalog.iceberg_storage(
                    config.warehouse,
                    storage_options=dict(config.storage_options) or None,
                )
        else:
            bridge, dialect, owned_bridge, owned_driver = _build_ducklake_sql_bridge(
                config,
                prefer_running_loop=True,
            )
            self._owned_bridge = owned_bridge
            self._owned_driver = owned_driver
            try:
                self._native = native.AsyncLakeCatalog.ducklake(
                    bridge,
                    dialect,
                    config.data_path,
                    storage_options=dict(config.storage_options) or None,
                    data_inlining_row_limit=config.data_inlining_row_limit,
                )
            except BaseException:
                self._close_owned_resources()
                raise

    def _close_owned_resources(self) -> None:
        owned_bridge = self._owned_bridge
        owned_driver = self._owned_driver
        self._owned_bridge = None
        self._owned_driver = None
        if owned_bridge is not None and hasattr(owned_bridge, "close"):
            with contextlib.suppress(Exception):
                owned_bridge.close()
        if owned_driver is not None and hasattr(owned_driver, "close"):
            with contextlib.suppress(Exception):
                owned_driver.close()

    def close(self) -> None:
        """Synchronously stop internal actors and close catalog-owned bridges and drivers."""
        if not self._closed:
            self._closed = True
            if hasattr(self._native, "close"):
                with contextlib.suppress(Exception):
                    self._native.close()
            self._close_owned_resources()

    async def aclose(self) -> None:
        """Asynchronously stop internal actors and close catalog-owned bridges and drivers."""
        if not self._closed:
            self._closed = True
            if hasattr(self._native, "close"):
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(self._native.close)
            owned_bridge = self._owned_bridge
            owned_driver = self._owned_driver
            self._owned_bridge = None
            self._owned_driver = None
            if owned_bridge is not None and hasattr(owned_bridge, "close"):
                with contextlib.suppress(Exception):
                    owned_bridge.close()
            if owned_driver is not None:
                close_fn = getattr(owned_driver, "close", None)
                if close_fn is not None:
                    with contextlib.suppress(Exception):
                        res = close_fn()
                        if inspect.isawaitable(res):
                            await res

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def list_namespaces(self, parent: str | Sequence[str] | None = None) -> list[list[str]]:
        """Asynchronously list child namespaces under `parent`."""
        parsed_parent = _parse_namespace(parent) if parent is not None else None
        return list(await self._native.list_namespaces(parsed_parent))

    async def create_namespace(
        self,
        namespace: str | Sequence[str],
        properties: Mapping[str, str] | None = None,
    ) -> None:
        """Asynchronously create a namespace in the catalog."""
        ns = _parse_namespace(namespace)
        await self._native.create_namespace(
            ns,
            dict(properties) if properties is not None else None,
        )

    async def list_tables(self, namespace: str | Sequence[str]) -> list[tuple[list[str], str]]:
        """Asynchronously list tables belonging to `namespace`."""
        ns = _parse_namespace(namespace)
        return list(await self._native.list_tables(ns))

    async def load_table(self, identifier: str | Sequence[str]) -> AsyncLakeTable:
        """Asynchronously load an existing table."""
        ns, name = _parse_identifier(identifier)
        return AsyncLakeTable(await self._native.load_table(ns, name))

    async def create_table(
        self,
        identifier: str | Sequence[str],
        schema: Any,
        *,
        partition_fields: Sequence[tuple[int, int, str, str]] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> AsyncLakeTable:
        """Asynchronously create a new table."""
        ns, name = _parse_identifier(identifier)
        cols = _normalize_schema(schema)
        parts = list(partition_fields) if partition_fields is not None else None
        props = dict(properties) if properties is not None else None
        return AsyncLakeTable(await self._native.create_table(ns, name, cols, parts, props))

    async def drop_table(self, identifier: str | Sequence[str]) -> None:
        """Asynchronously drop a table from the catalog."""
        ns, name = _parse_identifier(identifier)
        await self._native.drop_table(ns, name)


def project_iceberg_to_ducklake(
    iceberg_table: SyncLakeTable,
    ducklake_catalog: SyncLakeCatalog,
    target: str | Sequence[str],
    *,
    snapshot_id: int | None = None,
) -> ProjectionResult:
    """Project an Apache Iceberg snapshot into DuckLake metadata with zero Parquet byte copies."""
    native = _load_native()
    ns, name = _parse_identifier(target)
    raw = native.project_iceberg_to_ducklake(
        iceberg_table._native,
        ducklake_catalog._native,
        ns,
        name,
        snapshot_id,
    )
    return ProjectionResult._from_native_dict(raw)


def project_ducklake_to_iceberg(
    ducklake_table: SyncLakeTable,
    iceberg_catalog: SyncLakeCatalog,
    target: str | Sequence[str],
    *,
    snapshot_id: int | None = None,
    flush_inlined: bool = False,
) -> ProjectionResult:
    """Project a DuckLake snapshot into Apache Iceberg metadata with zero Parquet byte copies."""
    native = _load_native()
    ns, name = _parse_identifier(target)
    raw = native.project_ducklake_to_iceberg(
        ducklake_table._native,
        iceberg_catalog._native,
        ns,
        name,
        snapshot_id,
        flush_inlined,
    )
    return ProjectionResult._from_native_dict(raw)
