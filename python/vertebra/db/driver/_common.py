"""Common base configuration and driver mixin for Vertebra database drivers."""

import asyncio
import contextlib
import functools
import os
import re
import sys
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, Protocol, Self, TypeGuard, cast
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import msgspec

from vertebra._vertebra import InterfaceError, LeaseBroker, NotFoundError, PoolExhaustedError, hydrate_rows_vectorcall
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError, ToolPolicyError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import quote_dialect_identifier, validate_identifier
from vertebra.utils.type_guards import is_coroutine_callable, is_msgspec_struct_type

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

__all__ = (
    "BIGQUERY_DIALECT_TAG",
    "DATABRICKS_DIALECT_TAG",
    "DATAFUSION_DIALECT_TAG",
    "DB2_DIALECT_TAG",
    "DUCKDB_DIALECT_TAG",
    "MONGODB_DIALECT_TAG",
    "MSSQL_DIALECT_TAG",
    "MUTATING_VERBS",
    "MYSQL_DIALECT_TAG",
    "ORACLE_DIALECT_TAG",
    "POSTGRES_DIALECT_TAG",
    "REDIS_DIALECT_TAG",
    "SNOWFLAKE_DIALECT_TAG",
    "SPANGRES_DIALECT_TAG",
    "SPANNER_GOOGLESQL_DIALECT_TAG",
    "SQLITE_DIALECT_TAG",
    "SYBASE_DIALECT_TAG",
    "VALKEY_DIALECT_TAG",
    "BaseDatabaseConfig",
    "CommonDriverMixin",
    "DriverBroker",
    "build_dialer_driver",
    "cached_pid",
    "can_fetch_structs_schema",
    "hydrate_query_rows",
    "leading_verb",
    "normalize_tls_profile",
    "prepare_tabular_insert",
    "redact_dsn",
    "reject_nul_bytes",
    "validate_pem_bytes",
    "validate_port",
)

MUTATING_VERBS: Final[frozenset[str]] = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "CREATE",
        "ALTER",
        "DROP",
        "TRUNCATE",
        "EXECUTE",
        "CALL",
        "GRANT",
        "REVOKE",
        "EXPORT",
        "LOAD",
    }
)

type DriverBroker = LeaseBroker | _SyncTransportShape | _AsyncTransportShape | _BrokerLeaseSourceShape

POSTGRES_DIALECT_TAG: Final[int] = 1
MYSQL_DIALECT_TAG: Final[int] = 2
SQLITE_DIALECT_TAG: Final[int] = 3
ORACLE_DIALECT_TAG: Final[int] = 4
MSSQL_DIALECT_TAG: Final[int] = 5
DUCKDB_DIALECT_TAG: Final[int] = 6
BIGQUERY_DIALECT_TAG: Final[int] = 7
SPANNER_GOOGLESQL_DIALECT_TAG: Final[int] = 8
SPANGRES_DIALECT_TAG: Final[int] = 9
REDIS_DIALECT_TAG: Final[int] = 10
VALKEY_DIALECT_TAG: Final[int] = 11
DATAFUSION_DIALECT_TAG: Final[int] = 12
DATABRICKS_DIALECT_TAG: Final[int] = 13
MONGODB_DIALECT_TAG: Final[int] = 14
DB2_DIALECT_TAG: Final[int] = 15
SYBASE_DIALECT_TAG: Final[int] = 16
SNOWFLAKE_DIALECT_TAG: Final[int] = 17


class BaseDatabaseConfig(FrozenBaseStruct, frozen=True):
    """Base configuration struct for built-in Vertebra database and cache drivers."""

    dialect_tag: ClassVar[int] = 0
    url_schemes: ClassVar[tuple[str, ...]] = ()
    driver_module: ClassVar[str] = ""
    sync_driver_name: ClassVar[str] = ""
    async_driver_name: ClassVar[str] = ""
    requires_statement_autocommit: ClassVar[bool] = False

    @property
    def effective_direct_dsn(self) -> str:
        """Return the effective direct connection DSN or URL for migrations and pooler bypass."""
        for attr in ("direct_dsn", "dsn", "database", "path"):
            value = getattr(self, attr, None)
            if value:
                return str(value)
        return ""

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Parse a connection URL and keyword overrides into this configuration struct."""
        _ = (url, overrides)
        msg = f"{cls.__name__} does not implement from_url()"
        raise NotImplementedError(msg)

    def pool_key(self) -> tuple[Any, ...] | None:
        """Return a deterministic shared-pool fingerprint tuple, or `None` when unshareable."""
        msg = f"{type(self).__name__} does not implement pool_key()"
        raise NotImplementedError(msg)

    def resolve_driver_classes(self) -> tuple[type[Any], type[Any]]:
        """Lazily import `driver_module` and return `(sync_driver_cls, async_driver_cls)`."""
        if not self.driver_module or not self.sync_driver_name or not self.async_driver_name:
            msg = f"{type(self).__name__} does not declare driver_module, sync_driver_name, and async_driver_name"
            raise NotImplementedError(msg)
        mod = ensure_module(self.driver_module)
        return getattr(mod, self.sync_driver_name), getattr(mod, self.async_driver_name)

    def build_sync_driver(self, registry: Any) -> Any:
        """Instantiate the synchronous driver for this configuration."""
        sync_cls, _ = self.resolve_driver_classes()
        return sync_cls(self, broker=self._resolve_registry_broker(registry))

    def build_async_driver(self, registry: Any) -> Any:
        """Instantiate the asynchronous driver for this configuration."""
        _, async_cls = self.resolve_driver_classes()
        return async_cls(self, broker=self._resolve_registry_broker(registry))

    def _resolve_registry_broker(self, registry: Any) -> DriverBroker | None:
        """Return the broker configured on this config or inherited from ``registry``."""
        broker = getattr(self, "broker", None)
        if broker is None and registry is not None:
            broker = getattr(registry, "_broker", None)
        return cast("DriverBroker | None", broker)


class CommonDriverMixin[ConfigT: BaseDatabaseConfig]:
    """Shared attributes, SHM lease helpers, SQL trace annotation, and row hydration for drivers.

    Broker leases are taken at connection checkout and released when the connection or client closes.
    """

    __slots__ = ("_broker", "_broker_kind", "_closed", "config")

    dialect_tag: ClassVar[int] = 0
    _cursor_backed: ClassVar[bool] = False

    def __init__(self, config: ConfigT, *, broker: DriverBroker | None = None) -> None:
        self.config: ConfigT = config
        resolved_broker = broker if broker is not None else getattr(config, "broker", None)
        self._broker_kind: int = self._classify_driver_broker(resolved_broker)
        self._broker: DriverBroker | None = cast("DriverBroker | None", resolved_broker)
        self._closed: bool = False

    @property
    def broker(self) -> DriverBroker | None:
        """Return the optional shared-memory broker attached to this driver."""
        return self._broker

    @property
    def closed(self) -> bool:
        """Return `True` when the driver has been closed."""
        return self._closed

    def write_arrow_shm(self, table: Any) -> memoryview:
        """Serialize a PyArrow Table, RecordBatch, or row sequence into a shared-memory Arrow IPC buffer."""
        return cast("memoryview", _arrow_module().write_arrow_shm(table))

    def hydrate_rows(
        self,
        rows: Sequence[Any],
        columns: Sequence[str],
        schema_type: type[Any] | None = None,
    ) -> list[Any]:
        """Hydrate tabular rows into dictionaries or typed `schema_type` instances."""
        return cast("list[Any]", _arrow_module().hydrate_rows_with_schema(rows, columns, schema_type))

    def _no_row_error(self) -> NotFoundError:
        """Return the exception raised when a single-row read matches 0 rows."""
        return NotFoundError("Query returned no rows")

    def _coerce_scalar(self, value: Any, value_type: type[Any] | None) -> Any:
        """Coerce a scalar result value to `value_type` when requested."""
        if value_type is not None and value is not None:
            return _schema_module().to_value_type(value, value_type)
        return value

    @staticmethod
    def _build_limit_count_sql(sql: str) -> str | None:
        """Return a companion `COUNT(*)` query for limited `SELECT` statements, if supported."""
        _ = sql
        return None

    def _acquire_broker_lease(self, timeout_ms: int | None = None, bind_key_hash: int = 0) -> Any:
        """Acquire a connection lease from the shared-memory broker, waiting up to the acquire timeout.

        Args:
            timeout_ms: Longest wait for a free slot; defaults to the config's ``acquire_timeout``.
            bind_key_hash: Pool key that partitions the broker, or ``0``.

        Returns:
            The lease, or ``None`` when no broker is attached.

        Raises:
            InterfaceError: If the broker is an async transport or async lease source.
            PoolExhaustedError: If no slot frees before the timeout.
        """
        broker = self._broker
        if broker is None:
            return None
        kind = self._broker_kind
        wait_ms = self._lease_timeout_ms() if timeout_ms is None else timeout_ms
        if kind == _BROKER_NATIVE:
            lease = cast("LeaseBroker", broker).acquire(_CACHED_PID, 0, wait_ms, bind_key_hash)
            if lease is None:
                raise self._lease_timeout_error(wait_ms)
            return lease
        if kind == _BROKER_SYNC_TRANSPORT:
            return cast("_SyncTransportShape", broker).acquire(_CACHED_PID, wait_ms)
        if kind == _BROKER_SYNC_SOURCE:
            lease = cast("_BrokerLeaseSourceShape", broker).acquire(bind_key="default", worker_id=_CACHED_PID)
            if lease is None:
                raise self._lease_timeout_error(wait_ms)
            return lease
        msg = "Async broker transport cannot acquire leases synchronously; use SyncBrokerTransport"
        raise InterfaceError(msg)

    async def _acquire_broker_lease_async(self, timeout_ms: int | None = None, bind_key_hash: int = 0) -> Any:
        """Acquire a connection lease without blocking the event loop.

        A native ``LeaseBroker`` is polled with ``try_acquire``; when every slot is leased, the task
        awaits ``wait_for_wake_async`` until any process releases one or the timeout passes, so the
        loop keeps running the tasks that hold leases. Async transports and lease sources are awaited directly.

        Args:
            timeout_ms: Longest wait for a free slot; defaults to the config's ``acquire_timeout``.
            bind_key_hash: Pool key that partitions the broker, or ``0``.

        Returns:
            The lease, or ``None`` when no broker is attached.

        Raises:
            PoolExhaustedError: If no slot frees before the timeout.
        """
        broker = self._broker
        if broker is None:
            return None
        kind = self._broker_kind
        wait_ms = self._lease_timeout_ms() if timeout_ms is None else timeout_ms
        if kind == _BROKER_NATIVE:
            native = cast("LeaseBroker", broker)
            loop = asyncio.get_running_loop()
            deadline = loop.time() + wait_ms / 1000
            pid = _CACHED_PID
            while True:
                seq = native.wake_seq()
                lease = native.try_acquire(pid, 0, bind_key_hash)
                if lease is not None:
                    return lease
                remaining_ms = int((deadline - loop.time()) * 1000)
                if remaining_ms <= 0:
                    native.record_timeout()
                    raise self._lease_timeout_error(wait_ms)
                await native.wait_for_wake_async(seq, remaining_ms)
        if kind == _BROKER_ASYNC_TRANSPORT:
            return await cast("_AsyncTransportShape", broker).acquire(_CACHED_PID, wait_ms)
        if kind == _BROKER_ASYNC_SOURCE:
            lease = await cast("_BrokerLeaseSourceShape", broker).acquire(bind_key="default", worker_id=_CACHED_PID)
            if lease is None:
                raise self._lease_timeout_error(wait_ms)
            return lease
        return await run_sync(self._acquire_broker_lease, wait_ms, bind_key_hash)

    def _attach_lease_releaser(self, client: Any, lease: Any) -> bool:
        """Attach a broker lease releaser to ``client`` when a lease was acquired."""
        if lease is None:
            return False
        client.attach_lease(_lease_releaser(self._broker, lease))
        return True

    async def _attach_checkout_lease_async(self, client: Any, timeout_ms: int | None = None) -> bool:
        """Acquire a checkout lease without blocking the event loop and attach its releaser to ``client``.

        Raises:
            PoolExhaustedError: If no slot frees before the timeout.
        """
        lease = await self._acquire_broker_lease_async(timeout_ms)
        return self._attach_lease_releaser(client, lease)

    async def _acquire_pid_lease_async(self) -> Any:
        """Acquire a PID-bound lease without blocking the event loop.

        Raises:
            PoolExhaustedError: If no slot frees before the acquire timeout.
        """
        if self._broker is None:
            return None
        return await self._acquire_broker_lease_async()

    def _attach_checkout_lease(self, client: Any, timeout_ms: int | None = None) -> bool:
        """Acquire a checkout lease and attach its releaser to ``client.attach_lease``.

        Raises:
            PoolExhaustedError: If no slot frees before the timeout.
        """
        lease = self._acquire_broker_lease(timeout_ms)
        return self._attach_lease_releaser(client, lease)

    def _acquire_pid_lease(self) -> Any:
        """Acquire a PID-bound lease from the shared-memory broker.

        Raises:
            PoolExhaustedError: If no slot frees before the acquire timeout.
        """
        if self._broker is None:
            return None
        return self._acquire_broker_lease()

    def _lease_timeout_ms(self) -> int:
        """Return the lease wait from the config's ``acquire_timeout`` seconds, 30 when unset."""
        return int(float(getattr(self.config, "acquire_timeout", _DEFAULT_LEASE_TIMEOUT_S)) * 1000)

    @staticmethod
    def _lease_timeout_error(wait_ms: int) -> PoolExhaustedError:
        """Build the error raised when every shared connection lease stays taken for ``wait_ms``."""
        return PoolExhaustedError(
            f"no shared connection lease became free within {wait_ms / 1000:g}s: every process attached to "
            "the broker is using its full budget. Raise VERTEBRA_BROKER_POOL_SIZE or "
            "VERTEBRA_BROKER_MAX_OVERFLOW, lower concurrency, or raise the driver's acquire_timeout."
        )

    def _release_pid_lease(self, lease: Any) -> None:
        """Release a previously acquired PID-bound lease back to its broker."""
        broker = self._broker
        if lease is None or broker is None:
            return
        if self._broker_kind == _BROKER_NATIVE:
            with contextlib.suppress(RuntimeError, OSError):
                cast("LeaseBroker", broker).release(lease.slot_index, lease.generation)
            return
        with contextlib.suppress(RuntimeError, OSError, InterfaceError):
            release_lease(broker, lease)

    @staticmethod
    def _annotate_sql(sql: str, *, propagate_trace: bool = True) -> str:
        """Append an OpenTelemetry `traceparent` SQL comment when trace propagation is enabled and active."""
        if not propagate_trace:
            return sql
        otel_mod = sys.modules.get("vertebra.telemetry.otel")
        if otel_mod is None:
            return sql
        ctx = otel_mod.TraceContext.current()
        if ctx is None:
            return sql
        return f"{sql} /*traceparent='{ctx.format()}'*/"

    @staticmethod
    def _classify_driver_broker(broker: object) -> int:
        """Validate and classify a driver broker once when bound to a driver."""
        if broker is None:
            return _BROKER_NONE
        if isinstance(broker, LeaseBroker):
            return _BROKER_NATIVE
        transport_mod = sys.modules.get("vertebra.extensions.broker.transport")
        if transport_mod is not None:
            sync_transport_cls = getattr(transport_mod, "SyncBrokerTransport", None)
            if sync_transport_cls is not None and isinstance(broker, sync_transport_cls):
                return _BROKER_SYNC_TRANSPORT
            async_transport_cls = getattr(transport_mod, "AsyncBrokerTransport", None)
            if async_transport_cls is not None and isinstance(broker, async_transport_cls):
                return _BROKER_ASYNC_TRANSPORT
        acquire = getattr(broker, "acquire", None)
        quarantine = getattr(broker, "quarantine", None)
        if callable(acquire) and callable(quarantine):
            if is_coroutine_callable(acquire):
                return _BROKER_ASYNC_SOURCE
            return _BROKER_SYNC_SOURCE
        msg = (
            f"Unsupported broker type {type(broker).__name__!r}: expected LeaseBroker, "
            "SyncBrokerTransport, AsyncBrokerTransport, SyncBrokerLeaseSource, "
            "or AsyncBrokerLeaseSource"
        )
        raise TypeError(msg)


def build_dialer_driver(config: BaseDatabaseConfig, registry: Any, *, sync: bool) -> Any:
    """Instantiate a sync or async driver with shared broker and optional cloud dialer.

    Args:
        config: Database configuration declaring driver classes, ``broker``, and ``to_cloud_dialer_config()``.
        registry: Optional ``DatabaseRegistry`` supplying shared broker and cloud dialer instances.
        sync: When ``True``, instantiate the synchronous driver; otherwise instantiate the async driver.

    Returns:
        Instantiated synchronous or asynchronous database driver.
    """
    sync_cls, async_cls = config.resolve_driver_classes()
    driver_cls = sync_cls if sync else async_cls
    dialer_config = cast("_DialerConfig", config)
    broker = dialer_config.broker if dialer_config.broker is not None else getattr(registry, "_broker", None)
    dialer = (
        registry.get_dialer(dialer_cfg, sync=sync)
        if registry is not None and (dialer_cfg := dialer_config.to_cloud_dialer_config()) is not None
        else None
    )
    return driver_cls(config, dialer=dialer, broker=broker)


def normalize_tls_profile(value: object, *, strict_unsupported_by: str | None = None) -> str:
    """Return the lowercase TLS profile name, rejecting invalid or unsupported values.

    Args:
        value: Raw TLS profile value from config, URL, or DSN options.
        strict_unsupported_by: Engine label when the driver does not support ``strict``.

    Returns:
        Normalized profile name (``"compatible"`` or ``"strict"``).

    Raises:
        ImproperConfigurationError: If ``value`` is not ``compatible`` or ``strict``, or if ``strict``
            is requested for an engine named by ``strict_unsupported_by``.
    """
    normalized = value.strip().lower() if isinstance(value, str) else ""
    if normalized not in _VALID_TLS_PROFILES:
        msg = f"invalid TLS profile {value!r}: expected `compatible` or `strict`"
        raise ImproperConfigurationError(msg)
    if normalized == "strict" and strict_unsupported_by is not None:
        msg = (
            f"tls_profile `strict` is not available for the {strict_unsupported_by} driver: "
            "its TLS setup does not expose protocol version or key exchange group selection; "
            "use `compatible`"
        )
        raise ImproperConfigurationError(msg)
    return normalized


def can_fetch_structs_schema(schema_type: object) -> TypeGuard[type[msgspec.Struct]]:
    """Return `True` when `schema_type` is a `msgspec.Struct` eligible for direct native `fetch_structs`."""
    return (
        is_msgspec_struct_type(schema_type)
        and not schema_type.__struct_config__.forbid_unknown_fields
        and _schema_module().can_vectorcall_hydrate_schema(schema_type)
    )


def prepare_tabular_insert(
    table_name: str,
    data: Any,
    columns: Sequence[str] | None,
    dialect: str,
) -> tuple[str, list[tuple[Any, ...]]] | None:
    """Validate identifiers and build an `INSERT INTO` statement and row payload for tabular Arrow inputs."""
    validate_identifier(table_name, "table_name", allow_dots=True)
    if columns is not None:
        for col in columns:
            validate_identifier(str(col), "column", allow_dots=False)
    rows, cols = _arrow_module().table_to_rows_and_cols(data, columns)
    for col in cols:
        validate_identifier(str(col), "column", allow_dots=False)
    if not rows or not cols:
        return None
    quoted_table = quote_dialect_identifier(table_name, dialect)
    col_list = ", ".join(quote_dialect_identifier(str(col), dialect) for col in cols)
    placeholders = ", ".join("?" for _ in cols)
    return f"INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders})", rows


def hydrate_query_rows(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    *,
    schema_type: type[Any] | None = None,
    normalize_nested: bool = True,
) -> list[Any]:
    """Hydrate query rows into dictionaries or `schema_type` instances via C-API vectorcall or `to_schema`."""
    if not rows:
        return []
    col_tuple = tuple(columns)
    if schema_type is None or schema_type is dict:
        return [dict(zip(col_tuple, row, strict=False)) for row in rows]
    schema_mod = _schema_module()
    if schema_mod.can_vectorcall_hydrate_schema(schema_type):
        return hydrate_rows_vectorcall(schema_type, list(rows), col_tuple)
    dicts = [dict(zip(col_tuple, row, strict=False)) for row in rows]
    return list(schema_mod.to_schema(dicts, schema_type=schema_type, normalize_nested=normalize_nested))


def leading_verb(sql: str) -> str:
    """Return the uppercased leading SQL verb while rejecting multi-statement SQL.

    Raises:
        ToolPolicyError: When `sql` contains more than one statement separated by `;`.
    """
    body = sql.rstrip().rstrip(";").rstrip()
    if ";" in body:
        raise ToolPolicyError(
            "Multi-statement SQL is not allowed; submit one statement per call and pass values "
            "containing ';' as query parameters"
        )
    cleaned = _LEADING_COMMENT_RE.sub("", body).lstrip(" (;\t\r\n")
    return cleaned.split(None, 1)[0].rstrip(";(,").upper() if cleaned else ""


_LEADING_COMMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:--[^\n]*(?:\n|$)\s*|#[^\n]*(?:\n|$)\s*|/\*.*?\*/\s*)+",
    re.DOTALL,
)

_VALID_TLS_PROFILES: Final[frozenset[str]] = frozenset({"compatible", "strict"})

_DEFAULT_LEASE_TIMEOUT_S: Final[float] = 30.0
"""Seconds a checkout waits for a shared connection lease when the config sets no ``acquire_timeout``."""

_BROKER_NONE: Final[int] = 0
_BROKER_NATIVE: Final[int] = 1
_BROKER_SYNC_TRANSPORT: Final[int] = 2
_BROKER_ASYNC_TRANSPORT: Final[int] = 3
_BROKER_SYNC_SOURCE: Final[int] = 4
_BROKER_ASYNC_SOURCE: Final[int] = 5

_CACHED_PID: int = os.getpid()


def cached_pid() -> int:
    """Return the process PID cached across calls and refreshed after ``os.fork()``."""
    return _CACHED_PID


def _refresh_cached_pid() -> None:
    """Refresh the cached worker PID in child processes after ``os.fork()``."""
    global _CACHED_PID
    _CACHED_PID = os.getpid()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_refresh_cached_pid)


class _DialerConfig(Protocol):
    """Structural contract for configs that expose broker and cloud dialer settings."""

    broker: Any

    def to_cloud_dialer_config(self) -> Any:
        """Return a cloud dialer config when enabled, else ``None``."""


class _SyncTransportShape(Protocol):
    """Structural shape of ``SyncBrokerTransport``."""

    def acquire(self, worker_id: int = 0, timeout_ms: int = 30_000, /) -> Any:
        """Acquire a lease synchronously."""

    def quarantine(self, target: Any, /) -> Any:
        """Quarantine a broken lease."""


class _AsyncTransportShape(Protocol):
    """Structural shape of ``AsyncBrokerTransport``."""

    def acquire(self, worker_id: int = 0, timeout_ms: int = 30_000, /) -> "Awaitable[Any]":
        """Acquire a lease asynchronously."""
        ...

    def quarantine(self, target: Any, /) -> "Awaitable[Any]":
        """Quarantine a broken lease."""
        ...


class _BrokerLeaseSourceShape(Protocol):
    """Structural shape shared by ``SyncBrokerLeaseSource`` and ``AsyncBrokerLeaseSource``."""

    def acquire(self, *, bind_key: str | None = None, worker_id: int = 0) -> Any:
        """Acquire a lease from the source."""

    def quarantine(self, lease: Any, /) -> Any:
        """Quarantine a broken lease."""


def redact_dsn(
    dsn: str,
    *,
    redacted_query_keys: frozenset[str] = frozenset(),
    token: str = "[REDACTED]",
) -> str:
    """Return ``dsn`` with any embedded URI password or matching query parameter replaced by ``token``."""
    parsed = urlparse(dsn)
    redacted_query = parsed.query
    if parsed.query and redacted_query_keys:
        pairs = parse_qsl(parsed.query, keep_blank_values=True)
        if any(k.lower() in redacted_query_keys for k, _ in pairs):
            redacted_pairs = [(k, token if k.lower() in redacted_query_keys else v) for k, v in pairs]
            redacted_query = urlencode(redacted_pairs)
    if parsed.password is None:
        if redacted_query == parsed.query:
            return dsn
        return urlunparse(parsed._replace(query=redacted_query))
    host_part = f"[{parsed.hostname}]" if parsed.hostname and ":" in parsed.hostname else (parsed.hostname or "")
    if parsed.port is not None:
        host_part = f"{host_part}:{parsed.port}"
    user_part = f"{parsed.username}:{token}@" if parsed.username is not None else f":{token}@"
    return urlunparse(parsed._replace(netloc=f"{user_part}{host_part}", query=redacted_query))


def validate_port(port: object, *, label: str = "port") -> None:
    """Validate an explicit TCP port as a non-boolean integer in ``1..=65535``."""
    if isinstance(port, bool) or not isinstance(port, int) or port < 1 or port > 65535:
        msg = f"{label} must be in 1..=65535 (got {port})"
        raise ImproperConfigurationError(msg)


def validate_pem_bytes(pem: object, field_name: str, *, config_name: str = "Config") -> None:
    """Validate that optional PEM bytes contain PEM header and footer markers."""
    if pem is None:
        return
    if not isinstance(pem, (bytes, bytearray, memoryview)) or b"-----BEGIN " not in pem or b"-----END " not in pem:
        msg = f"Invalid PEM bundle in {config_name}.{field_name}: missing PEM header/footer"
        raise ImproperConfigurationError(msg)


def reject_nul_bytes(value: str, field_name: str) -> None:
    """Raise ``ImproperConfigurationError`` when ``value`` contains a NUL byte."""
    if "\x00" in value:
        msg = f"{field_name} must not contain NUL bytes"
        raise ImproperConfigurationError(msg)


def release_lease(broker: DriverBroker | None, lease: Any) -> None:
    """Return a lease to its broker using the typed broker or lease contract."""
    if broker is None or lease is None:
        return
    if isinstance(broker, LeaseBroker):
        with contextlib.suppress(RuntimeError):
            broker.release(lease.slot_index, lease.generation)
        return
    release_sync = getattr(lease, "release_sync", None)
    if callable(release_sync):
        with contextlib.suppress(RuntimeError):
            release_sync()
        return
    release = getattr(lease, "release", None)
    if callable(release) and not is_coroutine_callable(release):
        with contextlib.suppress(RuntimeError):
            release()


def _arrow_module() -> Any:
    return sys.modules.get("vertebra.db.arrow") or ensure_module("vertebra.db.arrow")


def _schema_module() -> Any:
    return sys.modules.get("vertebra.utils.schema") or ensure_module("vertebra.utils.schema")


def _lease_releaser(broker: DriverBroker | None, lease: Any) -> "Callable[[], None]":
    """Return a zero-argument callable that releases the lease and holds no driver reference."""
    return functools.partial(release_lease, broker, lease)
