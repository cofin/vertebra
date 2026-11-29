"""Common base configuration and driver mixin for Vertebra database drivers."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import os
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self

from vertebra._vertebra import InterfaceError, PoolExhaustedError
from vertebra.db.arrow import (
    _hydrate_rows_with_schema,
    write_arrow_shm,
)
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

__all__ = (
    "BIGQUERY_DIALECT_TAG",
    "DATAFUSION_DIALECT_TAG",
    "DUCKDB_DIALECT_TAG",
    "MSSQL_DIALECT_TAG",
    "MYSQL_DIALECT_TAG",
    "ORACLE_DIALECT_TAG",
    "POSTGRES_DIALECT_TAG",
    "REDIS_DIALECT_TAG",
    "SPANGRES_DIALECT_TAG",
    "SPANNER_GOOGLESQL_DIALECT_TAG",
    "SQLITE_DIALECT_TAG",
    "VALKEY_DIALECT_TAG",
    "BaseDatabaseConfig",
    "CommonDriverMixin",
)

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

_DEFAULT_LEASE_TIMEOUT_S: Final[float] = 30.0
"""Seconds a checkout waits for a shared connection lease when the config sets no ``acquire_timeout``."""


class BaseDatabaseConfig(FrozenBaseStruct, frozen=True, gc=False):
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
        broker = getattr(self, "broker", None)
        if broker is None and registry is not None:
            broker = getattr(registry, "_broker", None)
        return sync_cls(self, broker=broker)

    def build_async_driver(self, registry: Any) -> Any:
        """Instantiate the asynchronous driver for this configuration."""
        _, async_cls = self.resolve_driver_classes()
        broker = getattr(self, "broker", None)
        if broker is None and registry is not None:
            broker = getattr(registry, "_broker", None)
        return async_cls(self, broker=broker)


class CommonDriverMixin[ConfigT: BaseDatabaseConfig]:
    """Shared attributes, SHM lease helpers, SQL trace annotation, and row hydration for drivers.

    Broker leases are taken at connection checkout and released when the connection or client closes.
    """

    dialect_tag: ClassVar[int] = 0

    __slots__ = ("_broker", "_broker_lease_plan", "_closed", "config")

    def __init__(self, config: ConfigT, *, broker: Any = None) -> None:
        self.config: ConfigT = config
        self._broker: Any = broker if broker is not None else getattr(config, "broker", None)
        self._broker_lease_plan: _BrokerLeasePlan | None = None
        self._closed: bool = False

    @property
    def broker(self) -> Any:
        """Return the optional shared-memory `LeaseBroker` attached to this driver."""
        return self._broker

    @property
    def closed(self) -> bool:
        """Return `True` when the driver has been closed."""
        return self._closed

    def write_arrow_shm(self, table: Any) -> memoryview:
        """Serialize a PyArrow Table, RecordBatch, or row sequence into a shared-memory Arrow IPC buffer."""
        return write_arrow_shm(table)

    def hydrate_rows(
        self,
        rows: Sequence[Any],
        columns: Sequence[str],
        schema_type: type[Any] | None = None,
    ) -> list[Any]:
        """Hydrate tabular rows into dictionaries or typed `schema_type` instances."""
        return _hydrate_rows_with_schema(rows, columns, schema_type)

    def _lease_plan(self) -> _BrokerLeasePlan:
        """Return the cached lease call plan for the attached broker, rebuilding it when the broker changes."""
        broker = self._broker
        try:
            plan = self._broker_lease_plan
        except AttributeError:
            plan = None
        if plan is None or plan.broker is not broker:
            plan = _BrokerLeasePlan(broker)
            self._broker_lease_plan = plan
        return plan

    def _acquire_broker_lease(self, timeout_ms: int | None = None, bind_key_hash: int = 0) -> Any:
        """Acquire a connection lease from the shared-memory broker, waiting up to the acquire timeout.

        Args:
            timeout_ms: Longest wait for a free slot; defaults to the config's ``acquire_timeout``.
            bind_key_hash: Pool key that partitions the broker, or ``0``.

        Returns:
            The lease, or ``None`` when no broker is attached.

        Raises:
            InterfaceError: If the broker is an async transport.
            PoolExhaustedError: If no slot frees before the timeout.
        """
        broker = self._broker
        if broker is None:
            return None
        wait_ms = self._lease_timeout_ms() if timeout_ms is None else timeout_ms
        plan = self._lease_plan()
        if plan.has_acquire:
            if plan.acquire_is_coroutine:
                msg = "Async broker transport cannot acquire leases synchronously; use SyncSHMBrokerTransport"
                raise InterfaceError(msg)
            lease = broker.acquire(os.getpid(), **plan.acquire_kwargs(wait_ms, bind_key_hash))
            if lease is None:
                raise self._lease_timeout_error(wait_ms)
            return lease
        lease_table = getattr(broker, "lease_table", None)
        if lease_table is not None:
            lease = lease_table.acquire(os.getpid())
            if lease is None:
                raise self._lease_timeout_error(wait_ms)
            return lease
        return None

    async def _acquire_broker_lease_async(self, timeout_ms: int | None = None, bind_key_hash: int = 0) -> Any:
        """Acquire a connection lease without blocking the event loop.

        A native ``LeaseBroker`` is polled with ``try_acquire``; when every slot is leased, the task
        awaits ``wait_for_wake_async`` until any process releases one or the timeout passes, so the
        loop keeps running the tasks that hold leases. Async transports are awaited directly.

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
        wait_ms = self._lease_timeout_ms() if timeout_ms is None else timeout_ms
        plan = self._lease_plan()
        if plan.acquire_is_coroutine:
            lease = await broker.acquire(os.getpid(), **plan.acquire_kwargs(wait_ms, bind_key_hash))
            if lease is None:
                raise self._lease_timeout_error(wait_ms)
            return lease
        try_acquire = getattr(broker, "try_acquire", None)
        wait_for_wake: Callable[[int, int], Awaitable[int]] | None = getattr(broker, "wait_for_wake_async", None)
        if not (callable(try_acquire) and callable(wait_for_wake)):
            return self._acquire_broker_lease(wait_ms, bind_key_hash)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_ms / 1000
        pid = os.getpid()
        while True:
            seq = broker.wake_seq()
            lease = try_acquire(pid, bind_key_hash=bind_key_hash)
            if lease is not None:
                return lease
            remaining_ms = int((deadline - loop.time()) * 1000)
            if remaining_ms <= 0:
                broker.record_timeout()
                raise self._lease_timeout_error(wait_ms)
            await wait_for_wake(seq, remaining_ms)

    async def _attach_checkout_lease_async(self, client: Any, timeout_ms: int | None = None) -> bool:
        """Acquire a checkout lease without blocking the event loop and attach its releaser to ``client``.

        Raises:
            PoolExhaustedError: If no slot frees before the timeout.
        """
        lease = await self._acquire_broker_lease_async(timeout_ms)
        if lease is None:
            return False
        client.attach_lease(_lease_releaser(self._broker, self._lease_plan(), lease))
        return True

    async def _acquire_pid_lease_async(self) -> Any:
        """Acquire a PID-bound lease without blocking the event loop.

        Raises:
            PoolExhaustedError: If no slot frees before the acquire timeout.
        """
        return await self._acquire_broker_lease_async()

    def _attach_checkout_lease(self, client: Any, timeout_ms: int | None = None) -> bool:
        """Acquire a checkout lease and attach its releaser to ``client.attach_lease``.

        Raises:
            PoolExhaustedError: If no slot frees before the timeout.
        """
        lease = self._acquire_broker_lease(timeout_ms)
        if lease is None:
            return False
        client.attach_lease(_lease_releaser(self._broker, self._lease_plan(), lease))
        return True

    def _acquire_pid_lease(self) -> Any:
        """Acquire a PID-bound lease from the shared-memory broker.

        Raises:
            PoolExhaustedError: If no slot frees before the acquire timeout.
        """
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
        """Release a previously acquired PID-bound lease back to the `LeaseBroker`."""
        broker = self._broker
        if lease is None or broker is None:
            return
        plan = self._lease_plan()
        release_method = plan.lease_release_method(lease)
        if release_method is not None:
            with contextlib.suppress(Exception):
                getattr(lease, release_method)()
            return
        if plan.has_sync_release:
            with contextlib.suppress(Exception):
                broker.release(lease.slot_index, lease.generation)

    @staticmethod
    def _annotate_sql(sql: str, *, propagate_trace: bool = True) -> str:
        """Append an OpenTelemetry `traceparent` SQL comment when trace propagation is enabled."""
        if not propagate_trace:
            return sql
        ctx = TraceContext.current()
        if ctx is not None:
            return f"{sql} /*traceparent='{ctx.format()}'*/"
        return sql


class _BrokerLeasePlan:
    """Signature facts about one broker's lease API, inspected once instead of on every query."""

    __slots__ = (
        "_self_releasing_lease_types",
        "accepts_bind_key_hash",
        "accepts_timeout_ms",
        "acquire_is_coroutine",
        "broker",
        "has_acquire",
        "has_sync_release",
    )

    def __init__(self, broker: Any) -> None:
        self.broker: Any = broker
        acquire_fn = getattr(broker, "acquire", None)
        self.has_acquire: bool = callable(acquire_fn)
        self.acquire_is_coroutine: bool = self.has_acquire and inspect.iscoroutinefunction(acquire_fn)
        self.accepts_timeout_ms: bool = True
        self.accepts_bind_key_hash: bool = False
        if acquire_fn is not None and self.has_acquire:
            params: Any = None
            with contextlib.suppress(TypeError, ValueError):
                params = inspect.signature(acquire_fn).parameters
            if params is not None:
                has_var_kw = any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values())
                self.accepts_timeout_ms = has_var_kw or "timeout_ms" in params
                self.accepts_bind_key_hash = has_var_kw or "bind_key_hash" in params
        release_fn = getattr(broker, "release", None)
        self.has_sync_release: bool = callable(release_fn) and not inspect.iscoroutinefunction(release_fn)
        self._self_releasing_lease_types: dict[type, str | None] = {}

    def acquire_kwargs(self, timeout_ms: int, bind_key_hash: int) -> dict[str, Any]:
        """Return the keyword arguments the broker's `acquire` accepts."""
        kwargs: dict[str, Any] = {}
        if self.accepts_timeout_ms:
            kwargs["timeout_ms"] = timeout_ms
        if self.accepts_bind_key_hash:
            kwargs["bind_key_hash"] = bind_key_hash
        return kwargs

    def lease_release_method(self, lease: Any) -> str | None:
        """Return the synchronous self-release method name on ``lease`` if available."""
        lease_type = type(lease)
        if lease_type in self._self_releasing_lease_types:
            return self._self_releasing_lease_types[lease_type]
        release_fn = getattr(lease, "release", None)
        method_name: str | None = None
        if callable(release_fn) and not inspect.iscoroutinefunction(release_fn):
            method_name = "release"
        else:
            release_sync_fn = getattr(lease, "release_sync", None)
            if callable(release_sync_fn) and not inspect.iscoroutinefunction(release_sync_fn):
                method_name = "release_sync"
        self._self_releasing_lease_types[lease_type] = method_name
        return method_name

    def lease_releases_itself(self, lease: Any) -> bool:
        """Return whether `lease` exposes a synchronous self-release method, cached per lease type."""
        return self.lease_release_method(lease) is not None


def _release_lease(broker: Any, plan: _BrokerLeasePlan, lease: Any) -> None:
    """Return a lease to its broker using the release shape the plan recorded."""
    if broker is None or lease is None:
        return
    release_method = plan.lease_release_method(lease)
    if release_method is not None:
        with contextlib.suppress(RuntimeError):
            getattr(lease, release_method)()
        return
    if not (hasattr(lease, "slot_index") and hasattr(lease, "generation")):
        return
    if plan.has_sync_release:
        with contextlib.suppress(RuntimeError):
            broker.release(lease.slot_index, lease.generation)
        return
    lease_table = getattr(broker, "lease_table", None)
    if lease_table is not None:
        with contextlib.suppress(RuntimeError):
            lease_table.release(lease.slot_index, lease.generation)


def _lease_releaser(broker: Any, plan: _BrokerLeasePlan, lease: Any) -> Callable[[], None]:
    """Return a zero-argument callable that releases the lease and holds no driver reference."""
    return functools.partial(_release_lease, broker, plan, lease)
