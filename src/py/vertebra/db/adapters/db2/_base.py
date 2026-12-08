"""Shared no-I/O base class for synchronous and asynchronous IBM Db2 LUW drivers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, Protocol

from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.db2.config import Db2Config
from vertebra.db.adapters.db2.core import DB2_DIALECT_TAG
from vertebra.db.driver._common import CommonDriverMixin

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = ("_Db2DriverBase",)


class _Db2ClientShape(Protocol):
    """Minimal native Db2 client attributes and zero-I/O telemetry methods inspected by ``_Db2DriverBase``."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    @property
    def cancel_supported(self) -> bool:
        """Return whether the server provided a DRDA interrupt token for query cancellation."""
        ...

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        ...

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared-statement cache telemetry counters."""
        ...


class _Db2PoolShape(Protocol):
    """Minimal pool metric attributes inspected by ``_Db2DriverBase``."""

    @property
    def min_size(self) -> int:
        """Return the minimum pool size."""
        ...

    @property
    def max_size(self) -> int:
        """Return the maximum pool size."""
        ...

    @property
    def size(self) -> int:
        """Return the current total pool size."""
        ...

    @property
    def idle_size(self) -> int:
        """Return the current idle connection count."""
        ...

    @property
    def borrowed_size(self) -> int:
        """Return the current borrowed connection count."""
        ...

    @property
    def closed(self) -> bool:
        """Return whether the pool is closed."""
        ...


class _Db2DriverBase[ClientT: _Db2ClientShape](CommonDriverMixin[Db2Config]):
    """Shared dialect metadata, state accessors, and telemetry helpers for Db2 drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "db2"
    dialect_tag: ClassVar[int] = DB2_DIALECT_TAG

    _client: ClientT | None
    _in_transaction: bool
    _owns_pool: bool
    _pool: Any

    def __init__(
        self,
        config: Db2Config,
        *,
        broker: DriverBroker | None = None,
        client: ClientT | None = None,
        pool: _Db2PoolShape | None = None,
        owns_pool: bool = False,
    ) -> None:
        """Initialize shared non-I/O Db2 driver state."""
        super().__init__(config, broker=broker)
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_in_transaction", False)
        object.__setattr__(self, "_pool", pool)
        object.__setattr__(self, "_owns_pool", owns_pool)

    @property
    def in_transaction(self) -> bool:
        """Return ``True`` when an explicit Db2 transaction is active."""
        if self._in_transaction:
            return True
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    @property
    def cancel_supported(self) -> bool:
        """Return ``True`` when the active Db2 session supports DRDA query interrupts."""
        if self._closed or self._client is None:
            return False
        return bool(self._client.cancel_supported)

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        return dict(self._ensure_open().lease_stats())

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared-statement cache telemetry counters."""
        stats = self._ensure_open().statement_cache_stats()
        return dict(stats) if stats is not None else None

    def pool_metrics(self) -> dict[str, int] | None:
        """Return a snapshot of attached pool metrics, or ``None`` for standalone drivers."""
        pool: _Db2PoolShape | None = self._pool
        if pool is None:
            return None
        return {
            "min_size": int(pool.min_size),
            "max_size": int(pool.max_size),
            "size": int(pool.size),
            "idle_size": int(pool.idle_size),
            "borrowed_size": int(pool.borrowed_size),
        }

    def _check_not_closed(self) -> None:
        """Raise ``InterfaceError`` when the driver has already been closed."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)

    def _ensure_open(self) -> ClientT:
        """Return the open native client or raise ``InterfaceError`` when closed or detached."""
        self._check_not_closed()
        client = self._client
        if client is None or client.closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return client
