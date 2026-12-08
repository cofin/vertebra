"""Shared non-I/O base class for synchronous and asynchronous SAP ASE / Sybase (TDS 5.0) drivers."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Protocol

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.sybase.config import SYBASE_DIALECT_TAG, SybaseConfig
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = ("_SybaseDriverBase",)


class _SybaseClientShape(Protocol):
    """Minimal native Sybase client state and telemetry members inspected by ``_SybaseDriverBase``."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        ...

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared statement cache telemetry counters."""
        ...


class _SybaseDriverBase[ClientT: _SybaseClientShape](CommonDriverMixin[SybaseConfig]):
    """Shared dialect metadata, config resolution, identifier validation, and state helpers for Sybase drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "sybase"
    dialect_tag: ClassVar[int] = SYBASE_DIALECT_TAG

    _client: ClientT | None
    _in_transaction: bool

    def __init__(
        self,
        config: SybaseConfig,
        *,
        broker: DriverBroker | None = None,
    ) -> None:
        """Initialize shared Sybase driver state without performing network I/O."""
        super().__init__(config, broker=broker)

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently open."""
        if self._in_transaction:
            return True
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        return dict(self._require_client().lease_stats())

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared statement cache telemetry counters."""
        stats = self._require_client().statement_cache_stats()
        return dict(stats) if stats is not None else None

    def _config_for_database(self, database: str) -> SybaseConfig:
        """Return a validated ``SybaseConfig`` targeting ``database``."""
        return self.config.for_database(database)

    @staticmethod
    def _validate_savepoint_name(name: str) -> str:
        """Validate a Sybase savepoint identifier before sending SQL to the server."""
        validate_identifier(name, "savepoint")
        return name

    @staticmethod
    def _wrap_arrow_cursor(raw_cursor: object) -> ArrowCursor:
        """Wrap a native ``vertebra._vertebra.ArrowCursor`` in ``vertebra.db.arrow.ArrowCursor`` if needed."""
        if isinstance(raw_cursor, ArrowCursor):
            return raw_cursor
        return ArrowCursor(raw_cursor)

    def _ensure_open(self) -> ClientT:
        """Return the open native client or raise ``OperationalError`` if the driver is closed."""
        client = self._client
        if self._closed or client is None or client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client

    def _require_client(self) -> ClientT:
        """Return the attached native client or raise ``OperationalError`` if detached."""
        client = self._client
        if client is None:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client
