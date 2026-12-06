"""Shared no-I/O base class for synchronous and asynchronous SQL Server (TDS 7.4) drivers."""

from __future__ import annotations

from typing import ClassVar, Protocol

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mssql.core import MSSQL_DIALECT_TAG
from vertebra.db.driver._common import CommonDriverMixin

__all__ = ("_MSSQLDriverBase",)


class _MSSQLClientShape(Protocol):
    """Minimal native SQL Server client attributes and telemetry methods inspected by `_MSSQLDriverBase`."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    @property
    def routing_destination(self) -> tuple[str, int] | None:
        """Return the latest `(host, port)` received via TDS `ENVCHANGE` routing."""
        ...

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        ...

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return broker statement cache telemetry counters."""
        ...


class _MSSQLDriverBase[ClientT: _MSSQLClientShape, DialerT](CommonDriverMixin[MSSQLConfig]):
    """Shared dialect metadata, state properties, and telemetry accessors for MSSQL drivers."""

    dialect: ClassVar[str] = "mssql"
    dialect_tag: ClassVar[int] = MSSQL_DIALECT_TAG

    __slots__ = ()

    _client: ClientT | None
    _client_token: str | None
    _dialer: DialerT | None
    _in_transaction: bool

    @property
    def dialer(self) -> DialerT | None:
        """Return the attached Cloud SQL dialer if present."""
        return self._dialer

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently open."""
        if self._in_transaction:
            return True
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    @property
    def routing_destination(self) -> tuple[str, int] | None:
        """Return the latest `(host, port)` received via TDS `ENVCHANGE` routing."""
        if self._client is None:
            return None
        return self._client.routing_destination

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        return dict(self._require_client().lease_stats())

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return broker statement cache telemetry counters."""
        stats = self._require_client().statement_cache_stats()
        return dict(stats) if stats is not None else None

    def _ensure_open(self) -> ClientT:
        """Return the open native client or raise `OperationalError` if the driver is closed."""
        client = self._client
        if self._closed or client is None or client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client

    def _require_client(self) -> ClientT:
        """Return the attached native client or raise `OperationalError` if detached."""
        client = self._client
        if client is None:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client
