"""Shared no-I/O base class for synchronous and asynchronous SQLite WAL drivers."""

from __future__ import annotations

from typing import Any, ClassVar, NoReturn, Protocol

from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.core import VALID_SQLITE_SYNCHRONOUS
from vertebra.db.driver import SQLITE_DIALECT_TAG, CommonDriverMixin, InterfaceError
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "_SQLiteDriverBase",
    "_raise_closed",
)


class _SQLiteClientShape(Protocol):
    """Minimal native SQLite client attributes inspected by `_SQLiteDriverBase`."""

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the writer connection."""
        ...

    @property
    def last_statement_rowid(self) -> int | None:
        """Return the rowid of the last statement executed through a single-call method."""
        ...


class _SQLiteDriverBase[ClientT: _SQLiteClientShape](CommonDriverMixin[SQLiteConfig]):
    """Shared configuration, state inspection, and client lifecycle helpers for SQLite drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "sqlite"
    dialect_tag: ClassVar[int] = SQLITE_DIALECT_TAG

    _client: ClientT | None

    def __init__(
        self,
        config: SQLiteConfig | None = None,
        *,
        broker: Any = None,
        _client: ClientT | None = None,
    ) -> None:
        """Initialize a SQLite driver instance and bind its native client handle."""
        resolved = config or SQLiteConfig()
        if resolved.synchronous not in VALID_SQLITE_SYNCHRONOUS:
            msg = f"Invalid synchronous mode: {resolved.synchronous!r}"
            raise ValueError(msg)
        super().__init__(resolved, broker=broker)
        self._bind_client(_client if _client is not None else self._create_client())

    @property
    def is_in_memory(self) -> bool:
        """Return whether the target database is in-memory."""
        return self.config.is_in_memory

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently active."""
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    @property
    def lastrowid(self) -> int | None:
        """Return the last captured SQLite INSERT rowid on this driver."""
        client = self._client
        return client.last_statement_rowid if client is not None else None

    @property
    def _config(self) -> SQLiteConfig:
        """Return the active SQLiteConfig."""
        return self.config

    def _bind_client(self, client: ClientT | None) -> None:
        """Bind native client methods onto the driver instance."""
        msg = f"{type(self).__name__} must implement _bind_client()"
        raise NotImplementedError(msg)

    def _client_kwargs(self) -> dict[str, Any]:
        """Coerce `SQLiteConfig` fields into keyword arguments for native client construction."""
        return {
            "path": str(self.config.path),
            "wal_mode": bool(self.config.wal_mode),
            "synchronous": str(self.config.synchronous),
            "mmap_size": int(self.config.mmap_size),
            "busy_timeout_ms": int(self.config.busy_timeout_ms),
            "max_readers": int(self.config.max_readers),
            "foreign_keys": bool(self.config.foreign_keys),
            "enable_jsonb": bool(self.config.enable_jsonb),
        }

    def _create_client(self) -> ClientT:
        """Create a new native SQLite client handle."""
        msg = f"{type(self).__name__} must implement _create_client()"
        raise NotImplementedError(msg)

    @staticmethod
    def _load_native_module() -> Any:
        """Import the native `vertebra._sqlite` extension module."""
        return ensure_module(
            "vertebra._sqlite",
            package="vertebra-core[sqlite]",
            extra="sqlite",
        )

    def _require_client(self) -> ClientT:
        """Return the active native client or raise `InterfaceError` if closed."""
        if self._client is None or self._closed:
            msg = "SQLite driver is closed"
            raise InterfaceError(msg)
        return self._client


def _raise_closed(*args: Any, **kwargs: Any) -> NoReturn:
    """Raise the closed-driver error in place of a native call."""
    msg = "SQLite driver is closed"
    raise InterfaceError(msg)
