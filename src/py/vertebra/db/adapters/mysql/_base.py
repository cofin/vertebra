"""Shared no-I/O base class for synchronous and asynchronous MySQL and MariaDB drivers."""

from __future__ import annotations

from typing import Any, ClassVar, Protocol

import msgspec

from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.driver import (
    AZURE_MYSQL_SCOPE,
    AzureEntraTokenProvider,
    OperationalError,
)
from vertebra.db.driver._common import MYSQL_DIALECT_TAG, CommonDriverMixin

__all__ = ("_MySQLDriverBase",)


class _MySQLClientShape(Protocol):
    """Minimal native MySQL client attributes inspected by `_MySQLDriverBase`."""

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the client."""
        ...

    @property
    def is_closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def connection_id(self) -> int | None:
        """Return the active MySQL server `CONNECTION_ID()` when connected."""
        ...

    def statement_cache_len(self) -> int:
        """Return the number of binary prepared statements cached in the session LRU."""
        ...


class _MySQLDriverBase[ClientT: _MySQLClientShape](CommonDriverMixin[MySQLConfig]):
    """Shared configuration, state inspection, and no-I/O helpers for MySQL drivers."""

    dialect: ClassVar[str] = "mysql"
    dialect_tag: ClassVar[int] = MYSQL_DIALECT_TAG

    __slots__ = ()

    _client: ClientT | None
    _owns_client: bool
    _client_token: str | None
    _dialer: Any
    _savepoint_seq: int
    _lastrowid: int | None
    _has_broker: bool

    def __init__(
        self,
        config: MySQLConfig | None = None,
        *,
        client: ClientT | None = None,
        dialer: Any = None,
        broker: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize a MySQL driver instance with merged configuration and optional client handle."""
        if config is None:
            config = MySQLConfig(**kwargs) if kwargs else MySQLConfig()
        elif kwargs:
            merged = {f: getattr(config, f) for f in config.__struct_fields__}
            merged.update(kwargs)
            config = MySQLConfig(**merged)

        if isinstance(config.token_provider, AzureEntraTokenProvider):
            config = msgspec.structs.replace(
                config,
                token_provider=config.token_provider.with_default_scope(AZURE_MYSQL_SCOPE),
            )

        super().__init__(config, broker=broker)
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_owns_client", client is None)
        object.__setattr__(self, "_client_token", None)
        object.__setattr__(self, "_dialer", dialer)
        object.__setattr__(self, "_savepoint_seq", 0)
        object.__setattr__(self, "_lastrowid", None)
        object.__setattr__(self, "_has_broker", self._broker is not None)

    def __repr__(self) -> str:
        """Return a redacted representation of the driver."""
        provider_name = type(self.config.token_provider).__name__ if self.config.token_provider is not None else None
        return (
            f"{type(self).__name__}(host={self.config.host!r}, port={self.config.port}, "
            f"user={self.config.user!r}, database={self.config.database!r}, "
            f"ssl_mode={self.config.canonical_ssl_mode!r}, password='***', "
            f"token_provider={provider_name!r})"
        )

    @property
    def dialer(self) -> Any:
        """Return the optional Cloud SQL dialer attached to this driver."""
        return self._dialer

    @property
    def raw_client(self) -> ClientT:
        """Return the underlying native MySQL client instance."""
        return self._get_client()

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on this client."""
        if self._client is None:
            return False
        return bool(self._client.in_transaction)

    @property
    def connection_id(self) -> int | None:
        """Return the active MySQL server `CONNECTION_ID()` when connected."""
        if self._client is None:
            return None
        cid = self._client.connection_id
        return int(cid) if cid is not None else None

    @property
    def lastrowid(self) -> int | None:
        """Return the `AUTO_INCREMENT` ID from the most recent `INSERT` statement."""
        return self._lastrowid

    def statement_cache_len(self) -> int:
        """Return the number of binary prepared statements cached in the session LRU."""
        if self._client is None:
            return 0
        return self._client.statement_cache_len()

    def _ensure_open(self) -> None:
        """Raise `OperationalError` if this driver or its active client is closed."""
        if self._closed or (self._client is not None and self._client.is_closed):
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)

    def _get_client(self, *, force_refresh: bool = False) -> ClientT:
        """Return or initialize the underlying native MySQL client instance."""
        msg = f"{type(self).__name__} must implement _get_client()"
        raise NotImplementedError(msg)
