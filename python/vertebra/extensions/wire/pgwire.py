"""PostgreSQL Wire Protocol v3.0 server configuration and async lifecycle facade."""

import asyncio
from collections.abc import Callable
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self

import msgspec

from vertebra.extensions.wire import ensure_native_module

if TYPE_CHECKING:
    from vertebra.extensions.wire._native import PgWireServerHandle

__all__ = (
    "PgWireAuthConfig",
    "PgWireConfig",
    "PgWireServer",
    "PgWireTlsConfig",
)

AuthMode = Literal["trust", "cleartext", "scram-sha-256"]


class PgWireTlsConfig(msgspec.Struct, frozen=True):
    """STARTTLS certificate and optional mTLS verification settings for ``PgWireServer``."""

    cert_path: str
    key_path: str
    client_ca_path: str | None = None
    require_tls: bool = False

    def __post_init__(self) -> None:
        """Validate non-empty certificate and private key paths."""
        if not self.cert_path.strip() or not self.key_path.strip():
            msg = "PgWireTlsConfig requires non-empty cert_path and key_path"
            raise ValueError(msg)


class PgWireAuthConfig(msgspec.Struct, frozen=True):
    """Authentication configuration for ``PgWireServer`` with redacted secret repr."""

    mode: AuthMode = "trust"
    users: dict[str, str] = msgspec.field(default_factory=dict)
    scram_iterations: int = 4096

    def __post_init__(self) -> None:
        """Validate authentication mode and SCRAM PBKDF2 iteration bounds."""
        mode_value: object = self.mode
        if mode_value not in {"trust", "cleartext", "scram-sha-256"}:
            msg = f"Unsupported PGWire auth mode: {mode_value!r}"
            raise ValueError(msg)
        if not (4096 <= self.scram_iterations <= 1_000_000):
            msg = f"scram_iterations must be in 4096..=1000000, got {self.scram_iterations}"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting user passwords."""
        return (
            f"PgWireAuthConfig(mode={self.mode!r}, "
            f"user_count={len(self.users)}, "
            f"scram_iterations={self.scram_iterations})"
        )


class PgWireConfig(msgspec.Struct, frozen=True):
    """Immutable server configuration for ``PgWireServer``."""

    host: str = "127.0.0.1"
    port: int = 5432
    auth: PgWireAuthConfig = msgspec.field(default_factory=PgWireAuthConfig)
    tls: PgWireTlsConfig | None = None
    require_tls: bool = False
    max_connections: int = 1024
    max_message_bytes: int = 16_777_216
    default_batch_rows: int = 1024
    server_version: str = "16.0 (Vertebra)"

    def __post_init__(self) -> None:
        """Validate port, connection ceiling, and message bounds."""
        if not (0 <= self.port <= 65_535):
            msg = f"port must be in 0..=65535, got {self.port}"
            raise ValueError(msg)
        if self.max_connections < 1:
            msg = "max_connections must be >= 1"
            raise ValueError(msg)
        if self.max_message_bytes < 64:
            msg = "max_message_bytes must be >= 64"
            raise ValueError(msg)
        if self.default_batch_rows < 1:
            msg = "default_batch_rows must be >= 1"
            raise ValueError(msg)

    @property
    def effective_require_tls(self) -> bool:
        """Return whether plaintext startup packets must be rejected."""
        return self.require_tls or (self.tls is not None and self.tls.require_tls)


class PgWireServer:
    """Async context manager wrapping ``vertebra.extensions.wire._native.PgWireServerHandle``."""

    def __init__(
        self,
        config: PgWireConfig | None = None,
        *,
        query_callback: Callable[..., Any] | None = None,
    ) -> None:
        """Create a lazy ``PgWireServer`` facade without requiring the native wheel at import time.

        Args:
            config: Immutable ``PgWireConfig`` settings (defaults to localhost:5432 trust mode).
            query_callback: Optional callable ``(sql, params, session) -> None | str | (columns, rows)``.
        """
        self._config = config or PgWireConfig()
        self._query_callback = query_callback
        self._handle: PgWireServerHandle | None = None

    @property
    def config(self) -> PgWireConfig:
        """Return the immutable ``PgWireConfig``."""
        return self._config

    @property
    def local_addr(self) -> str | None:
        """Return the bound ``host:port`` address while running, or ``None``."""
        if self._handle is None:
            return None
        return self._handle.local_addr

    @property
    def is_running(self) -> bool:
        """Return ``True`` when the underlying native server accept loop is active."""
        return self._handle is not None and self._handle.is_running

    def start_sync(self) -> str:
        """Bind and start the native PGWire server synchronously, returning ``host:port``."""
        handle = self._ensure_handle()
        return handle.start()

    def stop_sync(self) -> None:
        """Stop the native PGWire server synchronously (safe and idempotent when already stopped)."""
        if self._handle is not None:
            self._handle.stop()

    async def start(self) -> str:
        """Bind and start the native PGWire server without blocking the event loop."""
        return await asyncio.to_thread(self.start_sync)

    async def stop(self) -> None:
        """Stop the native PGWire server gracefully without blocking the event loop."""
        await asyncio.to_thread(self.stop_sync)

    async def __aenter__(self) -> Self:
        """Start the PGWire server when entering an ``async with`` block."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Stop the PGWire server when exiting an ``async with`` block."""
        await self.stop()

    def __repr__(self) -> str:
        """Return a redacted representation omitting authentication secrets."""
        return (
            f"PgWireServer(host={self._config.host!r}, port={self._config.port}, "
            f"auth_mode={self._config.auth.mode!r}, running={self.is_running})"
        )

    def _ensure_handle(self) -> "PgWireServerHandle":
        """Lazily construct the native ``PgWireServerHandle`` on first start."""
        handle = self._handle
        if handle is None:
            native = ensure_native_module()
            tls = self._config.tls
            created: PgWireServerHandle = native.PgWireServerHandle(
                self._config.host,
                self._config.port,
                auth_mode=self._config.auth.mode,
                users=dict(self._config.auth.users) if self._config.auth.users else None,
                scram_iterations=self._config.auth.scram_iterations,
                tls_cert_path=tls.cert_path if tls is not None else None,
                tls_key_path=tls.key_path if tls is not None else None,
                tls_client_ca_path=tls.client_ca_path if tls is not None else None,
                require_tls=self._config.effective_require_tls,
                max_connections=self._config.max_connections,
                max_message_bytes=self._config.max_message_bytes,
                default_batch_rows=self._config.default_batch_rows,
                server_version=self._config.server_version,
                query_callback=self._query_callback,
            )
            self._handle = created
            return created
        return handle
