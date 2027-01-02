"""Apache Arrow Flight and Flight SQL server configuration and async lifecycle facades."""

import asyncio
from collections.abc import Callable, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

import msgspec

from vertebra.extensions.wire import ensure_native_module

if TYPE_CHECKING:
    from vertebra.extensions.wire._native import FlightServerHandle, FlightSqlServerHandle

__all__ = (
    "FlightAuthConfig",
    "FlightConfig",
    "FlightServer",
    "FlightSqlServer",
    "FlightTlsConfig",
)


class FlightTlsConfig(msgspec.Struct, frozen=True):
    """TLS (`h2` ALPN) and optional mTLS certificate configuration for Arrow Flight servers."""

    cert_path: str
    key_path: str
    client_ca_path: str | None = None

    def __post_init__(self) -> None:
        """Validate non-empty certificate and private key paths."""
        if not self.cert_path.strip() or not self.key_path.strip():
            msg = "FlightTlsConfig requires non-empty cert_path and key_path"
            raise ValueError(msg)
        if self.client_ca_path is not None and not self.client_ca_path.strip():
            msg = "FlightTlsConfig.client_ca_path must not be empty when set"
            raise ValueError(msg)


class FlightAuthConfig(msgspec.Struct, frozen=True):
    """JWKS Bearer JWT authentication configuration for Arrow Flight with redacted repr."""

    jwks_uri: str | None = None
    static_jwks_json: str | None = None
    issuers: tuple[str, ...] = ()
    audiences: tuple[str, ...] = ()
    algorithms: tuple[str, ...] = ("RS256", "ES256", "EdDSA")

    def __post_init__(self) -> None:
        """Validate that at least one JWKS source is set and neither source is whitespace-only."""
        if self.jwks_uri is not None and not self.jwks_uri.strip():
            msg = "FlightAuthConfig.jwks_uri must not be empty or whitespace-only"
            raise ValueError(msg)
        if self.static_jwks_json is not None and not self.static_jwks_json.strip():
            msg = "FlightAuthConfig.static_jwks_json must not be empty or whitespace-only"
            raise ValueError(msg)
        if self.jwks_uri is None and self.static_jwks_json is None:
            msg = "FlightAuthConfig requires jwks_uri or static_jwks_json"
            raise ValueError(msg)
        if not self.algorithms:
            msg = "FlightAuthConfig.algorithms must contain at least one algorithm"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting inline JWKS key material."""
        return (
            f"FlightAuthConfig(has_jwks_uri={self.jwks_uri is not None}, "
            f"has_static_jwks={self.static_jwks_json is not None}, "
            f"issuer_count={len(self.issuers)}, audience_count={len(self.audiences)}, "
            f"algorithms={self.algorithms!r})"
        )


class FlightConfig(msgspec.Struct, frozen=True):
    """Immutable server configuration for ``FlightServer`` and ``FlightSqlServer``."""

    host: str = "127.0.0.1"
    port: int = 8815
    tls: FlightTlsConfig | None = None
    enable_h2c: bool = False
    auth: FlightAuthConfig | None = None
    max_decoding_message_size: int = 16_777_216
    max_encoding_message_size: int = 16_777_216
    stream_buffer_batches: int = 4
    max_connections: int = 1024
    max_prepared_statements: int = 4096
    prepared_statement_ttl_secs: int = 1800
    server_name: str = "Vertebra Flight SQL"

    def __post_init__(self) -> None:
        """Validate transport mode, message limits, and prepared-statement bounds."""
        if not (0 <= self.port <= 65_535):
            msg = f"port must be in 0..=65535, got {self.port}"
            raise ValueError(msg)
        if self.tls is None and not self.enable_h2c:
            msg = "FlightConfig requires either tls or enable_h2c=True"
            raise ValueError(msg)
        if self.max_decoding_message_size < 1024:
            msg = "max_decoding_message_size must be >= 1024"
            raise ValueError(msg)
        if self.max_encoding_message_size < 1024:
            msg = "max_encoding_message_size must be >= 1024"
            raise ValueError(msg)
        if self.stream_buffer_batches < 1:
            msg = "stream_buffer_batches must be >= 1"
            raise ValueError(msg)
        if self.max_connections < 1:
            msg = "max_connections must be >= 1"
            raise ValueError(msg)
        if self.max_prepared_statements < 1:
            msg = "max_prepared_statements must be >= 1"
            raise ValueError(msg)
        if self.prepared_statement_ttl_secs < 1:
            msg = "prepared_statement_ttl_secs must be >= 1"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting auth key material."""
        return (
            f"FlightConfig(host={self.host!r}, port={self.port}, "
            f"tls={self.tls is not None}, enable_h2c={self.enable_h2c}, "
            f"auth={self.auth!r}, stream_buffer_batches={self.stream_buffer_batches}, "
            f"max_connections={self.max_connections})"
        )


class FlightServer:
    """Async context manager wrapping ``vertebra.extensions.wire._native.FlightServerHandle``."""

    def __init__(
        self,
        config: FlightConfig,
        *,
        do_get_callback: Callable[..., Any] | None = None,
        get_flight_info_callback: Callable[..., Any] | None = None,
        list_flights_callback: Callable[..., Any] | None = None,
        do_put_callback: Callable[..., Any] | None = None,
        do_exchange_callback: Callable[..., Any] | None = None,
        list_actions_callback: Callable[..., Any] | None = None,
        do_action_callback: Callable[..., Any] | None = None,
        handshake_callback: Callable[..., Any] | None = None,
    ) -> None:
        """Create a lazy ``FlightServer`` facade without importing the native wheel eagerly.

        Args:
            config: Immutable ``FlightConfig`` settings.
            do_get_callback: Synchronous callable ``(ticket: bytes, principal: dict) -> Arrow stream | (cols, rows)``.
            get_flight_info_callback: Optional synchronous callable ``(descriptor: dict, principal: dict) -> dict``.
            list_flights_callback: Optional synchronous callable ``(criteria: bytes, principal: dict) -> list[dict]``.
            do_put_callback: Optional synchronous callable ``(descriptor: dict | None, ipc: bytes, principal: dict) -> bytes | None``.
            do_exchange_callback: Optional synchronous callable ``(descriptor: dict | None, ipc: bytes, principal: dict) -> Arrow stream | (cols, rows)``.
            list_actions_callback: Optional synchronous callable ``(principal: dict) -> list[tuple[str, str]]``.
            do_action_callback: Optional synchronous callable ``(action_type: str, body: bytes, principal: dict) -> list[bytes] | bytes | None``.
            handshake_callback: Optional synchronous callable ``(payload: bytes, metadata: dict) -> tuple[bytes, dict] | bytes | None``.
        """
        self._config = config
        self._do_get_callback = do_get_callback
        self._get_flight_info_callback = get_flight_info_callback
        self._list_flights_callback = list_flights_callback
        self._do_put_callback = do_put_callback
        self._do_exchange_callback = do_exchange_callback
        self._list_actions_callback = list_actions_callback
        self._do_action_callback = do_action_callback
        self._handshake_callback = handshake_callback
        self._handle: FlightServerHandle | None = None

    @property
    def config(self) -> FlightConfig:
        """Return the immutable ``FlightConfig``."""
        return self._config

    @property
    def local_addr(self) -> str | None:
        """Return the bound ``host:port`` address while running, or ``None``."""
        if self._handle is None:
            return None
        return self._handle.local_addr

    @property
    def is_running(self) -> bool:
        """Return ``True`` when the underlying native Flight server accept loop is active."""
        return self._handle is not None and self._handle.is_running

    def start_sync(self) -> str:
        """Bind and start the native Arrow Flight server synchronously, returning ``host:port``."""
        handle = self._ensure_handle()
        return handle.start()

    def stop_sync(self) -> None:
        """Stop the native Arrow Flight server synchronously (idempotent when already stopped)."""
        if self._handle is not None:
            self._handle.stop()

    async def start(self) -> str:
        """Bind and start the native Arrow Flight server without blocking the event loop."""
        return await asyncio.to_thread(self.start_sync)

    async def stop(self) -> None:
        """Stop the native Arrow Flight server gracefully without blocking the event loop."""
        await asyncio.to_thread(self.stop_sync)

    async def __aenter__(self) -> Self:
        """Start the Arrow Flight server when entering an ``async with`` block."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Stop the Arrow Flight server when exiting an ``async with`` block."""
        await self.stop()

    def __repr__(self) -> str:
        """Return a redacted representation omitting auth key material."""
        return (
            f"FlightServer(host={self._config.host!r}, port={self._config.port}, "
            f"tls={self._config.tls is not None}, enable_h2c={self._config.enable_h2c}, "
            f"running={self.is_running})"
        )

    def _ensure_handle(self) -> "FlightServerHandle":
        """Lazily construct the native ``FlightServerHandle`` on first start."""
        handle = self._handle
        if handle is None:
            native = ensure_native_module()
            tls = self._config.tls
            auth = self._config.auth
            created: FlightServerHandle = native.FlightServerHandle(
                self._config.host,
                self._config.port,
                enable_h2c=self._config.enable_h2c,
                tls_cert_path=tls.cert_path if tls is not None else None,
                tls_key_path=tls.key_path if tls is not None else None,
                tls_client_ca_path=tls.client_ca_path if tls is not None else None,
                jwks_uri=auth.jwks_uri if auth is not None else None,
                static_jwks_json=auth.static_jwks_json if auth is not None else None,
                jwks_issuers=list(auth.issuers) if auth is not None and auth.issuers else None,
                jwks_audiences=list(auth.audiences) if auth is not None and auth.audiences else None,
                jwks_algorithms=list(auth.algorithms) if auth is not None else None,
                max_decoding_message_size=self._config.max_decoding_message_size,
                max_encoding_message_size=self._config.max_encoding_message_size,
                stream_buffer_batches=self._config.stream_buffer_batches,
                max_connections=self._config.max_connections,
                do_get_callback=self._do_get_callback,
                get_flight_info_callback=self._get_flight_info_callback,
                list_flights_callback=self._list_flights_callback,
                do_put_callback=self._do_put_callback,
                do_exchange_callback=self._do_exchange_callback,
                list_actions_callback=self._list_actions_callback,
                do_action_callback=self._do_action_callback,
                handshake_callback=self._handshake_callback,
            )
            self._handle = created
            return created
        return handle


class FlightSqlServer:
    """Async context manager wrapping ``vertebra.extensions.wire._native.FlightSqlServerHandle``."""

    def __init__(
        self,
        config: FlightConfig,
        *,
        query_callback: Callable[..., Any] | None = None,
        prepare_callback: Callable[..., Any] | None = None,
        catalogs: Sequence[str] | None = None,
        schemas: Sequence[tuple[str, str]] | None = None,
        tables: Sequence[Mapping[str, Any]] | None = None,
        table_types: Sequence[str] | None = None,
    ) -> None:
        """Create a lazy ``FlightSqlServer`` facade without importing the native wheel eagerly.

        Args:
            config: Immutable ``FlightConfig`` settings.
            query_callback: Synchronous callable ``(sql: str, params_ipc: bytes | None, principal: dict) -> Arrow stream | (cols, rows)``.
            prepare_callback: Optional synchronous callable ``(sql: str, principal: dict) -> (dataset_schema, param_schema)``.
            catalogs: Optional sequence of catalog names advertised by ``CommandGetCatalogs``.
            schemas: Optional sequence of ``(catalog, db_schema)`` tuples for ``CommandGetDbSchemas``.
            tables: Optional sequence of table descriptors ``{catalog, schema, name, table_type, arrow_schema?}``.
            table_types: Optional sequence of table type names for ``CommandGetTableTypes``.
        """
        self._config = config
        self._query_callback = query_callback
        self._prepare_callback = prepare_callback
        self._catalogs = list(catalogs) if catalogs is not None else None
        self._schemas = list(schemas) if schemas is not None else None
        self._tables = list(tables) if tables is not None else None
        self._table_types = list(table_types) if table_types is not None else None
        self._handle: FlightSqlServerHandle | None = None

    @property
    def config(self) -> FlightConfig:
        """Return the immutable ``FlightConfig``."""
        return self._config

    @property
    def local_addr(self) -> str | None:
        """Return the bound ``host:port`` address while running, or ``None``."""
        if self._handle is None:
            return None
        return self._handle.local_addr

    @property
    def is_running(self) -> bool:
        """Return ``True`` when the underlying native Flight SQL server accept loop is active."""
        return self._handle is not None and self._handle.is_running

    def start_sync(self) -> str:
        """Bind and start the native Arrow Flight SQL server synchronously, returning ``host:port``."""
        handle = self._ensure_handle()
        return handle.start()

    def stop_sync(self) -> None:
        """Stop the native Arrow Flight SQL server synchronously (idempotent when already stopped)."""
        if self._handle is not None:
            self._handle.stop()

    async def start(self) -> str:
        """Bind and start the native Arrow Flight SQL server without blocking the event loop."""
        return await asyncio.to_thread(self.start_sync)

    async def stop(self) -> None:
        """Stop the native Arrow Flight SQL server gracefully without blocking the event loop."""
        await asyncio.to_thread(self.stop_sync)

    async def __aenter__(self) -> Self:
        """Start the Arrow Flight SQL server when entering an ``async with`` block."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Stop the Arrow Flight SQL server when exiting an ``async with`` block."""
        await self.stop()

    def __repr__(self) -> str:
        """Return a redacted representation omitting auth key material."""
        return (
            f"FlightSqlServer(host={self._config.host!r}, port={self._config.port}, "
            f"tls={self._config.tls is not None}, enable_h2c={self._config.enable_h2c}, "
            f"running={self.is_running})"
        )

    def _ensure_handle(self) -> "FlightSqlServerHandle":
        """Lazily construct the native ``FlightSqlServerHandle`` on first start."""
        handle = self._handle
        if handle is None:
            native = ensure_native_module()
            tls = self._config.tls
            auth = self._config.auth
            created: FlightSqlServerHandle = native.FlightSqlServerHandle(
                self._config.host,
                self._config.port,
                enable_h2c=self._config.enable_h2c,
                tls_cert_path=tls.cert_path if tls is not None else None,
                tls_key_path=tls.key_path if tls is not None else None,
                tls_client_ca_path=tls.client_ca_path if tls is not None else None,
                jwks_uri=auth.jwks_uri if auth is not None else None,
                static_jwks_json=auth.static_jwks_json if auth is not None else None,
                jwks_issuers=list(auth.issuers) if auth is not None and auth.issuers else None,
                jwks_audiences=list(auth.audiences) if auth is not None and auth.audiences else None,
                jwks_algorithms=list(auth.algorithms) if auth is not None else None,
                max_decoding_message_size=self._config.max_decoding_message_size,
                max_encoding_message_size=self._config.max_encoding_message_size,
                stream_buffer_batches=self._config.stream_buffer_batches,
                max_connections=self._config.max_connections,
                max_prepared_statements=self._config.max_prepared_statements,
                prepared_statement_ttl_secs=self._config.prepared_statement_ttl_secs,
                server_name=self._config.server_name,
                query_callback=self._query_callback,
                prepare_callback=self._prepare_callback,
                catalogs=self._catalogs,
                schemas=self._schemas,
                tables=self._tables,
                table_types=self._table_types,
            )
            self._handle = created
            return created
        return handle
