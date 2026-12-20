"""Shared RESP3 cluster structs, exception types, CRC16-XMODEM hash slots, redirect parsers, and driver bases."""

import asyncio
import collections
import contextlib
import logging
import sys
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, Self, cast
from urllib.parse import urlparse

import msgspec

from vertebra._vertebra import DatabaseError
from vertebra.db.cloud import AZURE_REDIS_SCOPE, AzureEntraTokenProvider
from vertebra.db.driver import CommonDriverMixin, OperationalError
from vertebra.db.driver._common import BaseDatabaseConfig
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from collections.abc import Awaitable, Sequence

    from vertebra.db.cloud import DatabaseTokenProvider

__all__ = (
    "HASH_SLOT_COUNT",
    "NON_KEY_COMMANDS",
    "BaseRESPConfig",
    "ClusterRedirect",
    "PubSubMessage",
    "RESP3Error",
    "_AsyncRESPDriverBase",
    "_RESPDriverBase",
    "_SyncRESPDriverBase",
    "crc16_xmodem",
    "hash_slot",
    "is_resp_auth_rejection",
    "parse_cluster_redirect",
)

HASH_SLOT_COUNT: Final[int] = 16384
NON_KEY_COMMANDS: Final[frozenset[str]] = frozenset(
    {
        "ASKING",
        "AUTH",
        "CLIENT",
        "CLUSTER",
        "COMMAND",
        "ECHO",
        "EXEC",
        "FLUSHALL",
        "FLUSHDB",
        "HELLO",
        "INFO",
        "MULTI",
        "PING",
        "PSUBSCRIBE",
        "PUNSUBSCRIBE",
        "QUIT",
        "READONLY",
        "READWRITE",
        "ROLE",
        "SELECT",
        "SENTINEL",
        "SSUBSCRIBE",
        "SUBSCRIBE",
        "SUNSUBSCRIBE",
        "UNSUBSCRIBE",
    }
)


class ClusterRedirect(FrozenBaseStruct, frozen=True, gc=False):
    """Parsed RESP Cluster MOVED or ASK redirection directive."""

    kind: Literal["MOVED", "ASK"]
    slot: int
    host: str
    port: int

    @classmethod
    def parse(cls, error_message: str | bytes) -> "ClusterRedirect | None":
        """Parse a MOVED or ASK error string into a ClusterRedirect struct."""
        return parse_cluster_redirect(error_message)


class PubSubMessage(FrozenBaseStruct, frozen=True, gc=False):
    """RESP3 multiplexed Pub/Sub push message."""

    kind: str
    channel: str
    payload: bytes
    pattern: str | None = None


class RESP3Error(DatabaseError):
    """Exception raised when a RESP3 server returns an error frame."""

    def __init__(self, message: str, *, next_offset: int = 0) -> None:
        super().__init__(message)
        self.next_offset = next_offset


def crc16_xmodem(
    data: bytes | bytearray | memoryview | str,
    *,
    native_module: Literal["vertebra.db.adapters.redis._native", "vertebra.db.adapters.valkey._native"] | None = None,
) -> int:
    """Compute the CRC16-XMODEM checksum for RESP cluster keys via the native RESP companion extension."""
    raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
    _, native = _resolve_resp_native(native_module)
    return int(native.crc16_xmodem(raw))


def hash_slot(
    key: str | bytes,
    *,
    native_module: Literal["vertebra.db.adapters.redis._native", "vertebra.db.adapters.valkey._native"] | None = None,
) -> int:
    """Compute the RESP cluster hash slot (0..16383) for a key string or bytes."""
    raw = key if isinstance(key, bytes) else key.encode("utf-8")
    resolved_name, native = _resolve_resp_native(native_module)
    if resolved_name == "vertebra.db.adapters.valkey._native":
        return int(native.valkey_hash_slot(raw))
    return int(native.hash_slot(raw))


def parse_cluster_redirect(
    error_message: str | bytes,
    *,
    native_module: Literal["vertebra.db.adapters.redis._native", "vertebra.db.adapters.valkey._native"] | None = None,
) -> ClusterRedirect | None:
    """Parse a RESP Cluster MOVED or ASK redirection error."""
    msg_str = (
        error_message.decode("utf-8", errors="replace") if isinstance(error_message, bytes) else str(error_message)
    )
    _, native = _resolve_resp_native(native_module)
    parsed = native.parse_cluster_redirect(msg_str)
    if parsed is None:
        return None
    parsed_kind, slot, host, port = parsed
    return ClusterRedirect(
        kind="MOVED" if parsed_kind == "MOVED" else "ASK",
        slot=slot,
        host=host,
        port=port,
    )


def is_resp_auth_rejection(exc: BaseException) -> bool:
    """Return True when ``exc`` represents a RESP authentication rejection."""
    detail = str(exc).upper()
    return any(
        token in detail
        for token in (
            "WRONGPASS",
            "NOAUTH",
            "UNAUTH",
            "ERRAUTH",
            "AUTHENTICATIONFAILED",
            "AUTHENTICATION FAILED",
            "INVALID USERNAME-PASSWORD PAIR",
            "AUTH FAILED",
        )
    )


class BaseRESPConfig(BaseDatabaseConfig, frozen=True, kw_only=True):
    """Shared frozen configuration base for Redis and Valkey RESP3 adapters."""

    dialect: ClassVar[str] = "resp"
    url: str = "redis://localhost:6379/0"
    username: str | None = None
    password: str | None = None
    client_name: str = "vertebra"
    protocol: Literal[2, 3] = 3
    topology: Literal["standalone", "sentinel", "cluster"] = "standalone"
    sentinel_service_name: str | None = None
    sentinel_master_name: str | None = None
    sentinel_nodes: tuple[tuple[str, int] | str, ...] = ()
    sentinel_username: str | None = None
    sentinel_password: str | None = None
    cluster_enabled: bool = False
    cluster_nodes: tuple[tuple[str, int] | str, ...] = ()
    max_redirections: int = 5
    enable_client_side_caching: bool = False
    enable_client_tracking: bool = False
    client_tracking_prefixes: tuple[str, ...] = ()
    client_cache_capacity: int = 4096
    max_cached_keys: int = 4096
    client_cache_ttl_seconds: float | None = None
    enable_gcp_iam_auth: bool = False
    iam_auth_enabled: bool = False
    token_provider: Any = None
    iam_token_provider: Any = None
    max_connections: int = 32
    tls_profile: Literal["compatible", "strict"] = "compatible"
    """TLS profile for TLS connections; `strict` allows only TLS 1.3 with `X25519MLKEM768`, `SECP384R1MLKEM1024`, or `SECP384R1` key exchange and needs a `rediss://` or `valkeys://` URL."""
    shared_pubsub_socket: bool = False
    broker: Any = None

    def __post_init__(self) -> None:
        cls_name = type(self).__name__
        raw_profile: Any = self.tls_profile
        normalized_profile = raw_profile.strip().lower() if isinstance(raw_profile, str) else ""
        if normalized_profile not in {"compatible", "strict"}:
            raise ImproperConfigurationError(
                f"invalid TLS profile {self.tls_profile!r}: expected `compatible` or `strict`"
            )
        if normalized_profile == "strict" and not self.url.strip().lower().startswith(("rediss://", "valkeys://")):
            raise ImproperConfigurationError(
                f"{cls_name}.tls_profile='strict' requires a TLS connection; use a `rediss://` or `valkeys://` URL"
            )
        msgspec.structs.force_setattr(self, "tls_profile", normalized_profile)
        if (
            self.token_provider is not None
            and self.iam_token_provider is not None
            and self.token_provider is not self.iam_token_provider
        ):
            raise ImproperConfigurationError(
                f"Cannot configure both token_provider and iam_token_provider on {cls_name}"
            )
        provider = self.token_provider if self.token_provider is not None else self.iam_token_provider
        gcp_iam_flag = bool(
            getattr(self, "enable_gcp_memorystore_iam", False) or self.iam_auth_enabled or self.enable_gcp_iam_auth
        )
        if gcp_iam_flag and _is_database_token_provider(provider):
            raise ImproperConfigurationError(
                f"Cannot combine GCP IAM authentication (enable_gcp_iam_auth=True) with a "
                f"DatabaseTokenProvider on {cls_name}; configure one credential mechanism"
            )
        if isinstance(self.token_provider, AzureEntraTokenProvider):
            msgspec.structs.force_setattr(
                self, "token_provider", self.token_provider.with_default_scope(AZURE_REDIS_SCOPE)
            )
        if isinstance(self.iam_token_provider, AzureEntraTokenProvider):
            msgspec.structs.force_setattr(
                self, "iam_token_provider", self.iam_token_provider.with_default_scope(AZURE_REDIS_SCOPE)
            )
        if self.sentinel_username and not self.sentinel_password:
            raise ImproperConfigurationError(
                f"{cls_name}.sentinel_username requires sentinel_password to be configured"
            )
        if self.shared_pubsub_socket and self.protocol != 3:
            raise ImproperConfigurationError(f"{cls_name}.shared_pubsub_socket requires RESP3 (protocol=3)")

    def __repr__(self) -> str:
        """Return a redacted representation that omits passwords and token secrets."""
        provider = self.token_provider if self.token_provider is not None else self.iam_token_provider
        provider_name = type(provider).__name__ if provider is not None else None
        return (
            f"{type(self).__name__}(url={self._redact_url(self.url)!r}, username={self.username!r}, "
            f"password={'***' if self.password is not None else None!r}, "
            f"protocol={self.protocol!r}, topology={self.topology!r}, "
            f"sentinel_username={self.sentinel_username!r}, "
            f"sentinel_password={'***' if self.sentinel_password is not None else None!r}, "
            f"enable_gcp_iam_auth={self.enable_gcp_iam_auth!r}, "
            f"token_provider={provider_name!r})"
        )

    @property
    def effective_cache_capacity(self) -> int:
        """Return the configured LRU client cache capacity."""
        if self.client_cache_capacity != 4096:
            return self.client_cache_capacity
        if self.max_cached_keys != 4096:
            return self.max_cached_keys
        return self.client_cache_capacity

    @property
    def effective_iam_enabled(self) -> bool:
        """Return True when GCP Memorystore IAM authentication is enabled."""
        return bool(
            self.iam_auth_enabled
            or self.enable_gcp_iam_auth
            or getattr(self, "enable_gcp_memorystore_iam", False)
            or (self.token_provider is not None)
            or (self.iam_token_provider is not None)
        )

    @property
    def effective_token_provider(self) -> Callable[[], Any] | None:
        """Return the configured IAM token provider callable."""
        provider = self.token_provider if self.token_provider is not None else self.iam_token_provider
        return provider if callable(provider) else None

    @property
    def effective_database_token_provider(self) -> "DatabaseTokenProvider | None":
        """Return the configured `DatabaseTokenProvider` instance when present."""
        provider = self.token_provider if self.token_provider is not None else self.iam_token_provider
        if _is_database_token_provider(provider):
            return cast("DatabaseTokenProvider", provider)
        return None

    @property
    def effective_tracking_enabled(self) -> bool:
        """Return True when RESP3 client-side tracking/caching is enabled."""
        return bool(self.enable_client_tracking or self.enable_client_side_caching)

    @property
    def effective_sentinel_master_name(self) -> str | None:
        """Return the configured Sentinel master service name."""
        return self.sentinel_master_name or self.sentinel_service_name

    @property
    def effective_cluster_enabled(self) -> bool:
        """Return True when Cluster topology routing is active."""
        return bool(self.cluster_enabled or self.topology == "cluster" or self.cluster_nodes)

    @property
    def effective_sentinel_enabled(self) -> bool:
        """Return True when Sentinel master discovery is active."""
        return bool(self.topology == "sentinel" or (self.sentinel_nodes and self.effective_sentinel_master_name))

    def build_handshake_commands(self, *, iam_token: str | None = None) -> list[bytes]:
        """Build the initial RESP3 HELLO 3 and optional CLIENT TRACKING wire commands."""
        effective_user, effective_password = self._handshake_credentials(iam_token)
        parts = ["HELLO", "3"]
        if effective_password is not None:
            parts.extend(["AUTH", effective_user or "default", effective_password])
        if self.client_name:
            parts.extend(["SETNAME", self.client_name])
        cmds = [_encode_resp_array(parts)]
        if self.effective_tracking_enabled:
            track_parts = ["CLIENT", "TRACKING", "ON"]
            for prefix in self.client_tracking_prefixes:
                track_parts.extend(["PREFIX", prefix])
            track_parts.append("BCAST")
            cmds.append(_encode_resp_array(track_parts))
        return cmds

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct a config instance from a RESP URI."""
        return cls(url=url, **overrides)

    def pool_key(self) -> tuple[Any, ...]:
        """Return the canonical shared-pool fingerprint tuple."""
        memorystore_id = getattr(self, "memorystore_instance_id", None) or ""
        read_from_replicas = bool(getattr(self, "read_from_replicas", False))
        enable_capa_redirect = bool(getattr(self, "enable_capa_redirect", False))
        default_tracking = self.dialect == "valkey"
        db_provider = self.effective_database_token_provider
        has_sentinel_creds = bool(self.sentinel_username) or self.sentinel_password is not None
        if (
            not self.username
            and self.protocol == 3
            and self.topology == "standalone"
            and not self.effective_sentinel_master_name
            and not self.sentinel_nodes
            and not has_sentinel_creds
            and not self.effective_cluster_enabled
            and not self.cluster_nodes
            and self.effective_tracking_enabled is default_tracking
            and not self.client_tracking_prefixes
            and not self.effective_iam_enabled
            and not memorystore_id
            and not self.shared_pubsub_socket
            and not read_from_replicas
            and not enable_capa_redirect
            and db_provider is None
        ):
            return (self.dialect, self.url)
        base_key: tuple[Any, ...] = (
            self.dialect,
            self.url,
            self.username or "",
            self.protocol,
            self.topology,
            self.effective_sentinel_master_name or "",
            self.sentinel_nodes,
            self.effective_cluster_enabled,
            self.cluster_nodes,
            self.effective_tracking_enabled,
            self.client_tracking_prefixes,
            self.effective_iam_enabled,
            memorystore_id,
        )
        if has_sentinel_creds:
            base_key = (*base_key, self.sentinel_username or "", self.sentinel_password is not None)
        if self.shared_pubsub_socket:
            base_key = (*base_key, self.shared_pubsub_socket)
        if read_from_replicas or enable_capa_redirect:
            base_key = (*base_key, ("redis_routing", read_from_replicas, enable_capa_redirect))
        if db_provider is None:
            return base_key
        try:
            provider_key: Any = hash(db_provider)
        except TypeError:
            provider_key = id(db_provider)
        return (*base_key, type(db_provider).__qualname__, provider_key)

    @staticmethod
    def _redact_url(url: str) -> str:
        """Return a URL representation with embedded userinfo passwords masked."""
        if "://" in url:
            scheme, rest = url.split("://", 1)
            if "@" in rest:
                userinfo, tail = rest.split("@", 1)
                if ":" in userinfo:
                    user, _ = userinfo.split(":", 1)
                    return f"{scheme}://{user}:***@{tail}"
        return url

    def _handshake_credentials(self, iam_token: str | None) -> tuple[str | None, str | None]:
        parsed = urlparse(self.url)
        iam_active = self.effective_iam_enabled
        effective_password = (
            iam_token
            if (iam_active and iam_token is not None)
            else (self.password if self.password is not None else parsed.password)
        )
        effective_user = (
            (self.username or parsed.username or "default")
            if iam_active
            else (self.username if self.username is not None else parsed.username)
        )
        return effective_user, effective_password


def _is_database_token_provider(provider: object) -> bool:
    """Return True when `provider` exposes synchronous and asynchronous token resolution methods."""
    return (
        provider is not None
        and callable(getattr(provider, "resolve_sync", None))
        and callable(getattr(provider, "resolve_async", None))
    )


type _RespNativeModuleName = Literal["vertebra.db.adapters.redis._native", "vertebra.db.adapters.valkey._native"]

_RESP_NATIVE_MODULES: Final[tuple[_RespNativeModuleName, ...]] = (
    "vertebra.db.adapters.valkey._native",
    "vertebra.db.adapters.redis._native",
)
_RESP_NATIVE_CACHE: dict[str | None, tuple[_RespNativeModuleName, Any]] = {}
_DEFAULT_IMPORT_OPTIONAL: Final[Callable[[str], Any]] = import_optional


def _resolve_resp_native(native_module: str | None) -> tuple[_RespNativeModuleName, Any]:
    """Return `(module_name, module)` for the requested or installed RESP companion extension."""
    use_cache = import_optional is _DEFAULT_IMPORT_OPTIONAL
    if use_cache:
        cached = _RESP_NATIVE_CACHE.get(native_module)
        if cached is not None:
            cached_name, cached_mod = cached
            if sys.modules.get(cached_name) is cached_mod and (
                native_module is not None
                or cached_name == _RESP_NATIVE_MODULES[0]
                or sys.modules.get(_RESP_NATIVE_MODULES[0]) is None
            ):
                return cached
    if native_module is not None:
        resolved_module: _RespNativeModuleName
        if native_module == "vertebra.db.adapters.redis._native":
            resolved_module = "vertebra.db.adapters.redis._native"
            extra = "redis"
        elif native_module == "vertebra.db.adapters.valkey._native":
            resolved_module = "vertebra.db.adapters.valkey._native"
            extra = "valkey"
        else:
            msg = f"Unsupported RESP native module {native_module!r}; expected 'vertebra.db.adapters.redis._native' or 'vertebra.db.adapters.valkey._native'"
            raise ValueError(msg)
        native = import_optional(resolved_module)
        if native is None:
            raise MissingDependencyError(
                f"vertebra-core[{extra}]",
                install_package=f"vertebra-core[{extra}]",
                extra=extra,
            )
        if use_cache and sys.modules.get(resolved_module) is native:
            _RESP_NATIVE_CACHE[native_module] = (resolved_module, native)
        return resolved_module, native

    for candidate in _RESP_NATIVE_MODULES:
        native = import_optional(candidate)
        if native is not None:
            if use_cache and sys.modules.get(candidate) is native:
                _RESP_NATIVE_CACHE[None] = (candidate, native)
            return candidate, native
    raise MissingDependencyError(
        "vertebra-core[valkey]",
        install_package="vertebra-core[valkey]",
        extra="valkey",
    )


def _encode_resp_array(parts: list[str]) -> bytes:
    encoded = [p.encode("utf-8") for p in parts]
    header = f"*{len(encoded)}\r\n".encode("ascii")
    return header + b"".join(f"${len(item)}\r\n".encode("ascii") + item + b"\r\n" for item in encoded)


_logger = logging.getLogger(__name__)


class _RESPClientShape(Protocol):
    """Minimal native RESP client surface inspected by `_RESPDriverBase`."""

    def slot_map(self) -> dict[int, tuple[str, int]]:
        """Return the cluster hash-slot to `(host, port)` mapping table."""
        ...


class _SyncRESPListenerShape(Protocol):
    """Minimal synchronous RESP pub/sub listener contract shared by Redis and Valkey."""

    def subscribe(self, channels: list[str], /) -> None:
        """Subscribe to exact pub/sub channels."""
        ...

    def psubscribe(self, patterns: list[str], /) -> None:
        """Subscribe to pub/sub channel patterns."""
        ...

    def ssubscribe(self, shard_channels: list[str], /) -> None:
        """Subscribe to cluster shard pub/sub channels."""
        ...

    def unsubscribe(self, channels: list[str], /) -> None:
        """Unsubscribe from exact pub/sub channels."""
        ...

    def punsubscribe(self, patterns: list[str], /) -> None:
        """Unsubscribe from pub/sub channel patterns."""
        ...

    def sunsubscribe(self, shard_channels: list[str], /) -> None:
        """Unsubscribe from cluster shard pub/sub channels."""
        ...

    def close(self) -> None:
        """Close the listener connection."""
        ...


class _SyncRESPClientShape(_RESPClientShape, Protocol):
    """Minimal synchronous RESP client contract shared by Redis and Valkey."""

    def get(self, key: str) -> bytes | None:
        """Fetch raw value bytes for `key`."""
        ...

    def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        """Store `key` and `value` with optional expiration or conditional flags."""
        ...

    def pttl(self, key: str) -> int:
        """Return remaining time to live in milliseconds."""
        ...

    def flushdb(self) -> Any:
        """Remove all keys from the current database."""
        ...

    def scan(
        self,
        cursor: int = 0,
        *,
        match_pattern: str | None = None,
        count: int | None = None,
    ) -> "tuple[int, Sequence[bytes | str]]":
        """Incrementally iterate matching keys."""
        ...

    def publish(self, channel: str, message: bytes | str) -> int:
        """Publish `message` to `channel`."""
        ...

    def listener(self) -> _SyncRESPListenerShape:
        """Create a dedicated synchronous pub/sub listener."""
        ...

    def close(self) -> None:
        """Close the underlying client connections."""
        ...


class _AsyncRESPClientShape(_RESPClientShape, Protocol):
    """Minimal asynchronous RESP client contract shared by Redis and Valkey."""

    def get(self, key: str) -> "Awaitable[bytes | None]":
        """Fetch raw value bytes for `key` asynchronously."""
        ...

    def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> "Awaitable[bool]":
        """Store `key` and `value` asynchronously with optional expiration or conditional flags."""
        ...

    def pttl(self, key: str) -> "Awaitable[int]":
        """Return remaining time to live in milliseconds asynchronously."""
        ...

    def flushdb(self) -> "Awaitable[Any]":
        """Remove all keys from the current database asynchronously."""
        ...

    def scan(
        self,
        cursor: int = 0,
        *,
        match_pattern: str | None = None,
        count: int | None = None,
    ) -> "Awaitable[tuple[int, Sequence[bytes | str]]]":
        """Incrementally iterate matching keys asynchronously."""
        ...

    def publish(self, channel: str, message: bytes | str) -> "Awaitable[int]":
        """Publish `message` to `channel` asynchronously."""
        ...

    def close(self) -> "Awaitable[None] | None":
        """Close the underlying client connections."""
        ...


class _RESPDriverBase[ConfigT: BaseRESPConfig, ClientT: _RESPClientShape](CommonDriverMixin[ConfigT]):
    """Shared no-I/O state, broker attachment, and Sentinel helpers for RESP drivers."""

    __slots__ = (
        "_active_listener",
        "_client",
        "_client_token",
        "_invalidation_listeners",
        "_master_address",
        "_pubsub_queue",
        "_token_provider",
    )

    _config_cls: ClassVar[type[Any]]
    _engine_label: ClassVar[str] = "RESP"
    _plain_scheme: ClassVar[str] = "redis"
    _tls_scheme: ClassVar[str] = "rediss"

    _active_listener: Any
    _broker: Any
    _client: ClientT
    _client_token: str | None
    _invalidation_listeners: "list[Callable[[Sequence[str]], None]]"
    _master_address: tuple[str, int] | None
    _pubsub_queue: collections.deque[PubSubMessage]
    _token_provider: "DatabaseTokenProvider | None"

    def __init__(
        self,
        config: ConfigT | None = None,
        *,
        broker: Any = None,
    ) -> None:
        """Initialize shared RESP driver state without creating a network client."""
        resolved: ConfigT = config if config is not None else cast("ConfigT", self._config_cls())
        self._validate_url(resolved.url)
        super().__init__(resolved, broker=broker)
        self._invalidation_listeners = []
        self._pubsub_queue = collections.deque()
        self._active_listener = None
        self._client_token = None
        self._token_provider = resolved.effective_database_token_provider

    @property
    def slot_map(self) -> dict[int, tuple[str, int]]:
        """Return the cluster hash-slot to (host, port) mapping table."""
        return self._client.slot_map()

    def attach_broker(self, broker: Any) -> None:
        """Attach a broker for push event forwarding and classify its lease interface."""
        broker_kind = self._classify_driver_broker(broker)
        self._broker = broker
        self._broker_kind = broker_kind

    def add_invalidation_listener(self, listener: "Callable[[Sequence[str]], None]") -> None:
        """Register an invalidation callback for client-side caching invalidation notifications."""
        self._invalidation_listeners.append(listener)

    @staticmethod
    def _validate_url(url: str) -> None:
        """Validate that the configured URL uses a scheme supported by this engine."""

    @staticmethod
    def _is_auth_rejection(exc: BaseException) -> bool:
        """Return True when `exc` represents a RESP authentication rejection."""
        return is_resp_auth_rejection(exc)

    @classmethod
    def _create_client(
        cls,
        config: ConfigT,
        *,
        resolved_password: str | None = None,
    ) -> ClientT:
        """Create a native RESP client from configuration."""
        msg = f"{cls.__name__} must implement _create_client()"
        raise NotImplementedError(msg)

    def _sentinel_scheme(self) -> str:
        """Return the TLS or plaintext URI scheme matching the active config URL."""
        return self._tls_scheme if self.config.url.startswith(("rediss://", "valkeys://")) else self._plain_scheme

    def _build_sentinel_probe_config(self, node: tuple[str, int] | str, scheme: str) -> ConfigT:
        """Build a standalone probe config targeting a single Sentinel seed node."""
        if isinstance(node, (tuple, list)):
            h, p = str(node[0]), int(node[1])
        else:
            host_part, port_part = str(node).rsplit(":", 1)
            h, p = host_part.strip("[]"), int(port_part)
        sentinel_host = f"[{h}]" if ":" in h and not h.startswith("[") else h
        return cast(
            "ConfigT",
            self._config_cls(
                url=f"{scheme}://{sentinel_host}:{p}/0",
                username=self.config.sentinel_username,
                password=self.config.sentinel_password,
                client_name=self.config.client_name,
                protocol=self.config.protocol,
                topology="standalone",
                enable_client_side_caching=False,
                enable_client_tracking=False,
                tls_profile=self.config.tls_profile,
            ),
        )

    def _build_sentinel_master_configs(
        self,
        host: str,
        port: int,
        scheme: str,
        path: str,
        query: str,
    ) -> tuple[ConfigT, ConfigT]:
        """Build the updated driver config and standalone client config for a discovered Sentinel master."""
        master_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
        master_url = f"{scheme}://{master_host}:{port}{path}{query}"
        updated_config = msgspec.structs.replace(
            self.config,
            url=master_url,
            topology="standalone",
        )
        client_config = msgspec.structs.replace(
            updated_config,
            sentinel_master_name=None,
            sentinel_service_name=None,
            sentinel_nodes=(),
            sentinel_username=None,
            sentinel_password=None,
        )
        return updated_config, client_config

    @staticmethod
    def _parse_sentinel_master_reply(raw: Any) -> tuple[str, int] | None:
        """Extract `(host, port)` from a `SENTINEL get-master-addr-by-name` reply."""
        if isinstance(raw, (list, tuple)) and len(raw) >= 2:
            m_host = raw[0].decode("utf-8") if isinstance(raw[0], bytes) else str(raw[0])
            m_port = int(raw[1])
            return (m_host, m_port)
        return None


class _SyncRESPDriverBase[ConfigT: BaseRESPConfig, ClientT: _SyncRESPClientShape](
    _RESPDriverBase[ConfigT, ClientT],
):
    """Shared synchronous RESP driver operations for Redis and Valkey."""

    __slots__ = ("_token_lock",)

    _token_lock: threading.Lock

    def __init__(
        self,
        config: ConfigT | None = None,
        *,
        broker: Any = None,
    ) -> None:
        """Initialize synchronous RESP driver and resolve any initial database token."""
        super().__init__(config, broker=broker)
        self._token_lock = threading.Lock()
        initial_token: str | None = None
        if self._token_provider is not None:
            initial_token = str(self._token_provider.resolve_sync())
        self._client_token = initial_token
        self._client = self._create_client(self.config, resolved_password=initial_token)

    def discover_sentinel_master(self) -> tuple[str, int]:
        """Query Sentinel nodes to locate the active primary."""
        name = self.config.effective_sentinel_master_name
        if not name:
            msg = "Sentinel master discovery requires sentinel_master_name"
            raise ImproperConfigurationError(msg)
        scheme = self._sentinel_scheme()
        parsed = urlparse(self.config.url)
        path = parsed.path or "/0"
        query = f"?{parsed.query}" if parsed.query else ""
        resolved_master: tuple[str, int] | None = None
        last_exc: Exception | None = None
        for node in self.config.sentinel_nodes:
            sentinel_client: ClientT | None = None
            try:
                sentinel_cfg = self._build_sentinel_probe_config(node, scheme)
                sentinel_client = self._create_client(sentinel_cfg)
                raw = self._query_sentinel_master(sentinel_client, name)
                parsed_master = self._parse_sentinel_master_reply(raw)
                if parsed_master is not None:
                    resolved_master = parsed_master
                    break
            except Exception as exc:
                _logger.debug("Sync Sentinel seed node query failed", exc_info=True)
                last_exc = exc
            finally:
                if sentinel_client is not None:
                    sentinel_client.close()
        if resolved_master is None:
            msg = f"Failed to discover Sentinel master '{name}' across seed nodes"
            raise ImproperConfigurationError(msg) from last_exc
        m_host, m_port = resolved_master
        updated_config, client_config = self._build_sentinel_master_configs(m_host, m_port, scheme, path, query)
        resolved_password: str | None = None
        if (provider := client_config.effective_database_token_provider) is not None:
            resolved_password = str(provider.resolve_sync())
        new_client = self._create_client(client_config, resolved_password=resolved_password)
        self._master_address = (m_host, m_port)
        self.config = updated_config
        self._token_provider = updated_config.effective_database_token_provider
        self._client_token = resolved_password
        self._client.close()
        self._client = new_client
        return m_host, m_port

    def get(self, key: str) -> bytes | None:
        """Fetch the value associated with key."""
        if self._token_provider is None:
            return self._client.get(key)
        return cast("bytes | None", self._call_with_retry("get", key))

    def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> None:
        """Store key and value with optional expiration or conditional flags."""
        if self._token_provider is None:
            self._client.set(key, value, ex=ex, px=px, nx=nx, xx=xx)
            return
        self._call_with_retry("set", key, value, ex=ex, px=px, nx=nx, xx=xx)

    def pttl(self, key: str) -> int:
        """Return the remaining time to live of key in milliseconds."""
        if self._token_provider is None:
            return self._client.pttl(key)
        return cast("int", self._call_with_retry("pttl", key))

    def flushdb(self) -> None:
        """Remove all keys from the current database."""
        if self._token_provider is None:
            self._client.flushdb()
            return
        self._call_with_retry("flushdb")

    def scan(
        self,
        cursor: int = 0,
        *,
        match: str | None = None,
        count: int = 500,
    ) -> tuple[int, list[str]]:
        """Incrementally iterate over matching keys."""
        if self._token_provider is None:
            next_cursor, raw_keys = self._client.scan(cursor=cursor, match_pattern=match, count=count)
        else:
            next_cursor, raw_keys = self._call_with_retry("scan", cursor=cursor, match_pattern=match, count=count)
        str_keys = [k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k) for k in raw_keys]
        return next_cursor, str_keys

    def publish(self, channel: str, message: bytes | str) -> int:
        """Publish a message to channel."""
        if self._token_provider is None:
            return self._client.publish(channel, message)
        return cast("int", self._call_with_retry("publish", channel, message))

    def subscribe(self, *channels: str) -> None:
        """Subscribe to channels."""
        listener = self._active_listener
        if listener is None:
            if self._token_provider is not None:
                self._ensure_token()
            listener = self._client.listener()
            self._active_listener = listener
        listener.subscribe(list(channels))

    def psubscribe(self, *patterns: str) -> None:
        """Subscribe to channel patterns."""
        listener = self._active_listener
        if listener is None:
            if self._token_provider is not None:
                self._ensure_token()
            listener = self._client.listener()
            self._active_listener = listener
        listener.psubscribe(list(patterns))

    def ssubscribe(self, *shard_channels: str) -> None:
        """Subscribe to cluster shard channels."""
        listener = self._active_listener
        if listener is None:
            if self._token_provider is not None:
                self._ensure_token()
            listener = self._client.listener()
            self._active_listener = listener
        listener.ssubscribe(list(shard_channels))

    def unsubscribe(self, *channels: str) -> None:
        """Unsubscribe from channels."""
        if self._active_listener is not None:
            self._active_listener.unsubscribe(list(channels))

    def punsubscribe(self, *patterns: str) -> None:
        """Unsubscribe from channel patterns."""
        if self._active_listener is not None:
            self._active_listener.punsubscribe(list(patterns))

    def sunsubscribe(self, *shard_channels: str) -> None:
        """Unsubscribe from cluster shard channels."""
        if self._active_listener is not None:
            self._active_listener.sunsubscribe(list(shard_channels))

    def close(self) -> None:
        """Close connections and release client resources."""
        if self._active_listener is not None:
            self._active_listener.close()
            self._active_listener = None
        self._client.close()

    def _apply_token_locked(self, token: str) -> None:
        """Apply a refreshed bearer token while holding `_token_lock`."""
        if token == self._client_token:
            return
        reconnect_fn = getattr(self._client, "reconnect", None)
        if self._client_token is not None and callable(reconnect_fn):
            reconnect_fn(password=token)
        else:
            with contextlib.suppress(Exception):
                self._client.close()
            self._client = self._create_client(self.config, resolved_password=token)
        self._client_token = token

    def _apply_token(self, token: str) -> None:
        """Apply a refreshed bearer token via reconnect when supported or by rebuilding the client."""
        with self._token_lock:
            self._apply_token_locked(token)

    def _ensure_token(self, *, force_refresh: bool = False, failed_token: str | None = None) -> None:
        """Ensure the active synchronous client holds a current bearer token when configured."""
        provider = self._token_provider
        if provider is None:
            return
        if not force_refresh:
            token = str(provider.resolve_sync(force_refresh=False))
            if token == self._client_token:
                return
            with self._token_lock:
                self._apply_token_locked(token)
            return
        with self._token_lock:
            if failed_token is not None and self._client_token != failed_token:
                return
            invalidate_fn = getattr(provider, "invalidate", None)
            if callable(invalidate_fn):
                invalidate_fn()
            token = str(provider.resolve_sync(force_refresh=True))
            self._apply_token_locked(token)

    def _call_with_retry(self, method_name: str, /, *args: Any, **kwargs: Any) -> Any:
        """Invoke a synchronous client method by name with single-retry token refresh on auth rejection."""
        for attempt in (0, 1):
            self._ensure_token()
            observed_token = self._client_token
            try:
                return getattr(self._client, method_name)(*args, **kwargs)
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    self._ensure_token(force_refresh=True, failed_token=observed_token)
                    continue
                raise
        msg = f"{self._engine_label} authentication retry exhausted"
        raise OperationalError(msg)

    def _run_with_client[T](self, op: "Callable[[ClientT], T]") -> T:
        """Execute a synchronous client operation with single-retry token refresh on auth rejection."""
        if self._token_provider is None:
            return op(self._client)
        for attempt in (0, 1):
            self._ensure_token()
            observed_token = self._client_token
            try:
                return op(self._client)
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    self._ensure_token(force_refresh=True, failed_token=observed_token)
                    continue
                raise
        msg = f"{self._engine_label} authentication retry exhausted"
        raise OperationalError(msg)

    @classmethod
    def _query_sentinel_master(cls, client: ClientT, name: str) -> Any:
        """Execute `SENTINEL get-master-addr-by-name` against a probe client."""
        msg = f"{cls.__name__} must implement _query_sentinel_master()"
        raise NotImplementedError(msg)


class _AsyncRESPDriverBase[ConfigT: BaseRESPConfig, ClientT: _AsyncRESPClientShape](
    _RESPDriverBase[ConfigT, ClientT],
):
    """Shared asynchronous RESP driver operations for Redis and Valkey."""

    __slots__ = ("_token_lock", "_token_lock_loop")

    _token_lock: asyncio.Lock | None
    _token_lock_loop: asyncio.AbstractEventLoop | None

    def __init__(
        self,
        config: ConfigT | None = None,
        *,
        broker: Any = None,
    ) -> None:
        """Initialize asynchronous RESP driver and construct its native client."""
        super().__init__(config, broker=broker)
        self._token_lock = None
        self._token_lock_loop = None
        self._client = self._create_client(self.config)

    async def discover_sentinel_master(self) -> tuple[str, int]:
        """Query Sentinel nodes asynchronously to locate the active primary."""
        name = self.config.effective_sentinel_master_name
        if not name:
            msg = "Sentinel master discovery requires sentinel_master_name"
            raise ImproperConfigurationError(msg)
        scheme = self._sentinel_scheme()
        parsed = urlparse(self.config.url)
        path = parsed.path or "/0"
        query = f"?{parsed.query}" if parsed.query else ""
        resolved_master: tuple[str, int] | None = None
        last_exc: Exception | None = None
        for node in self.config.sentinel_nodes:
            sentinel_client: ClientT | None = None
            try:
                sentinel_cfg = self._build_sentinel_probe_config(node, scheme)
                sentinel_client = self._create_client(sentinel_cfg)
                raw = await self._query_sentinel_master(sentinel_client, name)
                parsed_master = self._parse_sentinel_master_reply(raw)
                if parsed_master is not None:
                    resolved_master = parsed_master
                    break
            except Exception as exc:
                _logger.debug("Async Sentinel seed node query failed", exc_info=True)
                last_exc = exc
            finally:
                if sentinel_client is not None:
                    await self._close_client(sentinel_client)
        if resolved_master is None:
            msg = f"Failed to discover Sentinel master '{name}' across seed nodes"
            raise ImproperConfigurationError(msg) from last_exc
        m_host, m_port = resolved_master
        updated_config, client_config = self._build_sentinel_master_configs(m_host, m_port, scheme, path, query)
        resolved_password: str | None = None
        if (provider := client_config.effective_database_token_provider) is not None:
            resolved_password = str(await provider.resolve_async())
        new_client = self._create_client(client_config, resolved_password=resolved_password)
        self._master_address = (m_host, m_port)
        self.config = updated_config
        self._token_provider = updated_config.effective_database_token_provider
        self._client_token = resolved_password
        await self._close_client(self._client)
        self._client = new_client
        return m_host, m_port

    async def get(self, key: str) -> bytes | None:
        """Fetch the value associated with key."""
        if self._token_provider is None:
            return await self._client.get(key)
        return cast("bytes | None", await self._call_with_retry("get", key))

    async def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> None:
        """Store key and value with optional expiration or conditional flags."""
        if self._token_provider is None:
            await self._client.set(key, value, ex=ex, px=px, nx=nx, xx=xx)
            return
        await self._call_with_retry("set", key, value, ex=ex, px=px, nx=nx, xx=xx)

    async def pttl(self, key: str) -> int:
        """Return the remaining time to live of key in milliseconds."""
        if self._token_provider is None:
            return await self._client.pttl(key)
        return cast("int", await self._call_with_retry("pttl", key))

    async def flushdb(self) -> None:
        """Remove all keys from the current database."""
        if self._token_provider is None:
            await self._client.flushdb()
            return
        await self._call_with_retry("flushdb")

    async def scan(
        self,
        cursor: int = 0,
        *,
        match: str | None = None,
        count: int = 500,
    ) -> tuple[int, list[str]]:
        """Incrementally iterate over matching keys."""
        if self._token_provider is None:
            next_cursor, raw_keys = await self._client.scan(cursor=cursor, match_pattern=match, count=count)
        else:
            next_cursor, raw_keys = await self._call_with_retry("scan", cursor=cursor, match_pattern=match, count=count)
        str_keys = [k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k) for k in raw_keys]
        return next_cursor, str_keys

    async def publish(self, channel: str, message: bytes | str) -> int:
        """Publish a message to channel."""
        if self._token_provider is None:
            return await self._client.publish(channel, message)
        return cast("int", await self._call_with_retry("publish", channel, message))

    async def close(self) -> None:
        """Close connections and release client resources asynchronously."""
        msg = f"{type(self).__name__} must implement close()"
        raise NotImplementedError(msg)

    async def aclose(self) -> None:
        """Close connections and release client resources asynchronously (delegates to ``close()``)."""
        await self.close()

    def _get_token_lock(self) -> asyncio.Lock:
        """Return the per-loop `asyncio.Lock` guarding token application, creating it lazily."""
        loop = asyncio.get_running_loop()
        if self._token_lock is None or self._token_lock_loop is not loop:
            self._token_lock = asyncio.Lock()
            self._token_lock_loop = loop
        return self._token_lock

    async def _apply_token_locked(self, token: str) -> None:
        """Apply a refreshed bearer token while holding the per-loop token lock."""
        if token == self._client_token:
            return
        reconnect_fn: Callable[..., Awaitable[None]] | None = getattr(self._client, "reconnect", None)
        if self._client_token is not None and callable(reconnect_fn):
            await reconnect_fn(password=token)
        else:
            with contextlib.suppress(Exception):
                await self._close_client(self._client)
            self._client = self._create_client(self.config, resolved_password=token)
        self._client_token = token

    async def _apply_token(self, token: str) -> None:
        """Apply a refreshed bearer token via reconnect when supported or by rebuilding the client."""
        async with self._get_token_lock():
            await self._apply_token_locked(token)

    async def _ensure_token(self, *, force_refresh: bool = False, failed_token: str | None = None) -> None:
        """Ensure the active asynchronous client holds a current bearer token when configured."""
        provider = self._token_provider
        if provider is None:
            return
        if not force_refresh:
            token = str(await provider.resolve_async(force_refresh=False))
            if token == self._client_token:
                return
            async with self._get_token_lock():
                await self._apply_token_locked(token)
            return
        async with self._get_token_lock():
            if failed_token is not None and self._client_token != failed_token:
                return
            invalidate_fn = getattr(provider, "invalidate", None)
            if callable(invalidate_fn):
                invalidate_fn()
            token = str(await provider.resolve_async(force_refresh=True))
            await self._apply_token_locked(token)

    async def _call_with_retry(self, method_name: str, /, *args: Any, **kwargs: Any) -> Any:
        """Invoke an asynchronous client method by name with single-retry token refresh on auth rejection."""
        for attempt in (0, 1):
            await self._ensure_token()
            observed_token = self._client_token
            try:
                return await getattr(self._client, method_name)(*args, **kwargs)
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    await self._ensure_token(force_refresh=True, failed_token=observed_token)
                    continue
                raise
        msg = f"{self._engine_label} authentication retry exhausted"
        raise OperationalError(msg)

    async def _run_with_client[T](self, op: "Callable[[ClientT], Awaitable[T]]") -> T:
        """Execute an asynchronous client operation with single-retry token refresh on auth rejection."""
        if self._token_provider is None:
            return await op(self._client)
        for attempt in (0, 1):
            await self._ensure_token()
            observed_token = self._client_token
            try:
                return await op(self._client)
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    await self._ensure_token(force_refresh=True, failed_token=observed_token)
                    continue
                raise
        msg = f"{self._engine_label} authentication retry exhausted"
        raise OperationalError(msg)

    @classmethod
    async def _query_sentinel_master(cls, client: ClientT, name: str) -> Any:
        """Execute `SENTINEL get-master-addr-by-name` asynchronously against a probe client."""
        msg = f"{cls.__name__} must implement _query_sentinel_master()"
        raise NotImplementedError(msg)

    @classmethod
    async def _close_client(cls, client: ClientT) -> None:
        """Close an asynchronous native client handle."""
        msg = f"{cls.__name__} must implement _close_client()"
        raise NotImplementedError(msg)
