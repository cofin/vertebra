"""Shared cloud database token auth, HTTP validation, retry, and TLS dialer primitives."""

import asyncio
import inspect
import ipaddress
import logging
import math
import secrets
import socket
import ssl
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import weakref
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Protocol, runtime_checkable
from urllib.parse import urlsplit

import msgspec

import vertebra._vertebra as _native_vertebra
from vertebra._vertebra import (
    CloudSQLDialer,
    DataError,
    GoogleCloudAuthError,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotFoundError,
    NotSupportedError,
    ProgrammingError,
)
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError, MissingDependencyError
from vertebra.utils.concurrency import SyncLoopShardedResource, run_sync
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from http.client import HTTPMessage
    from typing import IO

__all__ = (
    "AZURE_MSSQL_SCOPE",
    "AZURE_MYSQL_SCOPE",
    "AZURE_POSTGRES_SCOPE",
    "AZURE_REDIS_SCOPE",
    "DEFAULT_CONNECTOR_RETRY_COUNT",
    "DEFAULT_CONNECTOR_RETRY_DELAY",
    "DEFAULT_CONNECTOR_RETRY_MAX_DELAY",
    "VALID_GCP_IP_TYPES",
    "_AWS_IPV6_METADATA_NETWORK",
    "DatabaseTokenProvider",
    "EphemeralCertBundle",
    "TokenSnapshot",
    "_AsyncTokenDialerMixin",
    "_BaseGCPDialer",
    "_BaseTokenDialerMixin",
    "_CredentialResponseRejectedError",
    "_SyncTokenDialerMixin",
    "_TokenCacheSlot",
    "_decode_json_mapping",
    "_fetch_credential_http_bytes",
    "_normalize_host",
    "_parse_iso8601_timestamp",
    "_read_credential_response",
    "_read_secret_token_file",
    "_reject_awaitable",
    "_require_https_unless_loopback",
    "_resolve_snapshot_async",
    "_resolve_snapshot_sync",
    "_should_bypass_proxy",
    "_strip_url_scheme",
    "_validate_http_url",
    "_validate_token_dialer_inputs",
    "build_verify_full_tls_context",
    "calculate_connector_backoff_seconds",
    "format_dialer_url_host",
    "generate_ephemeral_keypair",
    "is_loopback_host",
    "is_transient_connector_error",
    "parse_connector_retry_count",
    "parse_connector_retry_delay",
    "parse_connector_retry_query_overrides",
    "validate_connector_retry_config",
    "validate_dialer_non_empty",
    "validate_dialer_port",
)

AZURE_POSTGRES_SCOPE: Final[str] = "https://ossrdbms-aad.database.windows.net/.default"
AZURE_MYSQL_SCOPE: Final[str] = "https://ossrdbms-aad.database.windows.net/.default"
AZURE_MSSQL_SCOPE: Final[str] = "https://database.windows.net/.default"
AZURE_REDIS_SCOPE: Final[str] = "https://redis.azure.com/.default"

VALID_GCP_IP_TYPES: Final[frozenset[str]] = frozenset({"PUBLIC", "PRIVATE", "PSC"})
DEFAULT_CONNECTOR_RETRY_COUNT: Final[int] = 3
DEFAULT_CONNECTOR_RETRY_DELAY: Final[float] = 0.5
DEFAULT_CONNECTOR_RETRY_MAX_DELAY: Final[float] = 5.0

logger = logging.getLogger("vertebra.db.cloud")

_MAX_CREDENTIAL_RESPONSE_BYTES: Final[int] = 1024 * 1024
_DEFAULT_CREDENTIAL_HTTP_RETRIES: Final[int] = 2
_DEFAULT_CREDENTIAL_RETRY_DELAY_SECONDS: Final[float] = 0.05
_DEFAULT_CREDENTIAL_RETRY_MAX_DELAY_SECONDS: Final[float] = 0.25
_AWS_IPV6_METADATA_NETWORK: Final[ipaddress.IPv6Network] = ipaddress.IPv6Network("fd00:ec2::/32")

_SYSTEM_RANDOM: Final[secrets.SystemRandom] = secrets.SystemRandom()
_MAX_CONNECTOR_ERROR_DEPTH: Final[int] = 8
_TRANSIENT_HTTP_STATUS_CODES: Final[frozenset[int]] = frozenset({429, 500, 502, 503, 504})
_TRANSIENT_GAI_ERRNOS: Final[frozenset[int]] = frozenset(
    code for name in ("EAI_AGAIN",) if isinstance((code := getattr(socket, name, None)), int)
)
_TRANSIENT_GRPC_STATUS_NAMES: Final[frozenset[str]] = frozenset(
    {
        "ABORTED",
        "DEADLINE_EXCEEDED",
        "RESOURCE_EXHAUSTED",
        "UNAVAILABLE",
    }
)
_PERMANENT_GRPC_STATUS_NAMES: Final[frozenset[str]] = frozenset(
    {
        "ALREADY_EXISTS",
        "CANCELLED",
        "DATA_LOSS",
        "FAILED_PRECONDITION",
        "INVALID_ARGUMENT",
        "NOT_FOUND",
        "OUT_OF_RANGE",
        "PERMISSION_DENIED",
        "UNAUTHENTICATED",
        "UNIMPLEMENTED",
    }
)
_PERMANENT_API_CORE_ERROR_NAMES: Final[tuple[str, ...]] = (
    "AlreadyExists",
    "BadRequest",
    "Cancelled",
    "Conflict",
    "DataLoss",
    "DuplicateCredentialArgs",
    "FailedPrecondition",
    "Forbidden",
    "InvalidArgument",
    "MethodNotAllowed",
    "MethodNotImplemented",
    "NotFound",
    "OutOfRange",
    "PermissionDenied",
    "PreconditionFailed",
    "Unauthenticated",
    "Unauthorized",
)
_TRANSIENT_API_CORE_ERROR_NAMES: Final[tuple[str, ...]] = (
    "Aborted",
    "BadGateway",
    "DeadlineExceeded",
    "GatewayTimeout",
    "InternalServerError",
    "ResourceExhausted",
    "ServiceUnavailable",
    "TooManyRequests",
)
_PERMANENT_CLOUD_SQL_ERROR_NAMES: Final[tuple[str, ...]] = (
    "AutoIAMAuthNotSupported",
    "CacheClosedError",
    "ClosedConnectorError",
    "CloudSQLIPTypeError",
    "ConnectorLoopError",
    "DnsLoopError",
    "IncompatibleDriverError",
    "PlatformNotSupportedError",
    "TLSVersionError",
)
_PERMANENT_ALLOYDB_ERROR_NAMES: Final[tuple[str, ...]] = (
    "ClosedConnectorError",
    "IPTypeNotFoundError",
)
_PERMANENT_NATIVE_ERROR_TYPES: Final[tuple[type[BaseException], ...]] = (
    DataError,
    GoogleCloudAuthError,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotFoundError,
    NotSupportedError,
    ProgrammingError,
)


class TokenSnapshot(msgspec.Struct, frozen=True, gc=False):
    """Cached cloud database authentication token, expiration timestamp, and optional mint timestamp."""

    token: str
    expires_at: float
    issued_at: float | None = None

    def __repr__(self) -> str:
        """Return a redacted representation that omits the cached token secret."""
        return f"TokenSnapshot(token='<redacted>', expires_at={self.expires_at!r}, issued_at={self.issued_at!r})"


@runtime_checkable
class DatabaseTokenProvider(Protocol):
    """Protocol implemented by short-lived cloud database authentication token providers."""

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        """Synchronously return a valid token, refreshing if missing, forced, or within margin."""
        ...

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        """Asynchronously return a valid token, refreshing if missing, forced, or within margin."""
        ...

    def invalidate(self) -> None:
        """Clear any cached token snapshot so the next resolution mints a fresh token."""
        ...


class _TokenCacheSlot:
    """Cached token snapshot plus refresh serialization shared by one frozen token provider.

    `state_lock` guards only the cached-snapshot read and write and is never held across I/O or an
    await, so taking it on an event-loop thread cannot stall the loop. `sync_refresh_lock` keeps one
    `resolve_sync` refresh in flight and is held across network I/O, so only blocking callers take it.
    Async refreshes are serialized per running event loop through `async_refresh_lock()`, because an
    async lock cannot be shared between event loops.
    """

    __slots__ = ("__weakref__", "snapshot", "state_lock", "sync_refresh_lock")

    def __init__(self) -> None:
        self.state_lock = threading.Lock()
        self.sync_refresh_lock = threading.Lock()
        self.snapshot: TokenSnapshot | None = None

    def fresh_token(self, now: float, refresh_margin_seconds: float) -> str | None:
        """Return the cached token when it stays valid beyond the clamped refresh margin."""
        with self.state_lock:
            snap = self.snapshot
        if snap is None:
            return None
        if snap.issued_at is None:
            effective_margin = refresh_margin_seconds
        else:
            initial_ttl = max(0.0, snap.expires_at - snap.issued_at)
            effective_margin = min(refresh_margin_seconds, initial_ttl * 0.5)
        if now + effective_margin < snap.expires_at:
            return snap.token
        return None

    def store(self, snapshot: TokenSnapshot, now: float | None = None) -> None:
        """Replace the cached token snapshot, populating `issued_at` once when omitted."""
        if snapshot.issued_at is None and now is not None:
            snapshot = TokenSnapshot(token=snapshot.token, expires_at=snapshot.expires_at, issued_at=now)
        with self.state_lock:
            self.snapshot = snapshot

    def clear(self) -> None:
        """Discard any cached token snapshot."""
        with self.state_lock:
            self.snapshot = None

    def async_refresh_lock(self) -> asyncio.Lock:
        """Return the refresh lock owned by the running event loop, creating it on first use."""
        loop_locks = _LOOP_REFRESH_LOCKS.get()
        lock = loop_locks.get(self)
        if lock is None:
            lock = asyncio.Lock()
            loop_locks[self] = lock
        return lock


_LOOP_REFRESH_LOCKS: Final[SyncLoopShardedResource[weakref.WeakKeyDictionary[_TokenCacheSlot, asyncio.Lock]]] = (
    SyncLoopShardedResource(weakref.WeakKeyDictionary)
)


def _reject_awaitable(raw: object, msg: str) -> None:
    """Close a rejected coroutine and raise `ImproperConfigurationError` when `raw` is awaitable."""
    if not inspect.isawaitable(raw):
        return
    close_coro = getattr(raw, "close", None)
    if callable(close_coro):
        close_coro()
    raise ImproperConfigurationError(msg)


def _resolve_snapshot_sync(
    slot: _TokenCacheSlot,
    clock: Callable[[], float] | None,
    refresh_margin_seconds: float,
    fetch_fn: Callable[[float], TokenSnapshot],
    *,
    force_refresh: bool,
) -> str:
    """Resolve or synchronously mint and cache a `TokenSnapshot` with one sync refresh in flight."""
    now_fn = clock or time.time
    if not force_refresh:
        cached = slot.fresh_token(float(now_fn()), refresh_margin_seconds)
        if cached is not None:
            return cached
    with slot.sync_refresh_lock:
        now = float(now_fn())
        if force_refresh:
            slot.clear()
        else:
            cached = slot.fresh_token(now, refresh_margin_seconds)
            if cached is not None:
                return cached
        snapshot = fetch_fn(now)
        slot.store(snapshot, now=now)
        return snapshot.token


async def _resolve_snapshot_async(
    slot: _TokenCacheSlot,
    clock: Callable[[], float] | None,
    refresh_margin_seconds: float,
    fetch_fn: Callable[[float], Awaitable[TokenSnapshot]],
    *,
    force_refresh: bool,
) -> str:
    """Resolve or asynchronously mint and cache a `TokenSnapshot` with one refresh in flight per event loop."""
    now_fn = clock or time.time
    if not force_refresh:
        cached = slot.fresh_token(float(now_fn()), refresh_margin_seconds)
        if cached is not None:
            return cached
    async with slot.async_refresh_lock():
        now = float(now_fn())
        if force_refresh:
            slot.clear()
        else:
            cached = slot.fresh_token(now, refresh_margin_seconds)
            if cached is not None:
                return cached
        snapshot = await fetch_fn(now)
        slot.store(snapshot, now=now)
        return snapshot.token


def is_loopback_host(host: str) -> bool:
    """Return True when `host` is syntactically `localhost` or an IPv4/IPv6 loopback literal.

    A `%zone` suffix is accepted only on an IPv6 literal, so a hostname containing `%` is never loopback.
    """
    cleaned = host.strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if cleaned in {"localhost", "localhost."}:
        return True
    try:
        addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if addr.is_loopback:
        return True
    return isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None and addr.ipv4_mapped.is_loopback


class _CredentialResponseRejectedError(ImproperConfigurationError):
    """Raised when a credential endpoint answers with a redirect or an oversized body."""


class _RefuseRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Redirect handler that fails closed so credential headers and bodies never reach a second host."""

    def __init__(self, endpoint_label: str) -> None:
        self._endpoint_label = endpoint_label

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: "IO[bytes]",
        code: int,
        msg: str,
        headers: "HTTPMessage",
        newurl: str,
    ) -> urllib.request.Request | None:
        """Refuse every redirect without contacting or naming the redirect target."""
        fp.close()
        error_msg = (
            f"{self._endpoint_label} answered with an HTTP {code} redirect; credential requests never follow redirects"
        )
        raise _CredentialResponseRejectedError(error_msg)


def _strip_url_scheme(raw: str) -> str:
    """Strip an `https://` or `http://` scheme prefix without modifying the remainder."""
    stripped = raw.strip()
    lowered = stripped.lower()
    if lowered.startswith("https://"):
        return stripped[8:]
    if lowered.startswith("http://"):
        return stripped[7:]
    return stripped


def _normalize_host(raw: str, *, field_name: str) -> str:
    """Normalize a hostname by stripping URL scheme prefixes and trailing slashes."""
    host = _strip_url_scheme(raw).rstrip("/")
    if not host or "/" in host:
        msg = f"{field_name} must be a non-empty hostname without path segments"
        raise ImproperConfigurationError(msg)
    return host


def _should_bypass_proxy(host: str) -> bool:
    """Return True when `host` is a loopback, link-local, or EC2 IPv6 metadata address."""
    if is_loopback_host(host):
        return True
    cleaned = host.strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if ip.is_link_local:
        return True
    return isinstance(ip, ipaddress.IPv6Address) and ip in _AWS_IPV6_METADATA_NETWORK


def _validate_http_url(raw: str, *, field_name: str) -> str:
    """Validate and normalize an HTTP or HTTPS endpoint URL."""
    normalized = raw.strip()
    parsed = urlsplit(normalized)
    if not normalized or parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        msg = f"{field_name} must be a valid HTTP or HTTPS URL"
        raise ImproperConfigurationError(msg)
    return normalized


def _require_https_unless_loopback(normalized: str, *, field_name: str) -> str:
    """Reject a plain-HTTP URL whose host is not a local loopback endpoint."""
    parsed = urlsplit(normalized)
    if parsed.scheme.lower() == "http" and not is_loopback_host((parsed.hostname or "").lower()):
        msg = f"{field_name} must use HTTPS unless targeting a local loopback endpoint"
        raise ImproperConfigurationError(msg)
    return normalized


def _read_secret_token_file(file_path: str, *, label: str) -> str:
    """Read a non-empty bearer or federated assertion token from disk without caching or leaking contents."""
    try:
        raw = Path(file_path).expanduser().read_text(encoding="utf-8")
    except OSError as exc:
        msg = f"Failed to read {label}"
        raise ImproperConfigurationError(msg) from exc
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{label} cannot be empty"
        raise ImproperConfigurationError(msg)
    return cleaned


def _parse_iso8601_timestamp(raw: Any, *, field_name: str) -> float:
    """Parse an ISO-8601 UTC timestamp string or positive epoch number into a finite UTC epoch float."""
    if isinstance(raw, bool):
        msg = f"Credential response field '{field_name}' must be a valid timestamp"
        raise ImproperConfigurationError(msg)
    if isinstance(raw, int | float):
        ts = float(raw)
        if not math.isfinite(ts) or ts <= 0:
            msg = f"Credential response field '{field_name}' must be finite and positive"
            raise ImproperConfigurationError(msg)
        return ts
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            msg = f"Credential response field '{field_name}' cannot be empty"
            raise ImproperConfigurationError(msg)
        try:
            dt = datetime.fromisoformat(stripped)
        except ValueError as exc:
            msg = f"Credential response field '{field_name}' must be a valid ISO-8601 timestamp"
            raise ImproperConfigurationError(msg) from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        ts = dt.timestamp()
        if not math.isfinite(ts) or ts <= 0:
            msg = f"Credential response field '{field_name}' must be finite and positive"
            raise ImproperConfigurationError(msg)
        return ts
    msg = f"Credential response field '{field_name}' must be a valid timestamp"
    raise ImproperConfigurationError(msg)


def _read_credential_response(
    req: urllib.request.Request,
    *,
    timeout: float,
    bypass_proxy: bool,
    endpoint_label: str,
    max_retries: int = _DEFAULT_CREDENTIAL_HTTP_RETRIES,
    retry_delay: float = _DEFAULT_CREDENTIAL_RETRY_DELAY_SECONDS,
    retry_max_delay: float = _DEFAULT_CREDENTIAL_RETRY_MAX_DELAY_SECONDS,
) -> bytes:
    """Send a credential HTTP request with bounded transient retries, refusing redirects and oversized bodies."""
    handlers: list[urllib.request.BaseHandler] = [_RefuseRedirectHandler(endpoint_label)]
    if bypass_proxy:
        handlers.append(urllib.request.ProxyHandler({}))
    opener = urllib.request.build_opener(*handlers)
    attempt = 0
    while True:
        try:
            with opener.open(req, timeout=timeout) as resp:
                raw_bytes = bytes(resp.read(_MAX_CREDENTIAL_RESPONSE_BYTES + 1))
        except _CredentialResponseRejectedError:
            raise
        except urllib.error.HTTPError as exc:
            if attempt >= max_retries or exc.code not in _TRANSIENT_HTTP_STATUS_CODES:
                raise
            exc.close()
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if attempt >= max_retries or not is_transient_connector_error(exc):
                raise
        else:
            if len(raw_bytes) > _MAX_CREDENTIAL_RESPONSE_BYTES:
                msg = f"{endpoint_label} response exceeds the {_MAX_CREDENTIAL_RESPONSE_BYTES}-byte limit"
                raise _CredentialResponseRejectedError(msg)
            return raw_bytes

        delay = calculate_connector_backoff_seconds(attempt, retry_delay, retry_max_delay)
        if delay > 0.0:
            time.sleep(delay)
        attempt += 1


def _fetch_credential_http_bytes(
    req: urllib.request.Request,
    *,
    timeout: float,
    bypass_proxy: bool,
    endpoint_label: str,
    error_prefix: str | None = None,
) -> bytes:
    """Execute a credential HTTP request with bounded retries and secret-redacted error wrapping."""
    prefix = endpoint_label if error_prefix is None else error_prefix
    try:
        return _read_credential_response(
            req,
            timeout=timeout,
            bypass_proxy=bypass_proxy,
            endpoint_label=endpoint_label,
        )
    except urllib.error.HTTPError as exc:
        msg = f"{endpoint_label} returned HTTP {exc.code}"
        raise ImproperConfigurationError(msg) from exc
    except urllib.error.URLError as exc:
        msg = f"{prefix} request failed: {type(exc.reason).__name__}"
        raise ImproperConfigurationError(msg) from exc
    except OSError as exc:
        msg = f"{prefix} request failed: {type(exc).__name__}"
        raise ImproperConfigurationError(msg) from exc


def _decode_json_mapping(raw_bytes: bytes, *, source_label: str) -> Mapping[str, Any]:
    """Decode a credential JSON response and assert it is a mapping without leaking payload details."""
    try:
        decoded = decode_json(raw_bytes)
    except (msgspec.MsgspecError, ValueError, TypeError):
        msg = f"Malformed {source_label} JSON payload"
        raise ImproperConfigurationError(msg) from None
    if not isinstance(decoded, Mapping):
        msg = f"{source_label} JSON payload must be an object"
        raise ImproperConfigurationError(msg)
    return decoded


def _validate_token_dialer_inputs(port: int | None, token_provider: Any) -> None:
    """Validate optional TCP port and `DatabaseTokenProvider` contract for cloud token dialers."""
    if port is not None:
        validate_dialer_port(port)
    if token_provider is not None and not isinstance(token_provider, DatabaseTokenProvider):
        msg = "token_provider must implement DatabaseTokenProvider"
        raise ImproperConfigurationError(msg)


def validate_connector_retry_config(
    retry_count: Any = DEFAULT_CONNECTOR_RETRY_COUNT,
    retry_delay: Any = DEFAULT_CONNECTOR_RETRY_DELAY,
    retry_max_delay: Any = DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
) -> tuple[int, float, float]:
    """Validate and normalize zero-sidecar connector retry settings.

    Args:
        retry_count: Maximum retry attempts on transient errors (``0`` disables retries).
        retry_delay: Initial backoff delay in seconds before jittered exponential retries.
        retry_max_delay: Upper bound in seconds for any single retry backoff delay.

    Returns:
        Normalized ``(retry_count, retry_delay, retry_max_delay)`` tuple.

    Raises:
        ImproperConfigurationError: If any setting is invalid, boolean, negative, or non-finite,
            or if ``retry_max_delay < retry_delay``.
    """
    if isinstance(retry_count, bool) or not isinstance(retry_count, int) or retry_count < 0:
        msg = "connector_retry_count must be a non-negative integer"
        raise ImproperConfigurationError(msg)

    delays: list[float] = []
    for key, raw_value in (
        ("connector_retry_delay", retry_delay),
        ("connector_retry_max_delay", retry_max_delay),
    ):
        if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
            msg = f"{key} must be a finite non-negative number"
            raise ImproperConfigurationError(msg)
        value = float(raw_value)
        if not math.isfinite(value) or value < 0.0:
            msg = f"{key} must be a finite non-negative number"
            raise ImproperConfigurationError(msg)
        delays.append(value)

    if delays[1] < delays[0]:
        msg = "connector_retry_max_delay must be greater than or equal to connector_retry_delay"
        raise ImproperConfigurationError(msg)

    return retry_count, delays[0], delays[1]


def parse_connector_retry_count(raw_value: str) -> int:
    """Parse a DSN query parameter value for ``connector_retry_count``."""
    stripped = raw_value.strip()
    if not stripped or not stripped.isascii():
        msg = "connector_retry_count must be a non-negative integer"
        raise ImproperConfigurationError(msg)
    try:
        parsed = int(stripped, 10)
    except ValueError as exc:
        msg = "connector_retry_count must be a non-negative integer"
        raise ImproperConfigurationError(msg) from exc
    if parsed < 0:
        msg = "connector_retry_count must be a non-negative integer"
        raise ImproperConfigurationError(msg)
    return parsed


def parse_connector_retry_delay(raw_value: str, *, field_name: str) -> float:
    """Parse a DSN query parameter value for ``connector_retry_delay`` or ``connector_retry_max_delay``."""
    stripped = raw_value.strip()
    try:
        parsed = float(stripped)
    except ValueError as exc:
        msg = f"{field_name} must be a finite non-negative number"
        raise ImproperConfigurationError(msg) from exc
    if not math.isfinite(parsed) or parsed < 0.0:
        msg = f"{field_name} must be a finite non-negative number"
        raise ImproperConfigurationError(msg)
    return parsed


def parse_connector_retry_query_overrides(
    query: Mapping[str, list[str]],
    overrides: Mapping[str, Any],
) -> dict[str, Any]:
    """Merge connector retry DSN query parameters into `overrides` without clobbering explicit kwargs."""
    kwargs: dict[str, Any] = dict(overrides)
    if "connector_retry_count" in query and "connector_retry_count" not in kwargs:
        kwargs["connector_retry_count"] = parse_connector_retry_count(query["connector_retry_count"][0])
    for field_name in ("connector_retry_delay", "connector_retry_max_delay"):
        if field_name in query and field_name not in kwargs:
            kwargs[field_name] = parse_connector_retry_delay(query[field_name][0], field_name=field_name)
    return kwargs


def calculate_connector_backoff_seconds(
    attempt: int,
    base_delay_seconds: float,
    max_delay_seconds: float,
) -> float:
    """Calculate jittered exponential backoff delay in seconds for connector retries.

    Caps the exponential term before applying half-jitter so retries spread across
    ``[capped / 2, capped]`` when competing callers start concurrently.

    Args:
        attempt: Zero-based retry attempt index (``0`` before the first retry).
        base_delay_seconds: Initial delay in seconds before capping and jitter.
        max_delay_seconds: Upper bound in seconds for any single retry delay.

    Returns:
        Non-negative delay in seconds.
    """
    if base_delay_seconds <= 0.0 or max_delay_seconds <= 0.0:
        return 0.0
    exponent = min(max(attempt, 0), 30)
    capped = min(base_delay_seconds * (2**exponent), max_delay_seconds)
    return _SYSTEM_RANDOM.uniform(capped / 2.0, capped)


def is_transient_connector_error(error: BaseException) -> bool:
    """Return whether a Cloud SQL or AlloyDB dialer error is transient and retryable.

    Inspects loaded optional connector, HTTP, and RPC modules via ``sys.modules`` to avoid
    eager imports when those packages are unused. Walks bounded causal chains
    (``cause``, ``raw_error``, ``urllib.error.URLError.reason``, ``__cause__``, and
    unsuppressed ``__context__``) and fails fast on cancellation, TLS/SSL verification,
    authentication, permission, not-found, configuration, and closed-connector errors.

    Args:
        error: Exception raised while refreshing dialer credentials or opening a connection.

    Returns:
        ``True`` if the failure is transient and safe to retry, otherwise ``False``.
    """
    stack: list[BaseException] = [error]
    seen: set[int] = set()
    depth = 0
    default_verdict = False
    while stack and depth < _MAX_CONNECTOR_ERROR_DEPTH:
        current = stack.pop()
        obj_id = id(current)
        if obj_id in seen:
            continue
        seen.add(obj_id)
        depth += 1

        verdict = _classify_connector_error(current)
        if verdict is not None:
            return verdict
        if _is_retryable_connector_wrapper(current):
            default_verdict = True

        next_candidates = _next_connector_error_causes(current)
        stack.extend(candidate for candidate in reversed(next_candidates) if id(candidate) not in seen)
    return default_verdict


def validate_dialer_port(port: object) -> int:
    """Validate that a TCP port is a non-boolean integer within 1..65535."""
    if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
        msg = f"port must be an integer between 1 and 65535, got {port!r}"
        raise ImproperConfigurationError(msg)
    return port


def validate_dialer_non_empty(value: str, *, field_name: str) -> str:
    """Validate that a string configuration field is non-empty and free of NUL bytes."""
    if "\x00" in value:
        msg = f"{field_name} must not contain NUL bytes"
        raise ImproperConfigurationError(msg)
    stripped = value.strip()
    if not stripped:
        msg = f"{field_name} must be a non-empty string"
        raise ImproperConfigurationError(msg)
    return stripped


def format_dialer_url_host(host: str) -> str:
    """Format a hostname or IPv6 literal for safe inclusion in a database URI authority."""
    if ":" in host and not (host.startswith("[") and host.endswith("]")):
        return f"[{host}]"
    return host


def build_verify_full_tls_context(ca_pem: str | None = None) -> ssl.SSLContext:
    """Build a `verify-full` client `SSLContext` enforcing TLS 1.2+, `CERT_REQUIRED`, and hostname checks."""
    if ca_pem is not None:
        validated_pem = validate_dialer_non_empty(ca_pem, field_name="ca_pem")
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.load_verify_locations(cadata=validated_pem)
    else:
        ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.check_hostname = True
    return ctx


class EphemeralCertBundle(FrozenBaseStruct, frozen=True, gc=False, kw_only=True):
    """Ephemeral mTLS certificate bundle and server endpoint metadata."""

    ca_cert_pem: str
    """PEM-encoded instance CA certificate returned by the control-plane Admin API."""
    client_cert_pem: str
    """PEM-encoded ephemeral client certificate signed by the instance CA."""
    private_key_pem: str
    """PEM-encoded ephemeral client RSA/ECDSA private key."""
    server_ip: str = "127.0.0.1"
    """Resolved public, private, or PSC IP address of the database instance."""
    expiration_ts: float = 0.0
    """Unix epoch timestamp when the ephemeral client certificate expires."""


def generate_ephemeral_keypair() -> tuple[str, str]:
    """Generate an ephemeral ECDSA P-384 client certificate and private key PEM pair."""
    return CloudSQLDialer("p:r:i").generate_ephemeral_keypair()


class _BaseGCPDialer:
    """Shared TLS 1.3 context construction, IAM token caching, and Admin HTTP helpers."""

    _connector_name: ClassVar[str] = "gcp"
    _tls_temp_prefix: ClassVar[str] = "vtb-gcp-tls-"

    __slots__ = (
        "__weakref__",
        "_cached_cert_bundle",
        "_cached_expiry",
        "_cached_ssl_bundle",
        "_cached_ssl_context",
        "_cached_token",
        "_config",
        "_refresh_locks",
        "_ssl_lock",
        "_token_cache",
        "_uri",
    )

    def __init__(
        self,
        config: Any,
        uri: Any,
        *,
        token_cache: Any = None,
        default_cache_cls_name: str | None = None,
    ) -> None:
        self._config = config
        self._uri = uri
        self._cached_token: str | None = None
        self._cached_expiry: float = 0.0
        self._cached_cert_bundle: EphemeralCertBundle | None = None
        self._cached_ssl_context: ssl.SSLContext | None = None
        self._cached_ssl_bundle: EphemeralCertBundle | None = None
        self._ssl_lock = threading.Lock()
        self._refresh_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        self._token_cache = token_cache
        if self._token_cache is None and default_cache_cls_name is not None:
            cache_cls = getattr(_native_vertebra, default_cache_cls_name, None)
            if cache_cls is not None:
                self._token_cache = cache_cls()

    @property
    def config(self) -> Any:
        """Return the configuration for this dialer."""
        return self._config

    @property
    def uri(self) -> Any:
        """Return the parsed GCP instance URI."""
        return self._uri

    @property
    def port(self) -> int:
        """Return the remote mTLS proxy port."""
        return int(self._config.port)

    @staticmethod
    def generate_ephemeral_keypair() -> tuple[str, str]:
        """Generate an ephemeral ECDSA P-384 client certificate and private key PEM pair."""
        return generate_ephemeral_keypair()

    def needs_refresh(self, now_ts: float | None = None) -> bool:
        """Return True if the cached IAM token or certificate is within the refresh lead window."""
        current = time.time() if now_ts is None else now_ts
        lead_seconds = int(getattr(self._config, "refresh_lead_seconds", 0))
        return self._cached_token is None or (self._cached_expiry - current) <= lead_seconds

    def cache_iam_token(self, token: str, expires_in_seconds: int = 3600, *, now_ts: float | None = None) -> None:
        """Store a refreshed OAuth2 IAM database login token."""
        current = time.time() if now_ts is None else now_ts
        self._cached_token = token
        self._cached_expiry = current + expires_in_seconds

    def build_tls_context(
        self,
        *,
        ca_pem: str | None = None,
        client_cert_pem: str | None = None,
        client_key_pem: str | None = None,
    ) -> ssl.SSLContext:
        """Build a peer-verified TLS 1.3 ``SSLContext`` for zero-sidecar mTLS connections."""
        if ca_pem:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.load_verify_locations(cadata=ca_pem)
        else:
            ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_REQUIRED
        if client_cert_pem and client_key_pem:
            with tempfile.TemporaryDirectory(prefix=self._tls_temp_prefix) as tmpdir:
                tmp_path = Path(tmpdir)
                tmp_path.chmod(0o700)
                cert_file = tmp_path / "cert.pem"
                key_file = tmp_path / "key.pem"
                cert_file.write_text(client_cert_pem, encoding="utf-8")
                key_file.write_text(client_key_pem, encoding="utf-8")
                cert_file.chmod(0o600)
                key_file.chmod(0o600)
                ctx.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
        return ctx

    @staticmethod
    def _unwrap_access_token(raw: Any) -> str:
        if raw is None:
            return ""
        if hasattr(raw, "access_token"):
            return str(raw.access_token or "")
        return str(raw or "")

    @staticmethod
    def _post_urllib(url: str, payload: bytes, headers: dict[str, str]) -> bytes:
        req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
        host = (urlsplit(url).hostname or "").lower()
        return _read_credential_response(
            req,
            timeout=10.0,
            bypass_proxy=_should_bypass_proxy(host),
            endpoint_label="GCP Admin API",
            max_retries=0,
        )

    def _get_refresh_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._ssl_lock:
            lock = self._refresh_locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._refresh_locks[loop] = lock
            return lock

    def _clear_cached_credentials(self) -> None:
        self._cached_token = None
        self._cached_cert_bundle = None
        self._cached_expiry = 0.0
        with self._ssl_lock:
            self._cached_ssl_context = None
            self._cached_ssl_bundle = None

    def _resolve_ssl_context(self, ssl_context: ssl.SSLContext | None) -> ssl.SSLContext:
        if ssl_context is not None:
            return ssl_context
        with self._ssl_lock:
            bundle = self._cached_cert_bundle
            if self._cached_ssl_context is not None and bundle is self._cached_ssl_bundle:
                return self._cached_ssl_context
            if bundle is not None:
                ctx = self.build_tls_context(
                    ca_pem=bundle.ca_cert_pem or None,
                    client_cert_pem=bundle.client_cert_pem or None,
                    client_key_pem=bundle.private_key_pem or None,
                )
            else:
                ctx = self.build_tls_context()
            self._cached_ssl_context = ctx
            self._cached_ssl_bundle = bundle
            return ctx

    def _resolve_sync_token(
        self,
        explicit_token: str | None = None,
        *,
        use_cache: bool = True,
    ) -> str:
        resolved = self._unwrap_access_token(explicit_token) if explicit_token is not None else ""
        if explicit_token is None and use_cache:
            if self._token_cache is not None and hasattr(self._token_cache, "get_token"):
                resolved = self._unwrap_access_token(self._token_cache.get_token())
            if not resolved and self._cached_token:
                resolved = self._cached_token
        if resolved:
            self._cached_token = resolved
        return resolved

    async def _resolve_async_token(
        self,
        explicit_token: str | None = None,
        *,
        use_cache: bool = True,
    ) -> str:
        resolved = self._unwrap_access_token(explicit_token) if explicit_token is not None else ""
        if explicit_token is None and use_cache:
            if self._token_cache is not None and hasattr(self._token_cache, "get_token"):
                res = self._token_cache.get_token()
                raw_token = await res if inspect.isawaitable(res) else res
                resolved = self._unwrap_access_token(raw_token)
            if not resolved and self._cached_token:
                resolved = self._cached_token
        if resolved:
            self._cached_token = resolved
        return resolved

    def _connector_retry_settings(self) -> tuple[int, float, float]:
        return validate_connector_retry_config(
            getattr(self._config, "connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT),
            getattr(self._config, "connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY),
            getattr(self._config, "connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY),
        )

    def _run_with_retry_sync[T](self, operation: str, fn: Callable[[], T]) -> T:
        max_retries, base_delay, max_delay = self._connector_retry_settings()
        attempt = 0
        while True:
            try:
                return fn()
            except Exception as exc:
                if attempt >= max_retries or not is_transient_connector_error(exc):
                    raise
                retry_delay = calculate_connector_backoff_seconds(attempt, base_delay, max_delay)
                logger.warning(
                    "connector.retry",
                    extra={
                        "connector": self._connector_name,
                        "operation": operation,
                        "attempt": attempt + 1,
                        "max_retries": max_retries,
                        "delay_seconds": round(retry_delay, 3),
                        "error_type": type(exc).__name__,
                    },
                )
            if retry_delay > 0.0:
                time.sleep(retry_delay)
            attempt += 1

    async def _run_with_retry_async[T](self, operation: str, fn: Callable[[], Awaitable[T]]) -> T:
        max_retries, base_delay, max_delay = self._connector_retry_settings()
        attempt = 0
        while True:
            try:
                return await fn()
            except Exception as exc:
                if attempt >= max_retries or not is_transient_connector_error(exc):
                    raise
                retry_delay = calculate_connector_backoff_seconds(attempt, base_delay, max_delay)
                logger.warning(
                    "connector.retry",
                    extra={
                        "connector": self._connector_name,
                        "operation": operation,
                        "attempt": attempt + 1,
                        "max_retries": max_retries,
                        "delay_seconds": round(retry_delay, 3),
                        "error_type": type(exc).__name__,
                    },
                )
            if retry_delay > 0.0:
                await asyncio.sleep(retry_delay)
            attempt += 1

    def _execute_http_sync(
        self,
        url: str,
        payload: bytes,
        headers: dict[str, str],
        http_transport: Callable[[str, bytes, dict[str, str]], bytes] | None = None,
    ) -> bytes:
        def _send() -> bytes:
            if http_transport is not None:
                return http_transport(url, payload, headers)
            return self._post_urllib(url, payload, headers)

        return self._run_with_retry_sync("admin_api", _send)

    async def _execute_http_async(
        self,
        url: str,
        payload: bytes,
        headers: dict[str, str],
        http_transport: Callable[[str, bytes, dict[str, str]], Any] | None = None,
    ) -> bytes:
        async def _send() -> bytes:
            if http_transport is None:
                return await run_sync(self._post_urllib, url, payload, headers)
            if inspect.iscoroutinefunction(http_transport):
                return bytes(await http_transport(url, payload, headers))
            res = await run_sync(http_transport, url, payload, headers)
            awaited = await res if inspect.isawaitable(res) else res
            return bytes(awaited)

        return await self._run_with_retry_async("admin_api", _send)

    def _refresh_bundle_sync(
        self,
        build_request: Callable[[str, str], tuple[str, bytes, dict[str, str]]],
        parse_response: Callable[[bytes, str], EphemeralCertBundle],
        *,
        public_key_pem: str | None = None,
        private_key_pem: str | None = None,
        access_token: str | None = None,
        http_transport: Callable[[str, bytes, dict[str, str]], bytes] | None = None,
    ) -> EphemeralCertBundle:
        resolved_token = self._resolve_sync_token(access_token)
        resolved_pub = public_key_pem
        resolved_priv = private_key_pem
        if resolved_pub is None or resolved_priv is None:
            gen_pub, gen_priv = self.generate_ephemeral_keypair()
            resolved_pub = resolved_pub or gen_pub
            resolved_priv = resolved_priv or gen_priv
        url, payload, headers = build_request(resolved_pub, resolved_token)
        resp_bytes = self._execute_http_sync(url, payload, headers, http_transport)
        bundle = parse_response(resp_bytes, resolved_priv)
        self._cached_cert_bundle = bundle
        return bundle

    async def _refresh_bundle_async(
        self,
        build_request: Callable[[str, str], tuple[str, bytes, dict[str, str]]],
        parse_response: Callable[[bytes, str], EphemeralCertBundle],
        *,
        public_key_pem: str | None = None,
        private_key_pem: str | None = None,
        access_token: str | None = None,
        http_transport: Callable[[str, bytes, dict[str, str]], Any] | None = None,
    ) -> EphemeralCertBundle:
        resolved_token = await self._resolve_async_token(access_token)
        resolved_pub = public_key_pem
        resolved_priv = private_key_pem
        if resolved_pub is None or resolved_priv is None:
            gen_pub, gen_priv = await run_sync(self.generate_ephemeral_keypair)
            resolved_pub = resolved_pub or gen_pub
            resolved_priv = resolved_priv or gen_priv
        url, payload, headers = build_request(resolved_pub, resolved_token)
        resp_bytes = await self._execute_http_async(url, payload, headers, http_transport)
        bundle = parse_response(resp_bytes, resolved_priv)
        self._cached_cert_bundle = bundle
        return bundle


def _instance_of_module_attrs(error: BaseException, module: Any, names: tuple[str, ...]) -> bool:
    for name in names:
        candidate = getattr(module, name, None)
        if isinstance(candidate, type) and isinstance(error, candidate):
            return True
    return False


def _extract_grpc_status_name(error: BaseException) -> str | None:
    raw_status: Any = getattr(error, "grpc_status_code", None)
    if raw_status is None:
        code_attr = getattr(error, "code", None)
        if callable(code_attr):
            try:
                raw_status = code_attr()
            except TypeError:
                raw_status = None
    if raw_status is None:
        return None
    status_name = getattr(raw_status, "name", None)
    if isinstance(status_name, str) and status_name:
        return status_name.strip().upper()
    if isinstance(raw_status, str) and raw_status:
        normalized = raw_status.strip().upper()
        if "." in normalized:
            normalized = normalized.rsplit(".", maxsplit=1)[-1]
        return normalized
    return None


def _classify_connector_error(error: BaseException) -> bool | None:
    if not isinstance(error, Exception):
        return False
    if isinstance(
        error,
        (
            ImproperConfigurationError,
            MissingDependencyError,
            ValueError,
            TypeError,
            KeyError,
            PermissionError,
            ssl.SSLError,
        ),
    ):
        return False
    if isinstance(error, urllib.error.HTTPError):
        return error.code in _TRANSIENT_HTTP_STATUS_CODES
    if isinstance(error, (TimeoutError, ConnectionError, asyncio.IncompleteReadError)):
        return True
    if isinstance(error, socket.gaierror):
        return error.errno in _TRANSIENT_GAI_ERRNOS
    if isinstance(error, urllib.error.URLError):
        return None

    if isinstance(error, _PERMANENT_NATIVE_ERROR_TYPES):
        return False

    cloud_sql_exc_mod = sys.modules.get("google.cloud.sql.connector.exceptions")
    if cloud_sql_exc_mod is not None:
        if _instance_of_module_attrs(error, cloud_sql_exc_mod, _PERMANENT_CLOUD_SQL_ERROR_NAMES):
            return False
        if _instance_of_module_attrs(error, cloud_sql_exc_mod, ("ResourceExhaustedError",)):
            return None

    alloydb_exc_mod = sys.modules.get("google.cloud.alloydb.connector.exceptions")
    if alloydb_exc_mod is not None:
        if _instance_of_module_attrs(error, alloydb_exc_mod, _PERMANENT_ALLOYDB_ERROR_NAMES):
            return False
        if _instance_of_module_attrs(error, alloydb_exc_mod, ("ResourceExhaustedError",)):
            return None

    api_core_exc_mod = sys.modules.get("google.api_core.exceptions")
    if api_core_exc_mod is not None:
        if _instance_of_module_attrs(error, api_core_exc_mod, ("RetryError",)):
            return None
        if _instance_of_module_attrs(error, api_core_exc_mod, _TRANSIENT_API_CORE_ERROR_NAMES):
            return True
        if _instance_of_module_attrs(error, api_core_exc_mod, _PERMANENT_API_CORE_ERROR_NAMES):
            return False

    auth_exc_mod = sys.modules.get("google.auth.exceptions")
    if auth_exc_mod is not None:
        if _instance_of_module_attrs(error, auth_exc_mod, ("DefaultCredentialsError", "OAuthError")):
            return False
        if _instance_of_module_attrs(error, auth_exc_mod, ("TransportError",)):
            return True
        if (
            _instance_of_module_attrs(error, auth_exc_mod, ("RefreshError",))
            and getattr(error, "retryable", False) is True
        ):
            return True

    aiohttp_mod = sys.modules.get("aiohttp")
    if aiohttp_mod is not None:
        if _instance_of_module_attrs(
            error,
            aiohttp_mod,
            (
                "ClientSSLError",
                "ClientConnectorCertificateError",
                "ClientConnectorSSLError",
                "ServerFingerprintMismatch",
            ),
        ):
            return False
        if _instance_of_module_attrs(error, aiohttp_mod, ("ClientResponseError",)):
            response_status = getattr(error, "status", None)
            return (
                isinstance(response_status, int)
                and not isinstance(response_status, bool)
                and response_status in _TRANSIENT_HTTP_STATUS_CODES
            )
        if _instance_of_module_attrs(
            error,
            aiohttp_mod,
            ("ServerTimeoutError", "ClientConnectionError", "ServerDisconnectedError", "ClientConnectorError"),
        ):
            return True

    grpc_status_name = _extract_grpc_status_name(error)
    if grpc_status_name is not None:
        if grpc_status_name in _PERMANENT_GRPC_STATUS_NAMES:
            return False
        if grpc_status_name in _TRANSIENT_GRPC_STATUS_NAMES:
            return True

    return None


def _is_retryable_connector_wrapper(error: BaseException) -> bool:
    cloud_sql_exc_mod = sys.modules.get("google.cloud.sql.connector.exceptions")
    if cloud_sql_exc_mod is not None and _instance_of_module_attrs(
        error, cloud_sql_exc_mod, ("ResourceExhaustedError",)
    ):
        return True
    alloydb_exc_mod = sys.modules.get("google.cloud.alloydb.connector.exceptions")
    if alloydb_exc_mod is not None and _instance_of_module_attrs(error, alloydb_exc_mod, ("ResourceExhaustedError",)):
        return True
    api_core_exc_mod = sys.modules.get("google.api_core.exceptions")
    return api_core_exc_mod is not None and _instance_of_module_attrs(error, api_core_exc_mod, ("RetryError",))


def _next_connector_error_causes(error: BaseException) -> list[BaseException]:
    causes: list[BaseException] = []
    if isinstance(error, urllib.error.URLError) and isinstance(error.reason, BaseException):
        causes.append(error.reason)
    retry_cause = getattr(error, "cause", None)
    if isinstance(retry_cause, BaseException):
        causes.append(retry_cause)
    raw_error = getattr(error, "raw_error", None)
    if isinstance(raw_error, BaseException):
        causes.append(raw_error)
    if error.__cause__ is not None:
        causes.append(error.__cause__)
    if error.__context__ is not None and not error.__suppress_context__:
        causes.append(error.__context__)
    return causes


class _BaseTokenDialerMixin:
    """Shared TLS context, CA PEM, and token-provider accessors for AWS/Azure dialers."""

    __slots__ = ()

    _ca_pem: str | None
    _database: str
    _native: Any
    _ssl_context: ssl.SSLContext
    _token_provider: DatabaseTokenProvider

    @property
    def endpoint_host(self) -> str:
        """Return the normalized database endpoint hostname."""
        return str(self._native.endpoint_host)

    @property
    def port(self) -> int:
        """Return the database TCP server port."""
        return int(self._native.port)

    @property
    def database(self) -> str:
        """Return the default database name used by `connection_kwargs()`."""
        return self._database

    @property
    def ca_pem(self) -> str | None:
        """Return the custom Root CA PEM override, or `None` when using system WebPKI roots."""
        return self._ca_pem

    @property
    def ssl_context(self) -> ssl.SSLContext:
        """Return the cached `verify-full` client `ssl.SSLContext`."""
        return self._ssl_context

    @property
    def token_provider(self) -> DatabaseTokenProvider:
        """Return the `DatabaseTokenProvider` minting short-lived database auth tokens."""
        return self._token_provider

    def build_tls_context(self, *, ca_pem: str | None = None) -> ssl.SSLContext:
        """Construct a fresh `verify-full` `ssl.SSLContext` seeded with `ca_pem` or the dialer's CA bundle."""
        return build_verify_full_tls_context(self._ca_pem if ca_pem is None else ca_pem)

    def invalidate_token(self) -> None:
        """Clear any cached authentication token snapshot."""
        self._token_provider.invalidate()

    def _resolve_tls_target(
        self,
        host: str | None,
        port: int | None,
        server_hostname: str | None,
        ssl_context: ssl.SSLContext | None,
    ) -> tuple[str, int, str, ssl.SSLContext]:
        target_host = self.endpoint_host if host is None else validate_dialer_non_empty(host, field_name="host")
        target_port = self.port if port is None else validate_dialer_port(port)
        tls_hostname = (
            self.endpoint_host
            if server_hostname is None
            else validate_dialer_non_empty(server_hostname, field_name="server_hostname")
        )
        return target_host, target_port, tls_hostname, self._ssl_context if ssl_context is None else ssl_context


class _SyncTokenDialerMixin(_BaseTokenDialerMixin):
    """Shared synchronous token resolution, TLS connection, and lifecycle helpers."""

    __slots__ = ()

    def resolve_token(self, *, force_refresh: bool = False) -> str:
        """Synchronously return a cached or freshly acquired IAM authentication token."""
        return str(self._token_provider.resolve_sync(force_refresh=force_refresh))

    def connect(
        self,
        host: str | None = None,
        *,
        port: int | None = None,
        server_hostname: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> ssl.SSLSocket:
        """Establish a synchronous `verify-full` TLS socket to the database endpoint."""
        target_host, target_port, tls_hostname, ctx = self._resolve_tls_target(host, port, server_hostname, ssl_context)
        raw_sock = socket.create_connection((target_host, target_port), timeout=timeout)
        try:
            return ctx.wrap_socket(raw_sock, server_hostname=tls_hostname)
        except BaseException:
            raw_sock.close()
            raise

    def close(self) -> None:
        """Clear cached authentication token state."""
        self.invalidate_token()

    def __call__(
        self,
        host: str | None = None,
        *,
        port: int | None = None,
        server_hostname: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> ssl.SSLSocket:
        """Callable dialer entrypoint returning a verified synchronous TLS socket."""
        return self.connect(
            host,
            port=port,
            server_hostname=server_hostname,
            ssl_context=ssl_context,
            timeout=timeout,
        )


class _AsyncTokenDialerMixin(_BaseTokenDialerMixin):
    """Shared asynchronous token resolution, TLS stream connection, and lifecycle helpers."""

    __slots__ = ()

    async def resolve_token(self, *, force_refresh: bool = False) -> str:
        """Asynchronously return a cached or freshly acquired token without blocking the event loop."""
        return str(await self._token_provider.resolve_async(force_refresh=force_refresh))

    async def connect(
        self,
        host: str | None = None,
        *,
        port: int | None = None,
        server_hostname: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Establish an asynchronous `verify-full` TLS stream pair to the database endpoint."""
        target_host, target_port, tls_hostname, ctx = self._resolve_tls_target(host, port, server_hostname, ssl_context)
        async with asyncio.timeout(timeout):
            return await asyncio.open_connection(target_host, target_port, ssl=ctx, server_hostname=tls_hostname)

    async def close(self) -> None:
        """Clear cached authentication token state."""
        self.invalidate_token()
