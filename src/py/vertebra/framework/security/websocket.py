"""WebSocket transport security, single-use connect tokens, and origin validation."""

import base64
import binascii
import hashlib
import hmac
import inspect
import secrets
import threading
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from ipaddress import AddressValueError, IPv4Address, IPv6Address
from string import hexdigits
from typing import Any, Protocol, runtime_checkable
from urllib.parse import parse_qsl, urlsplit

import msgspec

from vertebra.framework.security.principal import (
    AuthenticatedPrincipal,
    CredentialRestrictions,
    Principal,
    SecurityContext,
)
from vertebra.utils.validation import FrozenDict

__all__ = (
    "MAXIMUM_CONNECT_TOKEN_TTL",
    "RESERVED_QUERY_PARAMETERS",
    "IssuedWebSocketConnectToken",
    "MemoryWebSocketConnectTokenStore",
    "WebSocketCloseCodes",
    "WebSocketConnectAuthorization",
    "WebSocketConnectTokenIssuer",
    "WebSocketConnectTokenService",
    "WebSocketConnectTokenStore",
    "WebSocketConnectTokenUnavailableError",
    "WebSocketHandshakeResult",
    "WebSocketSecurityConfig",
    "extract_websocket_handshake",
    "validate_websocket_origin",
)

MAXIMUM_CONNECT_TOKEN_TTL = timedelta(seconds=120)
RESERVED_QUERY_PARAMETERS: frozenset[str] = frozenset({"access_token", "authorization", "bearer", "jwt", "token"})


class WebSocketConnectTokenUnavailableError(RuntimeError):
    """Raised when a connect token store, epoch lookup, or revocation check fails."""


class WebSocketCloseCodes(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Stable WebSocket close codes for authentication, authorization, and transient failures."""

    unauthenticated: int = 4401
    unauthorized: int = 4403
    verification_unavailable: int = 1013

    def __post_init__(self) -> None:
        """Validate that close code assignments are distinct and within permitted ranges."""
        values = (self.unauthenticated, self.unauthorized, self.verification_unavailable)
        if (
            any(code.__class__ is not int for code in values)
            or not _PRIVATE_CLOSE_CODE_MIN <= self.unauthenticated <= _PRIVATE_CLOSE_CODE_MAX
            or not _PRIVATE_CLOSE_CODE_MIN <= self.unauthorized <= _PRIVATE_CLOSE_CODE_MAX
            or (
                self.verification_unavailable != _DEFAULT_UNAVAILABLE_CLOSE
                and not _PRIVATE_CLOSE_CODE_MIN <= self.verification_unavailable <= _PRIVATE_CLOSE_CODE_MAX
            )
            or len(set(values)) != len(values)
            or self.unauthenticated == _DEFAULT_UNAUTHORIZED_CLOSE
            or self.unauthorized == _DEFAULT_UNAUTHENTICATED_CLOSE
            or self.verification_unavailable in {_DEFAULT_UNAUTHENTICATED_CLOSE, _DEFAULT_UNAUTHORIZED_CLOSE}
        ):
            msg = "WebSocket close code assignments are invalid"
            raise ValueError(msg)


class WebSocketConnectAuthorization(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable connect token authorization with separate handshake and credential expiries."""

    token_id: str
    subject_id: str
    security_epoch: int
    route_name: str
    origin: str | None
    expires_at: datetime
    credential_expires_at: datetime | None = None
    restrictions: Any = None
    policy_fingerprint: str | None = None
    claims: FrozenDict[str, Any] = msgspec.field(default_factory=FrozenDict)
    issued_at: datetime | None = None

    def __post_init__(self) -> None:
        """Validate identifiers, origin syntax, epoch, and timezone-aware timestamps."""
        if (
            not _is_strict_text(self.token_id)
            or not _is_strict_text(self.subject_id)
            or not _is_strict_text(self.route_name)
            or self.security_epoch.__class__ is not int
            or self.security_epoch < 0
        ):
            msg = "WebSocket connect authorization fields are invalid"
            raise ValueError(msg)
        if self.origin is not None:
            validate_websocket_origin(
                self.origin,
                native=not self.origin.lower().startswith(_HTTP_ORIGIN_PREFIXES),
            )
        normalized_expires = _aware_utc(self.expires_at)
        msgspec.structs.force_setattr(self, "expires_at", normalized_expires)
        if self.credential_expires_at is not None:
            msgspec.structs.force_setattr(self, "credential_expires_at", _aware_utc(self.credential_expires_at))
        if self.issued_at is not None:
            normalized_issued = _aware_utc(self.issued_at)
            if normalized_expires <= normalized_issued:
                msg = "WebSocket connect token expires_at must be after issued_at"
                raise ValueError(msg)
            msgspec.structs.force_setattr(self, "issued_at", normalized_issued)
        msgspec.structs.force_setattr(self, "claims", FrozenDict.from_mapping(self.claims))


class IssuedWebSocketConnectToken(msgspec.Struct, frozen=True, kw_only=True):
    """Reveal-once connect token paired with its immutable authorization record."""

    token: str
    authorization: WebSocketConnectAuthorization

    def __post_init__(self) -> None:
        """Require canonical ``wsct.<id>.<secret>`` token material."""
        if _parse_connect_token(self.token) is None:
            msg = "Issued WebSocket connect token is invalid"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Omit secret connect token material from diagnostics."""
        return f"IssuedWebSocketConnectToken(token='<redacted>', authorization={self.authorization!r})"


class WebSocketHandshakeResult(msgspec.Struct, frozen=True, kw_only=True):
    """Outcome of WebSocket transport, origin, and connect token validation."""

    authorized: bool
    authorization: WebSocketConnectAuthorization | None = None
    close_code: int | None = None
    reason: str | None = None


@runtime_checkable
class WebSocketConnectTokenStore(Protocol):
    """Atomic persistence protocol for digest-only one-time WebSocket connect tokens."""

    async def store(self, authorization: WebSocketConnectAuthorization, secret_digest: bytes) -> None:
        """Persist one digest-only authorization binding, rejecting duplicate token IDs."""
        ...

    async def consume(
        self,
        token_id: str,
        secret_digest: bytes,
        *,
        now: datetime,
    ) -> WebSocketConnectAuthorization | None:
        """Atomically return and delete one matching unexpired authorization binding."""
        ...


class WebSocketSecurityConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Transport security configuration for WebSocket origin, connect token, and epoch checks."""

    allowed_origins: tuple[str, ...] = ()
    allowed_native_origins: tuple[str, ...] = ()
    connect_token_store: WebSocketConnectTokenStore | None = None
    connect_token_ttl: timedelta = timedelta(seconds=30)
    maximum_connect_token_ttl: timedelta = MAXIMUM_CONNECT_TOKEN_TTL
    connect_token_query_parameter: str = "connect_token"
    current_security_epoch: Callable[[str], Awaitable[int | None] | int | None] | None = None
    refresh_interval: timedelta | None = None
    snapshot_refresher: Callable[..., Awaitable[Any] | Any] | None = None
    revocation_source: Callable[..., Awaitable[bool] | bool] | None = None
    close_codes: WebSocketCloseCodes = msgspec.field(default_factory=WebSocketCloseCodes)
    clock: Callable[[], datetime] | None = None

    def __post_init__(self) -> None:
        """Validate allowed origins, connect token lifetimes, query parameter name, and hooks."""
        for origin in self.allowed_origins:
            validate_websocket_origin(origin, native=False)
        if len(set(self.allowed_origins)) != len(self.allowed_origins):
            msg = "WebSocket allowed_origins must be unique"
            raise ValueError(msg)
        for origin in self.allowed_native_origins:
            validate_websocket_origin(origin, native=True)
        if len(set(self.allowed_native_origins)) != len(self.allowed_native_origins):
            msg = "WebSocket allowed_native_origins must be unique"
            raise ValueError(msg)
        if self.maximum_connect_token_ttl <= timedelta(0) or self.maximum_connect_token_ttl > MAXIMUM_CONNECT_TOKEN_TTL:
            msg = "WebSocket maximum_connect_token_ttl must be positive and at most 120 seconds"
            raise ValueError(msg)
        if self.connect_token_ttl <= timedelta(0) or self.connect_token_ttl > self.maximum_connect_token_ttl:
            msg = "WebSocket connect_token_ttl must be positive and at most maximum_connect_token_ttl"
            raise ValueError(msg)
        query_param = self.connect_token_query_parameter
        if (
            not query_param
            or query_param != query_param.strip()
            or not query_param.isascii()
            or any(ch in query_param for ch in "&#=;")
        ):
            msg = "WebSocket connect_token_query_parameter must be a non-empty safe ASCII name"
            raise ValueError(msg)
        if query_param.casefold() in RESERVED_QUERY_PARAMETERS:
            msg = "WebSocket connect_token_query_parameter cannot use a reserved credential name"
            raise ValueError(msg)
        if self.refresh_interval is not None and self.refresh_interval <= timedelta(0):
            msg = "WebSocket refresh_interval must be positive"
            raise ValueError(msg)

    @property
    def all_allowed_origins(self) -> frozenset[str]:
        """Combined set of allowed browser and native custom-scheme origins."""
        return frozenset((*self.allowed_origins, *self.allowed_native_origins))

    async def verify_handshake(
        self,
        headers: Any,
        raw_query: bytes,
        *,
        route_name: str,
    ) -> WebSocketHandshakeResult:
        """Validate WebSocket origin, query parameters, and single-use connect token."""
        return await extract_websocket_handshake(
            headers,
            raw_query,
            self,
            route_name=route_name,
        )

    async def verify_active_session(
        self,
        authorization: Any,
        *,
        now: datetime | None = None,
    ) -> WebSocketHandshakeResult:
        """Re-verify an active WebSocket session's expiration, epoch, revocation, and snapshot."""
        codes = self.close_codes
        if authorization is None:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket authorization is missing",
            )
        current = _aware_utc(now if now is not None else (self.clock() if self.clock is not None else _utc_now()))
        credential_expiry = getattr(authorization, "credential_expires_at", None)
        if credential_expiry is not None and _is_timestamp_expired(credential_expiry, current):
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket credential has expired",
            )
        if not isinstance(authorization, WebSocketConnectAuthorization):
            token_expiry = getattr(authorization, "expires_at", None)
            if token_expiry is not None and _is_timestamp_expired(token_expiry, current):
                return WebSocketHandshakeResult(
                    authorized=False,
                    close_code=codes.unauthenticated,
                    reason="WebSocket authorization has expired",
                )
        failure = await _verify_epoch_and_revocation(self, authorization)
        if failure is not None:
            return failure
        if self.snapshot_refresher is not None:
            try:
                refreshed = await _refresh_snapshot(self, authorization)
            except WebSocketConnectTokenUnavailableError:
                return WebSocketHandshakeResult(
                    authorized=False,
                    close_code=codes.verification_unavailable,
                    reason="WebSocket session verification is unavailable",
                )
            if isinstance(refreshed, WebSocketHandshakeResult):
                return refreshed
            if refreshed is False:
                return WebSocketHandshakeResult(
                    authorized=False,
                    close_code=codes.unauthorized,
                    reason="WebSocket session authorization denied",
                )
            if isinstance(refreshed, WebSocketConnectAuthorization):
                return WebSocketHandshakeResult(authorized=True, authorization=refreshed)
        return WebSocketHandshakeResult(authorized=True, authorization=authorization)


class MemoryWebSocketConnectTokenStore:
    """Thread-safe in-memory digest-only store with atomic single-use consumption and TTL pruning."""

    __slots__ = ("_entries", "_lock", "_max_entries")

    def __init__(self, *, max_entries: int = 8192) -> None:
        """Initialize the in-memory store with a positive entry capacity."""
        if max_entries <= 0:
            msg = "Connect token store capacity must be positive"
            raise ValueError(msg)
        self._lock = threading.Lock()
        self._entries: dict[str, tuple[WebSocketConnectAuthorization, bytes]] = {}
        self._max_entries = max_entries

    @property
    def pending_count(self) -> int:
        """Current number of unconsumed entries held in the store."""
        with self._lock:
            return len(self._entries)

    def __len__(self) -> int:
        """Return the number of unconsumed entries currently held in the store."""
        return self.pending_count

    async def store(self, authorization: WebSocketConnectAuthorization, secret_digest: bytes) -> None:
        """Store one digest-only authorization binding, rejecting duplicate IDs and over-capacity writes."""
        if len(secret_digest) != _DIGEST_BYTES:
            msg = "WebSocket connect token digest must be a 32-byte SHA-256 digest"
            raise ValueError(msg)
        with self._lock:
            if authorization.issued_at is not None:
                self._prune_expired_locked(authorization.issued_at)
            if authorization.token_id in self._entries:
                msg = "WebSocket connect token ID already exists"
                raise ValueError(msg)
            if len(self._entries) >= self._max_entries:
                msg = "WebSocket connect token store capacity exceeded"
                raise RuntimeError(msg)
            self._entries[authorization.token_id] = (authorization, secret_digest)

    async def consume(
        self,
        token_id: str,
        secret_digest: bytes,
        *,
        now: datetime,
    ) -> WebSocketConnectAuthorization | None:
        """Atomically verify digest, prune expired entries, and delete one matching record."""
        current = _aware_utc(now)
        with self._lock:
            self._prune_expired_locked(current)
            entry = self._entries.get(token_id)
            if entry is None:
                return None
            authorization, stored_digest = entry
            if not hmac.compare_digest(secret_digest, stored_digest):
                return None
            del self._entries[token_id]
            return authorization

    def _prune_expired_locked(self, now: datetime) -> None:
        expired = [token_id for token_id, (auth, _) in self._entries.items() if auth.expires_at <= now]
        for token_id in expired:
            del self._entries[token_id]


class WebSocketConnectTokenService:
    """Issue and atomically verify one-time WebSocket connect tokens."""

    __slots__ = ("_clock", "_config", "_entropy", "_store")

    def __init__(
        self,
        config: WebSocketSecurityConfig,
        *,
        store: WebSocketConnectTokenStore | None = None,
        clock: Callable[[], datetime] | None = None,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
    ) -> None:
        """Initialize the service with security policy, backing store, and optional clock."""
        resolved_store = store if store is not None else config.connect_token_store
        if resolved_store is None:
            msg = "WebSocketConnectTokenService requires a connect_token_store"
            raise ValueError(msg)
        self._config = config
        self._store = resolved_store
        self._clock = clock if clock is not None else (config.clock if config.clock is not None else _utc_now)
        self._entropy = entropy

    @property
    def config(self) -> WebSocketSecurityConfig:
        """Configured WebSocket security policy."""
        return self._config

    @property
    def store(self) -> WebSocketConnectTokenStore:
        """Backing atomic connect token store."""
        return self._store

    async def issue(
        self,
        *,
        subject_id: str,
        route_name: str,
        origin: str | None = None,
        security_epoch: int = 0,
        ttl: timedelta | None = None,
        credential_expires_at: datetime | None = None,
        restrictions: Any = None,
        policy_fingerprint: str | None = None,
        claims: Mapping[str, Any] | None = None,
    ) -> IssuedWebSocketConnectToken:
        """Mint one single-use ``wsct.<id>.<secret>`` connect token bound to route and origin."""
        if not _is_strict_text(subject_id) or not _is_strict_text(route_name):
            msg = "WebSocket connect token subject_id and route_name must be non-empty text"
            raise ValueError(msg)
        if security_epoch.__class__ is not int or security_epoch < 0:
            msg = "WebSocket connect token security_epoch must be a non-negative integer"
            raise ValueError(msg)
        effective_ttl = ttl if ttl is not None else self._config.connect_token_ttl
        if effective_ttl <= timedelta(0) or effective_ttl > self._config.maximum_connect_token_ttl:
            msg = "WebSocket connect token TTL exceeds configured bounds"
            raise ValueError(msg)
        allowed = self._config.all_allowed_origins
        if origin is not None:
            validate_websocket_origin(origin, native=not origin.lower().startswith(_HTTP_ORIGIN_PREFIXES))
            if origin not in allowed:
                msg = f"WebSocket connect token origin {origin!r} is not allowed"
                raise ValueError(msg)
        elif allowed:
            msg = "WebSocket connect token requires an allowed origin"
            raise ValueError(msg)
        now = _aware_utc(self._clock())
        expires_at = now + effective_ttl
        normalized_credential_expiry = _aware_utc(credential_expires_at) if credential_expires_at is not None else None
        if normalized_credential_expiry is not None:
            if normalized_credential_expiry <= now:
                msg = "Cannot issue WebSocket connect token for an expired credential"
                raise ValueError(msg)
            expires_at = min(expires_at, normalized_credential_expiry)
        token_id = _encode_token_segment(self._read_entropy(_TOKEN_ID_BYTES))
        secret = _encode_token_segment(self._read_entropy(_TOKEN_SECRET_BYTES))
        digest = _connect_token_digest(token_id, secret)
        authorization = WebSocketConnectAuthorization(
            token_id=token_id,
            subject_id=subject_id,
            security_epoch=security_epoch,
            route_name=route_name,
            origin=origin,
            expires_at=expires_at,
            credential_expires_at=normalized_credential_expiry,
            restrictions=restrictions,
            policy_fingerprint=policy_fingerprint,
            claims=FrozenDict.from_mapping(claims),
            issued_at=now,
        )
        await self._store.store(authorization, digest)
        return IssuedWebSocketConnectToken(
            token=f"{_TOKEN_PREFIX}.{token_id}.{secret}",
            authorization=authorization,
        )

    async def consume(
        self,
        token: str,
        *,
        route_name: str,
        origin: str | None,
        policy_fingerprint: str | None = None,
        now: datetime | None = None,
    ) -> WebSocketHandshakeResult:
        """Atomically consume a connect token and enforce expiry, epoch, revocation, route, and origin."""
        codes = self._config.close_codes
        proof = _parse_connect_token(token)
        if proof is None:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="Invalid WebSocket connect token",
            )
        token_id, digest = proof
        current = _aware_utc(now if now is not None else self._clock())
        try:
            authorization = await self._store_consume(token_id, digest, now=current)
        except WebSocketConnectTokenUnavailableError:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.verification_unavailable,
                reason="WebSocket connect token verification is unavailable",
            )
        if authorization is None:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket connect token is invalid or expired",
            )
        if authorization.expires_at <= current:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket connect token has expired",
            )
        if authorization.credential_expires_at is not None and authorization.credential_expires_at <= current:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket credential has expired",
            )
        failure = await _verify_epoch_and_revocation(self._config, authorization)
        if failure is not None:
            return failure
        if authorization.route_name != route_name:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthorized,
                reason="WebSocket connect token route mismatch",
            )
        if authorization.origin != origin:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthorized,
                reason="WebSocket connect token origin mismatch",
            )
        if policy_fingerprint is not None and authorization.policy_fingerprint != policy_fingerprint:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthorized,
                reason="WebSocket connect token policy mismatch",
            )
        return WebSocketHandshakeResult(
            authorized=True,
            authorization=authorization,
        )

    def _read_entropy(self, length: int) -> bytes:
        try:
            raw = self._entropy(length)
        except Exception as exc:
            msg = "WebSocket connect token entropy is unavailable"
            raise ValueError(msg) from exc
        if len(raw) != length:
            msg = "WebSocket connect token entropy returned unexpected length"
            raise ValueError(msg)
        return raw

    async def _store_consume(
        self,
        token_id: str,
        digest: bytes,
        *,
        now: datetime,
    ) -> WebSocketConnectAuthorization | None:
        try:
            return await self._store.consume(token_id, digest, now=now)
        except Exception as exc:
            msg = "WebSocket connect token store failure"
            raise WebSocketConnectTokenUnavailableError(msg) from exc

    async def _lookup_security_epoch(self, subject_id: str) -> int | None:
        return await _lookup_security_epoch(self._config, subject_id)

    async def _check_revoked(self, authorization: WebSocketConnectAuthorization) -> bool:
        return await _check_revoked(self._config, authorization)


class WebSocketConnectTokenIssuer:
    """Route-oriented issuer minting single-use WebSocket connect tokens for authenticated subjects."""

    __slots__ = ("_service", "_ttl")

    def __init__(
        self,
        config: WebSocketSecurityConfig,
        *,
        store: WebSocketConnectTokenStore | None = None,
        clock: Callable[[], datetime] | None = None,
        ttl: timedelta | None = None,
    ) -> None:
        """Initialize the issuer with security config and optional store, clock, or default TTL."""
        if ttl is not None and (ttl <= timedelta(0) or ttl > config.maximum_connect_token_ttl):
            msg = "WebSocket connect token issuer TTL exceeds configured bounds"
            raise ValueError(msg)
        self._service = WebSocketConnectTokenService(config, store=store, clock=clock)
        self._ttl = ttl

    @property
    def config(self) -> WebSocketSecurityConfig:
        """Configured WebSocket security policy."""
        return self._service.config

    @property
    def service(self) -> WebSocketConnectTokenService:
        """Underlying connect token service."""
        return self._service

    async def issue(
        self,
        route_name: str,
        *,
        subject_id: str | None = None,
        principal: Principal | None = None,
        origin: str | None = None,
        security_epoch: int = 0,
        ttl: timedelta | None = None,
        credential_expires_at: datetime | None = None,
        restrictions: Any = None,
        policy_fingerprint: str | None = None,
        claims: Mapping[str, Any] | None = None,
    ) -> IssuedWebSocketConnectToken:
        """Mint one connect token bound to ``route_name`` for a ``subject_id`` or ``Principal``."""
        resolved_subject = (
            subject_id if subject_id is not None else (principal.subject if principal is not None else "")
        )
        if not resolved_subject:
            msg = "WebSocket connect token issuer requires a non-empty subject_id or principal"
            raise ValueError(msg)
        resolved_claims = claims if claims is not None else (principal.claims if principal is not None else None)
        return await self._service.issue(
            subject_id=resolved_subject,
            route_name=route_name,
            origin=origin,
            security_epoch=security_epoch,
            ttl=ttl if ttl is not None else self._ttl,
            credential_expires_at=credential_expires_at,
            restrictions=restrictions,
            policy_fingerprint=policy_fingerprint,
            claims=resolved_claims,
        )


def validate_websocket_origin(origin: str, *, native: bool = False) -> str:
    """Validate one canonical browser ``http(s)://...`` or native custom ``scheme://host`` origin.

    Args:
        origin: Candidate origin string to validate.
        native: When True, require a custom non-special ASCII ``scheme://host`` without port,
            userinfo, path, query, fragment, wildcard, or trailing dot.

    Returns:
        The validated canonical origin string unchanged.

    Raises:
        ValueError: When ``origin`` violates canonical origin rules.
    """
    if not _is_canonical_origin(origin, native=native):
        kind = "native scheme://host" if native else "HTTP(S)"
        msg = f"WebSocket origin must be a canonical {kind} origin: {origin!r}"
        raise ValueError(msg)
    return origin


async def extract_websocket_handshake(
    headers: Sequence[tuple[bytes, bytes]] | Sequence[tuple[str, str]] | Mapping[str, str],
    query_string: bytes | str,
    config: WebSocketSecurityConfig,
    *,
    route_name: str,
    now: datetime | None = None,
    policy_fingerprint: str | None = None,
) -> WebSocketHandshakeResult:
    """Validate WebSocket query parameters, Origin header, and single-use connect token.

    Rejects reusable credential query parameters (``access_token``, ``authorization``,
    ``bearer``, ``jwt``, ``token``) with ``close_codes.unauthenticated`` (4401), validates
    the ``Origin`` header against ``allowed_origins | allowed_native_origins`` (4403), and
    atomically consumes the connect token from the configured query parameter or
    ``Sec-WebSocket-Protocol`` fallback.
    """
    codes = config.close_codes
    query_token, query_error = _extract_query_connect_token(query_string, config=config)
    if query_error is not None:
        return WebSocketHandshakeResult(
            authorized=False,
            close_code=codes.unauthenticated,
            reason=query_error,
        )

    origin_values, subprotocol_values = _extract_header_values(headers)
    origin = _validate_handshake_origin(origin_values, config=config)
    if origin is None:
        reason = "WebSocket Origin is required" if not origin_values else "WebSocket Origin is not trusted"
        return WebSocketHandshakeResult(
            authorized=False,
            close_code=codes.unauthorized,
            reason=reason,
        )

    protocol_token, protocol_error = _extract_subprotocol_connect_token(subprotocol_values, config=config)
    if protocol_error is not None:
        return WebSocketHandshakeResult(
            authorized=False,
            close_code=codes.unauthenticated,
            reason=protocol_error,
        )
    if query_token is not None and protocol_token is not None:
        return WebSocketHandshakeResult(
            authorized=False,
            close_code=codes.unauthenticated,
            reason="Multiple WebSocket connect token transports presented",
        )
    token = query_token if query_token is not None else protocol_token
    if token is None:
        return WebSocketHandshakeResult(
            authorized=False,
            close_code=codes.unauthenticated,
            reason="WebSocket connect token is required",
        )
    if config.connect_token_store is None:
        return WebSocketHandshakeResult(
            authorized=False,
            close_code=codes.verification_unavailable,
            reason="WebSocket connect token store is unavailable",
        )
    service = WebSocketConnectTokenService(config, clock=(lambda: now) if now is not None else config.clock)
    return await service.consume(
        token,
        route_name=route_name,
        origin=origin,
        policy_fingerprint=policy_fingerprint,
        now=now,
    )


def security_context_from_connect_authorization(
    authorization: WebSocketConnectAuthorization,
    *,
    client_ip: str,
    headers: Mapping[str, str],
) -> SecurityContext:
    """Build the ``SecurityContext`` a consumed connect token establishes for a handshake.

    The principal is built like ``Principal.from_jwt`` from the token's subject and
    claims, with scopes from a space-separated ``scope`` claim or a ``scopes`` list
    claim. The token's restrictions narrow ``effective_authorization``.

    Args:
        authorization: Consumed connect-token authorization.
        client_ip: Peer IP address of the handshake.
        headers: Handshake request headers.

    Returns:
        Authenticated security context for the connection.
    """
    claims = dict(authorization.claims)
    raw_scope = claims.get("scope")
    raw_scopes = claims.get("scopes")
    if isinstance(raw_scope, str):
        scopes = tuple(item for item in raw_scope.split() if item)
    elif isinstance(raw_scopes, list | tuple):
        scopes = tuple(str(item) for item in raw_scopes if str(item))
    else:
        scopes = ()
    principal = Principal.from_jwt(AuthenticatedPrincipal(sub=authorization.subject_id, scopes=scopes, claims=claims))
    raw_restrictions = authorization.restrictions
    if raw_restrictions is None:
        restrictions: tuple[CredentialRestrictions, ...] = ()
    elif isinstance(raw_restrictions, CredentialRestrictions):
        restrictions = (raw_restrictions,)
    else:
        restrictions = tuple(raw_restrictions)
    return SecurityContext(
        principal=principal,
        client_ip=client_ip,
        headers=dict(headers),
        restrictions=restrictions,
    )


_DEFAULT_UNAUTHENTICATED_CLOSE = 4401
_DEFAULT_UNAUTHORIZED_CLOSE = 4403
_DEFAULT_UNAVAILABLE_CLOSE = 1013
_PRIVATE_CLOSE_CODE_MIN = 4000
_PRIVATE_CLOSE_CODE_MAX = 4999
_ASCII_CONTROL_LIMIT = 32
_HTTP_ORIGIN_PREFIXES = ("http://", "https://")
_HTTP_DEFAULT_PORTS = {"http": 80, "https": 443}
_SPECIAL_SCHEMES = frozenset({"file", "ftp", "http", "https", "ws", "wss"})
_MAXIMUM_HOST_LENGTH = 253
_MAXIMUM_HOST_LABEL_LENGTH = 63
_TOKEN_PREFIX = "wsct"
_TOKEN_DOMAIN = b"vertebra/websocket-connect-token/v1\x00"
_TOKEN_ID_BYTES = 16
_TOKEN_SECRET_BYTES = 32
_TOKEN_ID_CHARS = 22
_TOKEN_SECRET_CHARS = 43
_TOKEN_COMPONENTS = 3
_DIGEST_BYTES = hashlib.sha256().digest_size
_BASE64URL_ALPHABET = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _is_timestamp_expired(value: Any, current: datetime) -> bool:
    if isinstance(value, datetime):
        return _aware_utc(value) <= current
    if isinstance(value, int | float) and not isinstance(value, bool):
        return float(value) <= current.timestamp()
    return True


async def _lookup_security_epoch(config: WebSocketSecurityConfig, subject_id: str) -> int | None:
    epoch_fn = config.current_security_epoch
    if epoch_fn is None:
        return None
    try:
        result = epoch_fn(subject_id)
        if inspect.isawaitable(result):
            result = await result
    except Exception as exc:
        msg = "WebSocket security epoch lookup failure"
        raise WebSocketConnectTokenUnavailableError(msg) from exc
    if result is None:
        return None
    if result.__class__ is not int or result < 0:
        msg = "WebSocket security epoch lookup returned invalid value"
        raise WebSocketConnectTokenUnavailableError(msg)
    return result


async def _check_revoked(config: WebSocketSecurityConfig, authorization: Any) -> bool:
    revocation_fn = config.revocation_source
    if revocation_fn is None:
        return False
    try:
        result = revocation_fn(authorization)
        if inspect.isawaitable(result):
            result = await result
    except Exception as exc:
        msg = "WebSocket revocation source failure"
        raise WebSocketConnectTokenUnavailableError(msg) from exc
    return bool(result)


async def _refresh_snapshot(config: WebSocketSecurityConfig, authorization: Any) -> Any:
    refresher = config.snapshot_refresher
    if refresher is None:
        return None
    try:
        result = refresher(authorization)
        if inspect.isawaitable(result):
            result = await result
    except Exception as exc:
        msg = "WebSocket snapshot refresh failure"
        raise WebSocketConnectTokenUnavailableError(msg) from exc
    return result


async def _verify_epoch_and_revocation(
    config: WebSocketSecurityConfig,
    authorization: Any,
) -> WebSocketHandshakeResult | None:
    codes = config.close_codes
    if config.current_security_epoch is not None:
        subject_id = getattr(authorization, "subject_id", None)
        auth_epoch = getattr(authorization, "security_epoch", None)
        if (
            not isinstance(subject_id, str)
            or not subject_id
            or auth_epoch is None
            or auth_epoch.__class__ is not int
            or auth_epoch < 0
        ):
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket security epoch mismatch",
            )
        try:
            current_epoch = await _lookup_security_epoch(config, subject_id)
        except WebSocketConnectTokenUnavailableError:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.verification_unavailable,
                reason="WebSocket security epoch verification is unavailable",
            )
        if current_epoch is None or current_epoch != auth_epoch:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket security epoch mismatch",
            )
    if config.revocation_source is not None:
        try:
            revoked = await _check_revoked(config, authorization)
        except WebSocketConnectTokenUnavailableError:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.verification_unavailable,
                reason="WebSocket revocation verification is unavailable",
            )
        if revoked:
            return WebSocketHandshakeResult(
                authorized=False,
                close_code=codes.unauthenticated,
                reason="WebSocket authorization has been revoked",
            )
    return None


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "WebSocket connect token timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _is_strict_text(value: str) -> bool:
    return (
        value.__class__ is str
        and bool(value)
        and value == value.strip()
        and all(ord(ch) >= _ASCII_CONTROL_LIMIT for ch in value)
    )


def _canonical_hostname(value: str) -> str | None:
    if ":" in value:
        try:
            return IPv6Address(value).compressed
        except AddressValueError:
            return None
    try:
        return str(IPv4Address(value))
    except AddressValueError:
        pass
    labels = value.split(".")
    if (
        len(value) > _MAXIMUM_HOST_LENGTH
        or all(label.isdigit() for label in labels)
        or any(
            not label
            or len(label) > _MAXIMUM_HOST_LABEL_LENGTH
            or not label[0].isalnum()
            or not label[-1].isalnum()
            or any(not (ch.isalnum() or ch == "-") for ch in label)
            for label in labels
        )
    ):
        return None
    return value


def _is_canonical_origin(value: str, *, native: bool) -> bool:
    if not value or not value.isascii():
        return False
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except (UnicodeError, ValueError):
        return False
    if (
        not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
        or parsed.hostname.endswith(".")
        or "*" in parsed.hostname
        or "%" in parsed.hostname
    ):
        return False
    if native:
        if not parsed.scheme or parsed.scheme in _SPECIAL_SCHEMES or port is not None:
            return False
    elif parsed.scheme not in _HTTP_DEFAULT_PORTS:
        return False
    hostname = _canonical_hostname(parsed.hostname)
    if hostname is None:
        return False
    serialized_host = f"[{hostname}]" if ":" in hostname else hostname
    serialized_port = "" if port is None or (not native and port == _HTTP_DEFAULT_PORTS[parsed.scheme]) else f":{port}"
    return value == f"{parsed.scheme}://{serialized_host}{serialized_port}"


def _encode_token_segment(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _decode_token_segment(value: str, *, expected_bytes: int, expected_chars: int) -> bytes | None:
    if len(value) != expected_chars or any(ch not in _BASE64URL_ALPHABET for ch in value):
        return None
    try:
        encoded = value.encode("ascii")
        decoded = base64.urlsafe_b64decode(encoded + b"=" * (-len(encoded) % 4))
    except (binascii.Error, UnicodeError, ValueError):
        return None
    if len(decoded) != expected_bytes or _encode_token_segment(decoded) != value:
        return None
    return decoded


def _connect_token_digest(token_id: str, secret: str) -> bytes:
    return hashlib.sha256(_TOKEN_DOMAIN + token_id.encode("ascii") + b"\x00" + secret.encode("ascii")).digest()


def _parse_connect_token(value: str) -> tuple[str, bytes] | None:
    parts = value.split(".")
    if len(parts) != _TOKEN_COMPONENTS:
        return None
    prefix, token_id, secret = parts
    if (
        prefix != _TOKEN_PREFIX
        or _decode_token_segment(token_id, expected_bytes=_TOKEN_ID_BYTES, expected_chars=_TOKEN_ID_CHARS) is None
        or _decode_token_segment(secret, expected_bytes=_TOKEN_SECRET_BYTES, expected_chars=_TOKEN_SECRET_CHARS) is None
    ):
        return None
    return token_id, _connect_token_digest(token_id, secret)


def _valid_percent_encoding(value: str) -> bool:
    index = 0
    while (index := value.find("%", index)) >= 0:
        if index + 2 >= len(value) or value[index + 1] not in hexdigits or value[index + 2] not in hexdigits:
            return False
        index += 3
    return True


def _extract_query_connect_token(
    query_string: bytes | str,
    *,
    config: WebSocketSecurityConfig,
) -> tuple[str | None, str | None]:
    if not query_string:
        return None, None
    if isinstance(query_string, bytes):
        try:
            encoded = query_string.decode("ascii")
        except UnicodeDecodeError:
            return None, "WebSocket query credentials are invalid"
    else:
        if not query_string.isascii():
            return None, "WebSocket query credentials are invalid"
        encoded = query_string
    if not _valid_percent_encoding(encoded):
        return None, "WebSocket query credentials are invalid"
    try:
        parameters = parse_qsl(encoded, keep_blank_values=True, encoding="utf-8", errors="strict")
    except ValueError:
        return None, "WebSocket query credentials are invalid"
    tokens: list[str] = []
    for name, value in parameters:
        if name.casefold() in RESERVED_QUERY_PARAMETERS:
            return None, "Reusable URL credentials are forbidden"
        if name == config.connect_token_query_parameter:
            tokens.append(value)
    if len(tokens) > 1 or (tokens and not tokens[0]):
        return None, "WebSocket connect token is invalid"
    return (tokens[0] if tokens else None), None


def _extract_header_values(
    headers: Sequence[tuple[bytes, bytes]] | Sequence[tuple[str, str]] | Mapping[str, str],
) -> tuple[list[bytes | str], list[str]]:
    origin_values: list[bytes | str] = []
    subprotocols: list[str] = []
    items: Iterable[tuple[bytes | str, bytes | str]] = headers.items() if isinstance(headers, Mapping) else headers
    for raw_name, raw_value in items:
        name = raw_name.decode("latin-1").lower() if isinstance(raw_name, bytes) else raw_name.lower()
        if name == "origin":
            origin_values.append(raw_value)
        elif name == "sec-websocket-protocol":
            decoded = raw_value.decode("latin-1") if isinstance(raw_value, bytes) else raw_value
            for item in decoded.split(","):
                stripped = item.strip()
                if stripped:
                    subprotocols.append(stripped)
    return origin_values, subprotocols


def _validate_handshake_origin(
    origin_values: Sequence[bytes | str],
    *,
    config: WebSocketSecurityConfig,
) -> str | None:
    if len(origin_values) != 1:
        return None
    raw = origin_values[0]
    if isinstance(raw, bytes):
        try:
            origin = raw.decode("ascii")
        except UnicodeDecodeError:
            return None
    else:
        if not raw.isascii():
            return None
        origin = raw
    if origin not in config.all_allowed_origins:
        return None
    return origin


def _extract_subprotocol_connect_token(
    subprotocols: Sequence[str],
    *,
    config: WebSocketSecurityConfig,
) -> tuple[str | None, str | None]:
    prefixed = f"{config.connect_token_query_parameter}."
    matched: list[str] = []
    for item in subprotocols:
        if item.startswith(f"{_TOKEN_PREFIX}."):
            matched.append(item)
        elif item.startswith(prefixed):
            candidate = item.removeprefix(prefixed)
            if candidate.startswith(f"{_TOKEN_PREFIX}."):
                matched.append(candidate)
    if len(matched) > 1:
        return None, "Multiple WebSocket connect tokens offered in Sec-WebSocket-Protocol"
    return (matched[0] if matched else None), None
