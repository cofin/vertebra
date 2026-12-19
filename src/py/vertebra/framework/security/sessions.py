"""First-party authenticated session records, binding cookies, session stores, and SessionAuthMechanism."""

import asyncio
import base64
import hashlib
import hmac
import inspect
import logging
import math
import secrets
import threading
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, MutableMapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast, runtime_checkable

import msgspec

from vertebra.framework.security.events import SecurityEvent, SecurityEventSink, emit_security_event
from vertebra.framework.security.policy import (
    Authenticated,
    AuthenticationMechanism,
    InvalidCredentials,
    VerificationUnavailable,
)
from vertebra.framework.security.principal import (
    AssuranceTrait,
    AuthenticationEvidence,
    NoCredentials,
    Principal,
)
from vertebra.framework.security.surface import _find_cookie
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response
    from vertebra.framework.security.revocation import SecurityEpochStore
    from vertebra.framework.stores import AtomicKeyValueStoreProtocol, KeyValueStoreProtocol, TableBackedStoreProtocol

__all__ = (
    "AuthSession",
    "KVSessionStore",
    "MemorySessionStore",
    "SQLSpecSessionStore",
    "SessionAuthMechanism",
    "SessionAuthentication",
    "SessionBindingConfig",
    "SessionStore",
)

type SessionSameSite = Literal["lax", "strict", "none"]

SESSION_AUTH_KEY: Final[str] = "_vertebra_security"
SET_COOKIES_STATE_KEY: Final[str] = "_vertebra_security_set_cookies"


class SessionBindingConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Independent proof-of-possession cookie configuration paired with server-side auth sessions."""

    pepper: bytes
    cookie_name: str = "__Host-vtb-session-binding"
    secure: bool = True
    same_site: SessionSameSite = "lax"
    path: str = "/"
    domain: str | None = None
    max_age: int = 14 * 24 * 3600
    touch_interval: timedelta = timedelta(minutes=5)
    preserve_session_keys: tuple[str, ...] = ()
    allow_insecure: bool = False

    def __post_init__(self) -> None:
        """Validate binding pepper, cookie prefix/transport invariants, lifetime, and preserved keys."""
        raw_pepper: object = self.pepper
        if type(raw_pepper) is not bytes or len(self.pepper) < _MIN_PEPPER_BYTES:
            msg = f"SessionBindingConfig.pepper must be bytes of at least {_MIN_PEPPER_BYTES} bytes"
            raise ImproperConfigurationError(msg)

        raw_secure: object = self.secure
        raw_allow_insecure: object = self.allow_insecure
        if type(raw_secure) is not bool:
            msg = "SessionBindingConfig.secure must be a boolean"
            raise ImproperConfigurationError(msg)
        if type(raw_allow_insecure) is not bool:
            msg = "SessionBindingConfig.allow_insecure must be a boolean"
            raise ImproperConfigurationError(msg)
        if self.secure and self.allow_insecure:
            msg = "SessionBindingConfig cannot set both secure=True and allow_insecure=True"
            raise ImproperConfigurationError(msg)
        if not self.secure and not self.allow_insecure:
            msg = "SessionBindingConfig requires allow_insecure=True when secure=False"
            raise ImproperConfigurationError(msg)

        if self.same_site not in ("lax", "strict", "none"):
            msg = f"Unsupported SessionBindingConfig.same_site value: {self.same_site!r}"
            raise ImproperConfigurationError(msg)
        if self.same_site == "none" and not self.secure:
            msg = "SessionBindingConfig requires secure=True when same_site='none'"
            raise ImproperConfigurationError(msg)

        if not _is_strict_text(self.cookie_name) or any(ch in _COOKIE_NAME_FORBIDDEN for ch in self.cookie_name):
            msg = "SessionBindingConfig.cookie_name must be a valid HTTP cookie token"
            raise ImproperConfigurationError(msg)

        if (
            not _is_strict_text(self.path)
            or not self.path.startswith("/")
            or any(ch in _COOKIE_ATTR_FORBIDDEN for ch in self.path)
        ):
            msg = "SessionBindingConfig.path must be an absolute path without whitespace, ';', or control chars"
            raise ImproperConfigurationError(msg)

        if self.domain is not None and (
            not _is_strict_text(self.domain) or any(ch in _COOKIE_NAME_FORBIDDEN for ch in self.domain)
        ):
            msg = "SessionBindingConfig.domain must be strict printable text without whitespace or ';'"
            raise ImproperConfigurationError(msg)

        if self.cookie_name.startswith("__Host-") and (not self.secure or self.path != "/" or self.domain is not None):
            msg = f"Cookie {self.cookie_name!r} uses '__Host-' and requires secure=True, path='/', and domain=None"
            raise ImproperConfigurationError(msg)
        if self.cookie_name.startswith("__Secure-") and not self.secure:
            msg = f"Cookie {self.cookie_name!r} uses '__Secure-' and requires secure=True"
            raise ImproperConfigurationError(msg)

        raw_max_age: object = self.max_age
        if type(raw_max_age) is not int or self.max_age < 1:
            msg = "SessionBindingConfig.max_age must be a positive integer"
            raise ImproperConfigurationError(msg)
        if self.touch_interval <= timedelta(0) or self.touch_interval > timedelta(seconds=self.max_age):
            msg = "SessionBindingConfig.touch_interval must be positive and at most max_age"
            raise ImproperConfigurationError(msg)

        raw_preserved: Any = self.preserve_session_keys
        if not isinstance(raw_preserved, tuple):
            raw_preserved = tuple(raw_preserved)
            msgspec.structs.force_setattr(self, "preserve_session_keys", raw_preserved)
        if (
            len(frozenset(raw_preserved)) != len(raw_preserved)
            or SESSION_AUTH_KEY in raw_preserved
            or any(not isinstance(key, str) or not _is_strict_text(key) for key in raw_preserved)
        ):
            msg = "SessionBindingConfig.preserve_session_keys must contain unique non-security strings"
            raise ImproperConfigurationError(msg)

    def mint_binding(
        self,
        *,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
    ) -> tuple[str, str, bytes]:
        """Generate a fresh ``(binding_id, raw_cookie_token, hmac_digest)`` triple."""
        binding_id = _BINDING_PREFIX + _urlsafe_segment(entropy(_BINDING_ID_BYTES))
        secret_part = _urlsafe_segment(entropy(_BINDING_SECRET_BYTES))
        token = f"{binding_id}.{secret_part}"
        digest = self.compute_digest(binding_id, secret_part)
        return binding_id, token, digest

    def compute_digest(self, binding_id: str, secret_part: str) -> bytes:
        """Compute the domain-separated HMAC-SHA256 digest for ``binding_id`` and ``secret_part``."""
        payload = _SESSION_BINDING_DOMAIN + f"{binding_id}.{secret_part}".encode("ascii")
        return hmac.digest(self.pepper, payload, hashlib.sha256)

    def verify_token(self, raw_token: str | None, *, expected_binding_id: str, expected_digest: bytes) -> bool:
        """Verify ``raw_token`` in constant time against ``expected_binding_id`` and ``expected_digest``."""
        if not raw_token or not raw_token.isascii():
            return False
        binding_id, sep, secret_part = raw_token.partition(".")
        if not sep or not binding_id or not secret_part or "." in secret_part:
            return False
        if not hmac.compare_digest(binding_id, expected_binding_id):
            return False
        computed = self.compute_digest(binding_id, secret_part)
        return hmac.compare_digest(computed, expected_digest)

    def build_cookie_header(self, token: str) -> str:
        """Build the active HttpOnly ``Set-Cookie`` header value carrying ``token``."""
        parts: list[str] = [
            f"{self.cookie_name}={token}",
            f"Path={self.path}",
            f"Max-Age={self.max_age}",
        ]
        if self.domain is not None:
            parts.append(f"Domain={self.domain}")
        if self.secure:
            parts.append("Secure")
        parts.append("HttpOnly")
        parts.append(f"SameSite={_SAMESITE_WIRE[self.same_site]}")
        return "; ".join(parts)

    def build_expired_cookie_header(self) -> str:
        """Build the ``Set-Cookie`` header value expiring and clearing the binding cookie."""
        parts: list[str] = [
            f"{self.cookie_name}=",
            f"Path={self.path}",
            "Max-Age=0",
            f"Expires={_EXPIRED_COOKIE_DATE}",
        ]
        if self.domain is not None:
            parts.append(f"Domain={self.domain}")
        if self.secure:
            parts.append("Secure")
        parts.append("HttpOnly")
        parts.append(f"SameSite={_SAMESITE_WIRE[self.same_site]}")
        return "; ".join(parts)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the HMAC pepper."""
        return (
            f"SessionBindingConfig(cookie_name={self.cookie_name!r}, secure={self.secure!r}, "
            f"same_site={self.same_site!r}, max_age={self.max_age!r}, pepper=<redacted>)"
        )


class SessionAuthentication(msgspec.Struct, frozen=True, kw_only=True):
    """Authentication metadata stored inside the per-request server-side session mapping."""

    session_id: str
    account_id: str
    security_epoch: int
    authenticated_at: datetime
    expires_at: datetime
    binding_id: str | None = None
    assurance_expires_at: datetime | None = None
    methods: frozenset[str] = msgspec.field(default_factory=lambda: frozenset({"password"}))
    traits: frozenset[str] = msgspec.field(default_factory=frozenset)
    amr: tuple[str, ...] = ("pwd",)

    def __post_init__(self) -> None:
        """Validate identifiers, epoch, timestamps, and immutable assurance fields."""
        if not _is_strict_text(self.session_id) or not _is_strict_text(self.account_id):
            msg = "SessionAuthentication.session_id and account_id must be non-empty strict text"
            raise ValueError(msg)
        if not _valid_security_epoch(self.security_epoch):
            msg = "SessionAuthentication.security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        auth_utc = _aware_utc(self.authenticated_at)
        exp_utc = _aware_utc(self.expires_at)
        if exp_utc <= auth_utc:
            msg = "SessionAuthentication.expires_at must be after authenticated_at"
            raise ValueError(msg)
        assurance_utc = _aware_utc(self.assurance_expires_at) if self.assurance_expires_at is not None else None
        if assurance_utc is not None and assurance_utc <= auth_utc:
            msg = "SessionAuthentication.assurance_expires_at must be after authenticated_at"
            raise ValueError(msg)
        if self.binding_id is not None and not _is_strict_text(self.binding_id):
            msg = "SessionAuthentication.binding_id must be non-empty strict text when set"
            raise ValueError(msg)
        msgspec.structs.force_setattr(self, "authenticated_at", auth_utc)
        msgspec.structs.force_setattr(self, "expires_at", exp_utc)
        msgspec.structs.force_setattr(self, "assurance_expires_at", assurance_utc)
        raw_methods: Any = self.methods
        if not isinstance(raw_methods, frozenset):
            msgspec.structs.force_setattr(self, "methods", frozenset(str(m) for m in raw_methods if str(m)))
        raw_traits: Any = self.traits
        if not isinstance(raw_traits, frozenset):
            msgspec.structs.force_setattr(self, "traits", frozenset(str(t) for t in raw_traits if str(t)))
        raw_amr: Any = self.amr
        if not isinstance(raw_amr, tuple):
            msgspec.structs.force_setattr(self, "amr", tuple(str(a) for a in raw_amr if str(a)))

    def to_payload(self) -> dict[str, Any]:
        """Serialize into a JSON-safe dictionary suitable for storage inside ``Session``."""
        return {
            "version": 1,
            "session_id": self.session_id,
            "account_id": self.account_id,
            "security_epoch": self.security_epoch,
            "authenticated_at": self.authenticated_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
            "binding_id": self.binding_id,
            "assurance_expires_at": (
                self.assurance_expires_at.isoformat() if self.assurance_expires_at is not None else None
            ),
            "methods": sorted(self.methods),
            "traits": sorted(self.traits),
            "amr": list(self.amr),
        }

    @classmethod
    def from_payload(cls, payload: Any) -> "SessionAuthentication | None":
        """Parse a ``SessionAuthentication`` from stored session mapping data, returning None if malformed."""
        if not isinstance(payload, Mapping) or payload.get("version") != 1:
            return None
        try:
            raw_auth = payload.get("authenticated_at")
            raw_exp = payload.get("expires_at")
            if not isinstance(raw_auth, str) or not isinstance(raw_exp, str):
                return None
            raw_assurance = payload.get("assurance_expires_at")
            assurance_dt = datetime.fromisoformat(raw_assurance) if isinstance(raw_assurance, str) else None
            raw_methods = payload.get("methods")
            raw_traits = payload.get("traits")
            raw_amr = payload.get("amr")
            return cls(
                session_id=str(payload["session_id"]),
                account_id=str(payload["account_id"]),
                security_epoch=payload["security_epoch"],
                authenticated_at=datetime.fromisoformat(raw_auth),
                expires_at=datetime.fromisoformat(raw_exp),
                binding_id=payload.get("binding_id"),
                assurance_expires_at=assurance_dt,
                methods=frozenset(raw_methods)
                if isinstance(raw_methods, (list, tuple, set, frozenset))
                else frozenset(),
                traits=frozenset(raw_traits) if isinstance(raw_traits, (list, tuple, set, frozenset)) else frozenset(),
                amr=tuple(raw_amr) if isinstance(raw_amr, (list, tuple)) else (),
            )
        except (KeyError, TypeError, ValueError):
            return None


class AuthSession(msgspec.Struct, frozen=True, kw_only=True):
    """Authoritative server-side authenticated session record persisted in a ``SessionStore``."""

    session_id: str
    account_id: str
    security_epoch: int
    created_at: datetime
    authenticated_at: datetime
    last_seen_at: datetime
    expires_at: datetime
    binding_id: str | None = None
    binding_digest: bytes | None = None
    display_metadata: Mapping[str, str] = msgspec.field(default_factory=FrozenDict)
    methods: frozenset[str] = msgspec.field(default_factory=frozenset)
    traits: frozenset[str] = msgspec.field(default_factory=frozenset)
    amr: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate identifiers, epoch, UTC timestamps, optional binding digest, and metadata."""
        if not _is_strict_text(self.session_id) or not _is_strict_text(self.account_id):
            msg = "AuthSession.session_id and account_id must be non-empty strict text"
            raise ValueError(msg)
        if not _valid_security_epoch(self.security_epoch):
            msg = "AuthSession.security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        created_utc = _aware_utc(self.created_at)
        auth_utc = _aware_utc(self.authenticated_at)
        last_seen_utc = _aware_utc(self.last_seen_at)
        exp_utc = _aware_utc(self.expires_at)
        if not (created_utc <= last_seen_utc < exp_utc) or auth_utc > exp_utc:
            msg = "AuthSession timestamps violate created_at <= last_seen_at < expires_at"
            raise ValueError(msg)
        if (self.binding_id is None) != (self.binding_digest is None):
            msg = "AuthSession.binding_id and binding_digest must either both be set or both be None"
            raise ValueError(msg)
        if self.binding_digest is not None and (
            type(self.binding_digest) is not bytes or len(self.binding_digest) != _SHA256_DIGEST_BYTES
        ):
            msg = f"AuthSession.binding_digest must be {_SHA256_DIGEST_BYTES}-byte bytes"
            raise ValueError(msg)
        msgspec.structs.force_setattr(self, "created_at", created_utc)
        msgspec.structs.force_setattr(self, "authenticated_at", auth_utc)
        msgspec.structs.force_setattr(self, "last_seen_at", last_seen_utc)
        msgspec.structs.force_setattr(self, "expires_at", exp_utc)
        msgspec.structs.force_setattr(self, "display_metadata", _freeze_display_metadata(self.display_metadata))
        raw_methods: Any = self.methods
        if not isinstance(raw_methods, frozenset):
            msgspec.structs.force_setattr(self, "methods", frozenset(str(m) for m in raw_methods if str(m)))
        raw_traits: Any = self.traits
        if not isinstance(raw_traits, frozenset):
            msgspec.structs.force_setattr(self, "traits", frozenset(str(t) for t in raw_traits if str(t)))
        raw_amr: Any = self.amr
        if not isinstance(raw_amr, tuple):
            msgspec.structs.force_setattr(self, "amr", tuple(str(a) for a in raw_amr if str(a)))

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``binding_digest`` bytes."""
        return (
            f"AuthSession(session_id={self.session_id!r}, account_id={self.account_id!r}, "
            f"security_epoch={self.security_epoch!r}, expires_at={self.expires_at!r}, "
            f"binding_id={self.binding_id!r}, binding_digest=<redacted>)"
        )


@runtime_checkable
class SessionStore(Protocol):
    """Protocol for atomic authenticated-session persistence, inventory, and revocation."""

    async def create(self, session: AuthSession) -> AuthSession:
        """Persist a newly created ``AuthSession`` record."""
        ...

    async def get(self, session_id: str) -> AuthSession | None:
        """Load one active unexpired ``AuthSession``, or None if absent, expired, or revoked."""
        ...

    async def list_for_account(self, account_id: str) -> Sequence[AuthSession]:
        """List all active unexpired ``AuthSession`` records owned by ``account_id``."""
        ...

    async def touch(self, session_id: str, *, now: datetime) -> AuthSession | None:
        """Update ``last_seen_at`` for an active session and return the updated record or None."""
        ...

    async def revoke(self, session_id: str, *, account_id: str | None = None) -> bool:
        """Revoke one session, optionally enforcing ownership by ``account_id``."""
        ...

    async def revoke_all_for_account(self, account_id: str) -> int:
        """Revoke every active session owned by ``account_id`` and return the count revoked."""
        ...

    async def revoke_others(self, account_id: str, current_session_id: str) -> int:
        """Revoke every active session for ``account_id`` except ``current_session_id``."""
        ...

    async def rebind(self, prior_session_id: str, replacement: AuthSession) -> AuthSession | None:
        """Atomically revoke ``prior_session_id`` and persist ``replacement``, returning None if prior was absent."""
        ...


class MemorySessionStore:
    """Thread-safe in-memory ``SessionStore`` with UTC expiry pruning and atomic rebind."""

    __slots__ = ("_by_account", "_clock", "_lock", "_sessions")

    def __init__(self, *, clock: Callable[[], datetime] | None = None) -> None:
        """Initialize an empty in-memory session store with an optional UTC clock."""
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._sessions: dict[str, AuthSession] = {}
        self._by_account: dict[str, set[str]] = {}
        self._lock = threading.Lock()

    async def create(self, session: AuthSession) -> AuthSession:
        """Persist ``session``, rejecting duplicate session identifiers."""
        now = _aware_utc(self._clock())
        with self._lock:
            self._prune_locked(now)
            if session.session_id in self._sessions:
                msg = f"AuthSession {session.session_id!r} already exists"
                raise ValueError(msg)
            self._sessions[session.session_id] = session
            self._by_account.setdefault(session.account_id, set()).add(session.session_id)
            return session

    async def get(self, session_id: str) -> AuthSession | None:
        """Return the active unexpired session for ``session_id`` or None."""
        now = _aware_utc(self._clock())
        with self._lock:
            record = self._sessions.get(session_id)
            if record is None:
                return None
            if record.expires_at <= now:
                self._remove_locked(session_id)
                return None
            return record

    async def list_for_account(self, account_id: str) -> tuple[AuthSession, ...]:
        """Return all active unexpired sessions owned by ``account_id``."""
        now = _aware_utc(self._clock())
        with self._lock:
            self._prune_locked(now)
            session_ids = self._by_account.get(account_id)
            if not session_ids:
                return ()
            return tuple(self._sessions[sid] for sid in sorted(session_ids) if sid in self._sessions)

    async def touch(self, session_id: str, *, now: datetime) -> AuthSession | None:
        """Advance ``last_seen_at`` to ``now`` for an active unexpired session."""
        now_utc = _aware_utc(now)
        with self._lock:
            record = self._sessions.get(session_id)
            if record is None:
                return None
            if record.expires_at <= now_utc:
                self._remove_locked(session_id)
                return None
            updated = msgspec.structs.replace(record, last_seen_at=max(record.last_seen_at, now_utc))
            self._sessions[session_id] = updated
            return updated

    async def revoke(self, session_id: str, *, account_id: str | None = None) -> bool:
        """Remove ``session_id``, verifying ``account_id`` ownership when supplied."""
        with self._lock:
            record = self._sessions.get(session_id)
            if record is None:
                return False
            if account_id is not None and record.account_id != account_id:
                return False
            self._remove_locked(session_id)
            return True

    async def revoke_all_for_account(self, account_id: str) -> int:
        """Remove every session belonging to ``account_id`` and return the count removed."""
        with self._lock:
            session_ids = list(self._by_account.pop(account_id, ()))
            removed = 0
            for sid in session_ids:
                if self._sessions.pop(sid, None) is not None:
                    removed += 1
            return removed

    async def revoke_others(self, account_id: str, current_session_id: str) -> int:
        """Remove every session belonging to ``account_id`` except ``current_session_id``."""
        with self._lock:
            session_ids = self._by_account.get(account_id)
            if not session_ids:
                return 0
            to_remove = [sid for sid in session_ids if sid != current_session_id]
            removed = 0
            for sid in to_remove:
                session_ids.discard(sid)
                if self._sessions.pop(sid, None) is not None:
                    removed += 1
            if not session_ids:
                self._by_account.pop(account_id, None)
            return removed

    async def rebind(self, prior_session_id: str, replacement: AuthSession) -> AuthSession | None:
        """Atomically replace ``prior_session_id`` with ``replacement`` under the store lock."""
        now = _aware_utc(self._clock())
        with self._lock:
            self._prune_locked(now)
            prior = self._sessions.get(prior_session_id)
            if prior is None:
                return None
            if replacement.session_id in self._sessions and replacement.session_id != prior_session_id:
                msg = f"AuthSession {replacement.session_id!r} already exists"
                raise ValueError(msg)
            self._remove_locked(prior_session_id)
            self._sessions[replacement.session_id] = replacement
            self._by_account.setdefault(replacement.account_id, set()).add(replacement.session_id)
            return replacement

    def _remove_locked(self, session_id: str) -> None:
        record = self._sessions.pop(session_id, None)
        if record is not None:
            account_set = self._by_account.get(record.account_id)
            if account_set is not None:
                account_set.discard(session_id)
                if not account_set:
                    self._by_account.pop(record.account_id, None)

    def _prune_locked(self, now: datetime) -> None:
        expired = [sid for sid, rec in self._sessions.items() if rec.expires_at <= now]
        for sid in expired:
            self._remove_locked(sid)


class KVSessionStore:
    """``SessionStore`` implementation persisted over any ``KeyValueStoreProtocol``."""

    __slots__ = (
        "_account_locks",
        "_account_locks_guard",
        "_clock",
        "_key_prefix",
        "_lease_backoff_base",
        "_lease_backoff_max",
        "_lease_max_attempts",
        "_lease_ttl_seconds",
        "_store",
    )

    def __init__(
        self,
        store: "KeyValueStoreProtocol",
        *,
        key_prefix: str = "vertebra:auth_session",
        clock: Callable[[], datetime] | None = None,
        lease_ttl_seconds: int = 5,
        lease_max_attempts: int = 40,
        lease_backoff_base: float = 0.002,
        lease_backoff_max: float = 0.05,
    ) -> None:
        """Wrap ``store`` as an ``AuthSession`` store with atomic per-account index locking."""
        if not _is_strict_text(key_prefix):
            msg = "KVSessionStore.key_prefix must be non-empty without control characters"
            raise ImproperConfigurationError(msg)
        if type(lease_ttl_seconds) is not int or lease_ttl_seconds < 1:
            msg = "KVSessionStore.lease_ttl_seconds must be a positive integer"
            raise ImproperConfigurationError(msg)
        if type(lease_max_attempts) is not int or lease_max_attempts < 1:
            msg = "KVSessionStore.lease_max_attempts must be a positive integer"
            raise ImproperConfigurationError(msg)
        if (
            type(lease_backoff_base) not in (int, float)
            or not math.isfinite(lease_backoff_base)
            or lease_backoff_base < 0
        ):
            msg = "KVSessionStore.lease_backoff_base must be a non-negative finite number"
            raise ImproperConfigurationError(msg)
        if (
            type(lease_backoff_max) not in (int, float)
            or not math.isfinite(lease_backoff_max)
            or lease_backoff_max < lease_backoff_base
        ):
            msg = "KVSessionStore.lease_backoff_max must be finite and >= lease_backoff_base"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._key_prefix = key_prefix.strip(":")
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._lease_ttl_seconds = lease_ttl_seconds
        self._lease_max_attempts = lease_max_attempts
        self._lease_backoff_base = float(lease_backoff_base)
        self._lease_backoff_max = float(lease_backoff_max)
        self._account_locks: dict[tuple[int, str], _AccountLockEntry] = {}
        self._account_locks_guard = threading.Lock()

    @property
    def store(self) -> "KeyValueStoreProtocol":
        """Underlying key-value store backing session persistence."""
        return self._store

    async def create(self, session: AuthSession) -> AuthSession:
        """Persist ``session`` and index it under its owning ``account_id``."""
        if self._remaining_ttl(session.expires_at) <= 0:
            return session
        async with self._account_mutation_lock(session.account_id):
            ttl = self._remaining_ttl(session.expires_at)
            if ttl <= 0:
                return session
            await self._store.set(self._session_key(session.session_id), _encode_auth_session(session), expires_in=ttl)
            await self._add_to_account_index(session.account_id, session.session_id, session.expires_at)
        return session

    async def get(self, session_id: str) -> AuthSession | None:
        """Load and validate an active unexpired ``AuthSession`` from the key-value store."""
        raw = await self._store.get(self._session_key(session_id))
        if raw is None:
            return None
        record = _decode_auth_session(raw)
        if record is None or record.expires_at <= _aware_utc(self._clock()):
            await self._store.delete(self._session_key(session_id))
            return None
        return record

    async def list_for_account(self, account_id: str) -> tuple[AuthSession, ...]:
        """List active unexpired sessions for ``account_id`` without a write lease unless pruning stale entries."""
        has_stale = False
        async with self._acquire_local_account_lock(account_id):
            indexed = await self._load_account_index(account_id)
            if not indexed:
                return ()
            active: list[AuthSession] = []
            for sid in indexed:
                record = await self.get(sid)
                if record is not None and record.account_id == account_id:
                    active.append(record)
                else:
                    has_stale = True
        if has_stale:
            async with self._account_mutation_lock(account_id):
                current_indexed = await self._load_account_index(account_id)
                if current_indexed:
                    kept: dict[str, float] = {}
                    for sid in current_indexed:
                        record = await self.get(sid)
                        if record is not None and record.account_id == account_id:
                            kept[sid] = record.expires_at.timestamp()
                    if kept != current_indexed:
                        await self._save_account_index(account_id, kept)
        return tuple(active)

    async def touch(self, session_id: str, *, now: datetime) -> AuthSession | None:
        """Update ``last_seen_at`` for an active session in the backing store."""
        now_utc = _aware_utc(now)
        record = await self.get(session_id)
        if record is None or record.expires_at <= now_utc:
            return None
        updated = msgspec.structs.replace(record, last_seen_at=max(record.last_seen_at, now_utc))
        ttl = self._remaining_ttl(updated.expires_at, now=now_utc)
        if ttl <= 0:
            await self._store.delete(self._session_key(session_id))
            return None
        await self._store.set(self._session_key(session_id), _encode_auth_session(updated), expires_in=ttl)
        return updated

    async def revoke(self, session_id: str, *, account_id: str | None = None) -> bool:
        """Revoke one session if present and matching ``account_id`` when provided."""
        while True:
            record = await self.get(session_id)
            if record is None:
                return False
            if account_id is not None and record.account_id != account_id:
                return False
            async with self._account_mutation_lock(record.account_id):
                current = await self.get(session_id)
                if current is None:
                    await self._remove_from_account_index(record.account_id, session_id)
                    return False
                if current.account_id != record.account_id:
                    if account_id is not None and current.account_id != account_id:
                        return False
                    continue
                await self._store.delete(self._session_key(session_id))
                await self._remove_from_account_index(current.account_id, session_id)
                return True

    async def revoke_all_for_account(self, account_id: str) -> int:
        """Revoke every active session owned by ``account_id``."""
        async with self._account_mutation_lock(account_id):
            indexed = await self._load_account_index(account_id)
            revoked = 0
            for sid in indexed:
                if await self._store.exists(self._session_key(sid)):
                    revoked += 1
                await self._store.delete(self._session_key(sid))
            await self._store.delete(self._account_key(account_id))
            return revoked

    async def revoke_others(self, account_id: str, current_session_id: str) -> int:
        """Revoke every active session for ``account_id`` except ``current_session_id``."""
        async with self._account_mutation_lock(account_id):
            indexed = await self._load_account_index(account_id)
            revoked = 0
            kept: dict[str, float] = {}
            for sid, exp_ts in indexed.items():
                if sid == current_session_id:
                    kept[sid] = exp_ts
                    continue
                if await self._store.exists(self._session_key(sid)):
                    revoked += 1
                await self._store.delete(self._session_key(sid))
            await self._save_account_index(account_id, kept)
            return revoked

    async def rebind(self, prior_session_id: str, replacement: AuthSession) -> AuthSession | None:
        """Revoke ``prior_session_id`` and persist ``replacement``, returning None if prior was absent."""
        while True:
            prior = await self.get(prior_session_id)
            if prior is None:
                return None
            async with self._account_mutation_lock(prior.account_id, replacement.account_id):
                current_prior = await self.get(prior_session_id)
                if current_prior is None:
                    await self._remove_from_account_index(prior.account_id, prior_session_id)
                    return None
                if current_prior.account_id != prior.account_id:
                    continue
                ttl = self._remaining_ttl(replacement.expires_at)
                if ttl > 0:
                    await self._store.set(
                        self._session_key(replacement.session_id),
                        _encode_auth_session(replacement),
                        expires_in=ttl,
                    )
                    await self._add_to_account_index(
                        replacement.account_id,
                        replacement.session_id,
                        replacement.expires_at,
                    )
                if prior_session_id != replacement.session_id:
                    await self._store.delete(self._session_key(prior_session_id))
                    await self._remove_from_account_index(current_prior.account_id, prior_session_id)
                elif current_prior.account_id != replacement.account_id:
                    await self._remove_from_account_index(current_prior.account_id, prior_session_id)
                return replacement

    def _session_key(self, session_id: str) -> str:
        digest = hashlib.sha256(session_id.encode("utf-8")).hexdigest()
        return f"{self._key_prefix}:s:{digest}"

    def _account_key(self, account_id: str) -> str:
        digest = hashlib.sha256(account_id.encode("utf-8")).hexdigest()
        return f"{self._key_prefix}:a:{digest}"

    def _account_lease_key(self, account_id: str) -> str:
        digest = hashlib.sha256(account_id.encode("utf-8")).hexdigest()
        return f"{self._key_prefix}:al:{digest}"

    def _remaining_ttl(self, expires_at: datetime, *, now: datetime | None = None) -> int:
        current = _aware_utc(self._clock() if now is None else now)
        remaining = (expires_at - current).total_seconds()
        if remaining <= 0:
            return 0
        return max(1, math.ceil(remaining))

    @asynccontextmanager
    async def _account_mutation_lock(self, *account_ids: str) -> AsyncIterator[None]:
        ordered_ids = sorted(set(account_ids))
        async with AsyncExitStack() as stack:
            for aid in ordered_ids:
                await stack.enter_async_context(self._acquire_local_account_lock(aid))
            if _supports_atomic_claim(self._store):
                for aid in ordered_ids:
                    await stack.enter_async_context(self._acquire_distributed_account_lease(aid))
            yield

    @asynccontextmanager
    async def _acquire_local_account_lock(self, account_id: str) -> AsyncIterator[None]:
        native_loop = asyncio.get_running_loop()
        lock_key = (id(native_loop), account_id)
        with self._account_locks_guard:
            entry = self._account_locks.get(lock_key)
            if entry is None:
                entry = _AccountLockEntry(native_loop)
                self._account_locks[lock_key] = entry
            entry.waiters += 1
        try:
            async with entry.lock:
                yield
        finally:
            with self._account_locks_guard:
                entry.waiters -= 1
                if entry.waiters == 0 and self._account_locks.get(lock_key) is entry:
                    self._account_locks.pop(lock_key, None)

    @asynccontextmanager
    async def _acquire_distributed_account_lease(self, account_id: str) -> AsyncIterator[None]:
        """Acquire a short-lived distributed account lease and release via CAS when supported.

        Uses ``delete_if_equal``, ``delete_if_match``, or ``cas`` when implemented by the
        backing store; otherwise falls back to token verification followed by ``delete``.
        """
        if not _supports_atomic_claim(self._store):
            yield
            return
        atomic_store = cast("AtomicKeyValueStoreProtocol", self._store)
        lease_key = self._account_lease_key(account_id)
        token = secrets.token_hex(16).encode("ascii")
        claimed = False
        delay = self._lease_backoff_base
        for attempt in range(self._lease_max_attempts):
            claimed = await atomic_store.set_if_absent(
                lease_key,
                token,
                expires_in=self._lease_ttl_seconds,
            )
            if claimed:
                break
            if attempt + 1 < self._lease_max_attempts:
                if delay > 0:
                    await asyncio.sleep(delay)
                    delay = min(self._lease_backoff_max, delay * 2.0)
                else:
                    await asyncio.sleep(0)
        if not claimed:
            msg = f"Timed out acquiring account session index lease for {account_id!r}"
            raise RuntimeError(msg)

        async def _release_lease() -> None:
            if isinstance(self._store, _CompareAndDeleteStoreProtocol):
                await self._store.delete_if_equal(lease_key, token)
            elif isinstance(self._store, _CompareAndDeleteMatchStoreProtocol):
                await self._store.delete_if_match(lease_key, token)
            elif isinstance(self._store, _CompareAndSwapStoreProtocol):
                await self._store.cas(lease_key, token, None)
            elif await self._store.get(lease_key) == token:
                await self._store.delete(lease_key)

        try:
            yield
        finally:
            await shield_cleanup(_release_lease())

    async def _load_account_index(self, account_id: str) -> dict[str, float]:
        raw = await self._store.get(self._account_key(account_id))
        if raw is None:
            return {}
        try:
            decoded = decode_json(raw)
        except (msgspec.DecodeError, ValueError):
            return {}
        entries: dict[str, float] = {}
        if isinstance(decoded, Mapping):
            for sid, exp in decoded.items():
                if (
                    isinstance(sid, str)
                    and sid
                    and isinstance(exp, (int, float))
                    and not isinstance(exp, bool)
                    and math.isfinite(exp)
                ):
                    entries[sid] = float(exp)
            return entries
        if isinstance(decoded, list):
            for item in decoded:
                if isinstance(item, str) and item:
                    record = await self.get(item)
                    if record is not None and record.account_id == account_id:
                        entries[item] = record.expires_at.timestamp()
                elif (
                    isinstance(item, list)
                    and len(item) == 2
                    and isinstance(item[0], str)
                    and item[0]
                    and isinstance(item[1], (int, float))
                    and not isinstance(item[1], bool)
                    and math.isfinite(item[1])
                ):
                    entries[item[0]] = float(item[1])
        return entries

    async def _save_account_index(self, account_id: str, entries: Mapping[str, float]) -> None:
        now_ts = _aware_utc(self._clock()).timestamp()
        unexpired = {sid: exp_ts for sid, exp_ts in entries.items() if exp_ts > now_ts}
        if not unexpired:
            await self._store.delete(self._account_key(account_id))
            return
        max_expires_at = max(unexpired.values())
        index_ttl = max(1, math.ceil(max_expires_at - now_ts))
        await self._store.set(
            self._account_key(account_id),
            encode_json_bytes(unexpired),
            expires_in=index_ttl,
        )

    async def _add_to_account_index(self, account_id: str, session_id: str, expires_at: datetime) -> None:
        existing = await self._load_account_index(account_id)
        existing[session_id] = expires_at.timestamp()
        await self._save_account_index(account_id, existing)

    async def _remove_from_account_index(self, account_id: str, session_id: str) -> None:
        existing = await self._load_account_index(account_id)
        if session_id in existing:
            del existing[session_id]
            await self._save_account_index(account_id, existing)


class SQLSpecSessionStore(KVSessionStore):
    """``SessionStore`` backed by a SQLSpec database table via lazy ``SQLSpecStore`` resolution."""

    __slots__ = ()
    _store: "TableBackedStoreProtocol"

    def __init__(
        self,
        config: Any,
        *,
        table_name: str = "vertebra_auth_sessions",
        key_prefix: str = "vertebra:auth_session",
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize a SQLSpec-backed session store for a sync or async SQLSpec config."""
        resolve_factory = import_string("vertebra.framework.stores.resolve_store_factory")
        try:
            store_factory: Any = resolve_factory("sqlspec")
        except LookupError:
            store_factory = import_string("vertebra.extensions.sqlspec.store.SQLSpecStore")
        backing_store: TableBackedStoreProtocol = store_factory(config, table_name=table_name)
        super().__init__(backing_store, key_prefix=key_prefix, clock=clock)

    async def create_table(self) -> None:
        """Create the backing SQLSpec session table and expiry index if absent."""
        await self._store.create_table()

    async def purge_expired(self) -> int:
        """Delete expired rows from the backing SQLSpec table and return the count removed."""
        return await self._store.delete_expired()


class SessionAuthMechanism:
    """First-party session authentication mechanism with fixation-safe rotation, epoch checks, and binding cookies."""

    __slots__ = (
        "_binding",
        "_clock",
        "_entropy",
        "_epoch_store",
        "_events",
        "_max_age",
        "_name",
        "_participates_by_default",
        "_principal_resolver",
        "_session_cookie",
        "_store",
        "_touch_interval",
    )

    session_capable: Final[bool] = True
    header_credential: Final[bool] = False

    def __init__(
        self,
        store: SessionStore,
        *,
        binding: SessionBindingConfig | None = None,
        epoch_store: "SecurityEpochStore | None" = None,
        principal_resolver: "Callable[[AuthSession, Request], Awaitable[Principal[Any] | None] | Principal[Any] | None] | None" = None,
        name: str = "session",
        session_cookie: str = "__Host-session",
        max_age: int = 14 * 24 * 3600,
        touch_interval: timedelta = timedelta(minutes=5),
        participates_by_default: bool = True,
        clock: Callable[[], datetime] | None = None,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
        events: SecurityEventSink | None = None,
    ) -> None:
        """Initialize the session authentication mechanism."""
        if not _is_strict_text(name):
            msg = "SessionAuthMechanism.name must be non-empty strict text"
            raise ImproperConfigurationError(msg)
        if not _is_strict_text(session_cookie) or any(ch in _COOKIE_NAME_FORBIDDEN for ch in session_cookie):
            msg = "SessionAuthMechanism.session_cookie must be a valid HTTP cookie token"
            raise ImproperConfigurationError(msg)
        if type(max_age) is not int or max_age < 1:
            msg = "SessionAuthMechanism.max_age must be a positive integer"
            raise ImproperConfigurationError(msg)
        if touch_interval <= timedelta(0):
            msg = "SessionAuthMechanism.touch_interval must be positive"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._binding = binding
        self._epoch_store = epoch_store
        self._principal_resolver = principal_resolver
        self._name = name
        self._session_cookie = session_cookie
        self._max_age = binding.max_age if binding is not None else max_age
        self._touch_interval = binding.touch_interval if binding is not None else touch_interval
        self._participates_by_default = bool(participates_by_default)
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._entropy = entropy
        self._events = events

    @property
    def name(self) -> str:
        """Registered authentication mechanism name."""
        return self._name

    @property
    def store(self) -> SessionStore:
        """Backing ``SessionStore`` persisting authoritative session records."""
        return self._store

    @property
    def binding(self) -> SessionBindingConfig | None:
        """Optional independent proof-of-possession binding cookie configuration."""
        return self._binding

    @property
    def session_cookie_name(self) -> str:
        """Transport session cookie name associated with this session mechanism."""
        return self._session_cookie

    @property
    def cookie_name(self) -> str:
        """Transport session cookie name associated with this session mechanism."""
        return self._session_cookie

    @property
    def binding_cookie_name(self) -> str | None:
        """Proof-of-possession binding cookie name when ``SessionBindingConfig`` is configured."""
        return self._binding.cookie_name if self._binding is not None else None

    @property
    def cookie_names(self) -> tuple[str, ...]:
        """All security cookie names associated with this session mechanism."""
        if self._binding is not None and self._binding.cookie_name != self._session_cookie:
            return (self._session_cookie, self._binding.cookie_name)
        return (self._session_cookie,)

    @property
    def participates_by_default(self) -> bool:
        """Whether this mechanism participates in bare ``required()`` policies."""
        return self._participates_by_default

    def as_mechanism(self) -> AuthenticationMechanism:
        """Return an ``AuthenticationMechanism`` descriptor bound to this session authenticator."""
        scheme_cookie = self._binding.cookie_name if self._binding is not None else self._session_cookie
        scheme: dict[str, Any] = {
            "type": "apiKey",
            "in": "cookie",
            "name": scheme_cookie,
            "description": "Server-side authenticated HTTP session.",
        }
        if self._binding is not None:
            scheme["x-session-cookie"] = self._session_cookie
        return AuthenticationMechanism(
            name=self._name,
            authenticate=self.authenticate,
            session_capable=True,
            header_credential=False,
            participates_by_default=self._participates_by_default,
            security_scheme=scheme,
            security_scheme_name="SessionAuth",
            security_scheme_in="cookie",
        )

    async def authenticate(
        self,
        request: "Request",
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials | VerificationUnavailable:
        """Verify session state, optional binding cookie, backing store record, and security epoch."""
        session = _get_request_session(request)
        payload = session.get(SESSION_AUTH_KEY) if session is not None else None
        raw_binding = (
            _find_cookie(request.headers.get_all("cookie"), self._binding.cookie_name)
            if self._binding is not None
            else None
        )
        if payload is None and raw_binding is None:
            return NoCredentials()

        auth = SessionAuthentication.from_payload(payload)
        if auth is None:
            _clear_auth_key(session)
            return InvalidCredentials(code="invalid_session", detail="Malformed session payload")

        if self._binding is not None and (not raw_binding or auth.binding_id is None):
            return InvalidCredentials(code="invalid_session_binding", detail="Missing session binding cookie")

        now = _aware_utc(self._clock())
        if auth.expires_at <= now:
            _clear_auth_key(session)
            return InvalidCredentials(code="session_expired", detail="Session has expired")

        try:
            record = await self._store.get(auth.session_id)
        except Exception:
            _logger.exception("Session store lookup failed during authentication")
            return VerificationUnavailable(code="session_store_unavailable")

        if record is None or record.account_id != auth.account_id or record.expires_at <= now:
            _clear_auth_key(session)
            return InvalidCredentials(code="session_invalid", detail="Session not found or expired")

        if record.security_epoch != auth.security_epoch:
            _clear_auth_key(session)
            return InvalidCredentials(code="session_epoch_mismatch", detail="Session epoch mismatch")

        if self._epoch_store is not None:
            try:
                current_epoch = await self._epoch_store.current_epoch(auth.account_id)
            except Exception:
                _logger.exception("Security epoch store lookup failed during session authentication")
                return VerificationUnavailable(code="epoch_store_unavailable")
            if current_epoch != record.security_epoch:
                _clear_auth_key(session)
                return InvalidCredentials(code="session_epoch_revoked", detail="Session superseded by epoch bump")

        if self._binding is not None and (
            record.binding_id is None
            or record.binding_digest is None
            or auth.binding_id != record.binding_id
            or not self._binding.verify_token(
                raw_binding,
                expected_binding_id=record.binding_id,
                expected_digest=record.binding_digest,
            )
        ):
            return InvalidCredentials(code="invalid_session_binding", detail="Session binding verification failed")

        if now - record.last_seen_at >= self._touch_interval:
            try:
                touched = await self._store.touch(record.session_id, now=now)
                if touched is not None:
                    record = touched
            except Exception:
                _logger.exception("Session last_seen_at update failed")

        principal: Principal[Any] | None
        if self._principal_resolver is not None:
            try:
                resolved = self._principal_resolver(record, request)
                principal = await resolved if inspect.isawaitable(resolved) else resolved
            except Exception:
                _logger.exception("Session principal resolver failed")
                return VerificationUnavailable(code="principal_resolver_unavailable")
            if principal is None:
                _clear_auth_key(session)
                return InvalidCredentials(code="account_unavailable", detail="Account could not be resolved")
        else:
            principal = Principal(
                subject=record.account_id,
                claims={
                    "session_id": record.session_id,
                    "security_epoch": record.security_epoch,
                },
            )

        assurance_traits = _filter_assurance_traits(auth.traits)
        effective_expiry = (
            min(auth.assurance_expires_at, auth.expires_at)
            if auth.assurance_expires_at is not None
            else auth.expires_at
        )
        evidence = AuthenticationEvidence(
            mechanism=self._name,
            slot="session",
            authenticated_at=auth.authenticated_at,
            expires_at=effective_expiry,
            methods=auth.methods,
            traits=assurance_traits,
            amr=auth.amr,
        )
        request.state["auth_session"] = record
        return Authenticated(principal=principal, evidence=evidence)

    async def establish(
        self,
        request: "Request",
        *,
        account_id: str,
        security_epoch: int | None = None,
        methods: Iterable[str] = ("password",),
        traits: Iterable[str] = (),
        amr: tuple[str, ...] = ("pwd",),
        display_metadata: Mapping[str, str] | None = None,
        response: "Response | None" = None,
    ) -> tuple[AuthSession, str | None]:
        """Establish or rebind an authenticated session, rotating the transport session ID to prevent fixation."""
        session = _require_request_session(request)
        now = _aware_utc(self._clock())
        epoch = (
            security_epoch
            if security_epoch is not None
            else (await self._epoch_store.current_epoch(account_id) if self._epoch_store is not None else 0)
        )
        prior_auth = SessionAuthentication.from_payload(session.get(SESSION_AUTH_KEY))

        new_session_id = _urlsafe_segment(self._entropy(_SESSION_ID_BYTES))
        binding_id: str | None = None
        binding_digest: bytes | None = None
        binding_header: str | None = None
        if self._binding is not None:
            binding_id, binding_token, binding_digest = self._binding.mint_binding(entropy=self._entropy)
            binding_header = self._binding.build_cookie_header(binding_token)

        expires_at = now + timedelta(seconds=self._max_age)
        method_set = frozenset(methods)
        trait_set = frozenset(traits)
        record = AuthSession(
            session_id=new_session_id,
            account_id=account_id,
            security_epoch=epoch,
            created_at=now,
            authenticated_at=now,
            last_seen_at=now,
            expires_at=expires_at,
            binding_id=binding_id,
            binding_digest=binding_digest,
            display_metadata=display_metadata or FrozenDict(),
            methods=method_set,
            traits=trait_set,
            amr=tuple(amr),
        )
        if prior_auth is not None:
            rebound = await self._store.rebind(prior_auth.session_id, record)
            if rebound is None:
                record = await self._store.create(record)
            else:
                record = rebound
        else:
            record = await self._store.create(record)

        self._write_session_state(session, record, binding_id=binding_id)
        request.state["auth_session"] = record
        if binding_header is not None:
            _emit_set_cookie(request, response, binding_header)

        await self._emit_event(
            operation="session.rebind" if prior_auth is not None else "session.login",
            outcome="created",
            account_id=account_id,
            session_id=record.session_id,
            now=now,
        )
        return record, binding_header

    async def rebind(
        self,
        request: "Request",
        *,
        account_id: str | None = None,
        security_epoch: int | None = None,
        methods: Iterable[str] | None = None,
        traits: Iterable[str] | None = None,
        amr: tuple[str, ...] | None = None,
        display_metadata: Mapping[str, str] | None = None,
        response: "Response | None" = None,
    ) -> tuple[AuthSession, str | None]:
        """Rotate session ID and binding cookie atomically after privilege change or credential update."""
        session = _require_request_session(request)
        prior_auth = SessionAuthentication.from_payload(session.get(SESSION_AUTH_KEY))
        resolved_account = account_id or (prior_auth.account_id if prior_auth is not None else "")
        if not resolved_account:
            msg = "SessionAuthMechanism.rebind requires an active session or explicit account_id"
            raise ValueError(msg)
        return await self.establish(
            request,
            account_id=resolved_account,
            security_epoch=security_epoch,
            methods=methods
            if methods is not None
            else (prior_auth.methods if prior_auth is not None else ("password",)),
            traits=traits if traits is not None else (prior_auth.traits if prior_auth is not None else ()),
            amr=amr if amr is not None else (prior_auth.amr if prior_auth is not None else ("pwd",)),
            display_metadata=display_metadata,
            response=response,
        )

    async def logout(
        self,
        request: "Request",
        *,
        response: "Response | None" = None,
    ) -> bool:
        """Revoke the active session in the store, clear session state, and expire any binding cookie."""
        session = _get_request_session(request)
        prior_auth = SessionAuthentication.from_payload(session.get(SESSION_AUTH_KEY)) if session is not None else None
        revoked = False
        if prior_auth is not None:
            revoked = await self._store.revoke(prior_auth.session_id, account_id=prior_auth.account_id)
        if session is not None:
            session.clear()
        request.state.pop("auth_session", None)
        if self._binding is not None:
            _emit_set_cookie(request, response, self._binding.build_expired_cookie_header())
        if prior_auth is not None:
            await self._emit_event(
                operation="session.logout",
                outcome="revoked",
                account_id=prior_auth.account_id,
                session_id=prior_auth.session_id,
                now=_aware_utc(self._clock()),
            )
        return revoked

    def _write_session_state(
        self,
        session: MutableMapping[str, Any],
        record: AuthSession,
        *,
        binding_id: str | None,
    ) -> None:
        preserved: dict[str, Any] = {}
        if self._binding is not None and self._binding.preserve_session_keys:
            for key in self._binding.preserve_session_keys:
                if key in session:
                    preserved[key] = session[key]
        session.clear()
        for key, value in preserved.items():
            session[key] = value
        auth_state = SessionAuthentication(
            session_id=record.session_id,
            account_id=record.account_id,
            security_epoch=record.security_epoch,
            authenticated_at=record.authenticated_at,
            expires_at=record.expires_at,
            binding_id=binding_id,
            methods=record.methods,
            traits=record.traits,
            amr=record.amr,
        )
        session[SESSION_AUTH_KEY] = auth_state.to_payload()
        rotate_fn = getattr(session, "rotate_id", None)
        if callable(rotate_fn):
            rotate_fn()

    async def _emit_event(
        self,
        *,
        operation: str,
        outcome: str,
        account_id: str,
        session_id: str,
        now: datetime,
    ) -> None:
        if self._events is None:
            return
        event = SecurityEvent(
            event_id=uuid.uuid4().hex,
            occurred_at=now,
            operation=operation,
            outcome=outcome,
            account_id=account_id,
            mechanism=self._name,
            session_id=session_id,
        )
        await emit_security_event(self._events, event)


_MIN_PEPPER_BYTES: Final[int] = 32
_SHA256_DIGEST_BYTES: Final[int] = 32
_SESSION_ID_BYTES: Final[int] = 24
_BINDING_ID_BYTES: Final[int] = 16
_BINDING_SECRET_BYTES: Final[int] = 32
_BINDING_PREFIX: Final[str] = "sb_"
_SESSION_BINDING_DOMAIN: Final[bytes] = b"vertebra:session-binding\x00"
_MAX_SECURITY_EPOCH: Final[int] = 9_223_372_036_854_775_807
_MAX_DISPLAY_METADATA_ITEMS: Final[int] = 32
_MAX_DISPLAY_METADATA_BYTES: Final[int] = 4096
_EXPIRED_COOKIE_DATE: Final[str] = "Thu, 01 Jan 1970 00:00:00 GMT"
_SAMESITE_WIRE: Final[dict[SessionSameSite, str]] = {
    "lax": "Lax",
    "strict": "Strict",
    "none": "None",
}
_COOKIE_NAME_FORBIDDEN: Final[frozenset[str]] = frozenset('()<>@,;:\\"/[]?={} \t\r\n')
_COOKIE_ATTR_FORBIDDEN: Final[frozenset[str]] = frozenset(";\r\n \t")
_logger = logging.getLogger(__name__)


class _AccountLockEntry:
    __slots__ = ("lock", "token", "waiters")

    def __init__(self, token: object) -> None:
        self.lock = asyncio.Lock()
        self.token = token
        self.waiters = 0


@runtime_checkable
class _CompareAndDeleteStoreProtocol(Protocol):
    async def delete_if_equal(self, key: str, expected: bytes) -> bool: ...


@runtime_checkable
class _CompareAndDeleteMatchStoreProtocol(Protocol):
    async def delete_if_match(self, key: str, expected: bytes) -> bool: ...


@runtime_checkable
class _CompareAndSwapStoreProtocol(Protocol):
    async def cas(self, key: str, expected: bytes, value: bytes | None) -> bool: ...


def _supports_atomic_claim(store: "KeyValueStoreProtocol") -> bool:
    if not callable(getattr(store, "set_if_absent", None)):
        return False
    current: Any = store
    while hasattr(current, "store") and hasattr(current, "namespace"):
        current = current.store
    return callable(getattr(current, "set_if_absent", None))


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Session timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _is_strict_text(value: str) -> bool:
    return bool(value) and value == value.strip() and all(ord(ch) >= 32 and ord(ch) != 127 for ch in value)


def _valid_security_epoch(value: int) -> bool:
    return type(value) is int and 0 <= value <= _MAX_SECURITY_EPOCH


def _urlsafe_segment(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _freeze_display_metadata(raw: Mapping[str, str]) -> FrozenDict[str, str]:
    if not raw:
        return FrozenDict()
    if len(raw) > _MAX_DISPLAY_METADATA_ITEMS:
        msg = f"AuthSession.display_metadata exceeds {_MAX_DISPLAY_METADATA_ITEMS} entries"
        raise ValueError(msg)
    total_bytes = 0
    cleaned: dict[str, str] = {}
    for key, val in raw.items():
        if not _is_strict_text(key):
            msg = "AuthSession.display_metadata must map strict text keys to strings"
            raise ValueError(msg)
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in val):
            msg = "AuthSession.display_metadata values cannot contain control characters"
            raise ValueError(msg)
        total_bytes += len(key.encode("utf-8")) + len(val.encode("utf-8"))
        if total_bytes > _MAX_DISPLAY_METADATA_BYTES:
            msg = f"AuthSession.display_metadata exceeds {_MAX_DISPLAY_METADATA_BYTES} bytes"
            raise ValueError(msg)
        cleaned[key] = val
    return FrozenDict(cleaned)


def _encode_auth_session(session: AuthSession) -> bytes:
    payload: dict[str, Any] = {
        "session_id": session.session_id,
        "account_id": session.account_id,
        "security_epoch": session.security_epoch,
        "created_at": session.created_at.isoformat(),
        "authenticated_at": session.authenticated_at.isoformat(),
        "last_seen_at": session.last_seen_at.isoformat(),
        "expires_at": session.expires_at.isoformat(),
        "binding_id": session.binding_id,
        "binding_digest": (
            base64.b64encode(session.binding_digest).decode("ascii") if session.binding_digest is not None else None
        ),
        "display_metadata": dict(session.display_metadata),
        "methods": sorted(session.methods),
        "traits": sorted(session.traits),
        "amr": list(session.amr),
    }
    return encode_json_bytes(payload)


def _decode_auth_session(raw: bytes) -> AuthSession | None:
    try:
        data = decode_json(raw)
        if not isinstance(data, Mapping):
            return None
        raw_digest = data.get("binding_digest")
        digest_bytes = base64.b64decode(raw_digest) if isinstance(raw_digest, str) else None
        return AuthSession(
            session_id=str(data["session_id"]),
            account_id=str(data["account_id"]),
            security_epoch=data["security_epoch"],
            created_at=datetime.fromisoformat(str(data["created_at"])),
            authenticated_at=datetime.fromisoformat(str(data["authenticated_at"])),
            last_seen_at=datetime.fromisoformat(str(data["last_seen_at"])),
            expires_at=datetime.fromisoformat(str(data["expires_at"])),
            binding_id=data.get("binding_id"),
            binding_digest=digest_bytes,
            display_metadata=data.get("display_metadata") or {},
            methods=frozenset(data.get("methods") or ()),
            traits=frozenset(data.get("traits") or ()),
            amr=tuple(data.get("amr") or ()),
        )
    except (KeyError, TypeError, ValueError, msgspec.DecodeError):
        return None


def _get_request_session(request: "Request") -> MutableMapping[str, Any] | None:
    candidate = request.state.get("session")
    return candidate if isinstance(candidate, MutableMapping) else None


def _require_request_session(request: "Request") -> MutableMapping[str, Any]:
    session = _get_request_session(request)
    if session is None:
        msg = "Active server-side session missing from request.state['session']; install SessionPlugin"
        raise ImproperConfigurationError(msg)
    return session


def _clear_auth_key(session: MutableMapping[str, Any] | None) -> None:
    if session is not None and SESSION_AUTH_KEY in session:
        del session[SESSION_AUTH_KEY]


def _emit_set_cookie(request: "Request", response: "Response | None", header_value: str) -> None:
    if response is not None:
        response.append_header("set-cookie", header_value)
        return
    pending = request.state.get(SET_COOKIES_STATE_KEY)
    if isinstance(pending, list):
        pending.append(header_value)
    else:
        request.state[SET_COOKIES_STATE_KEY] = [header_value]


def _filter_assurance_traits(raw_traits: Iterable[str]) -> frozenset[AssuranceTrait]:
    valid = {member.value: member for member in AssuranceTrait}
    return frozenset(valid[item] for item in raw_traits if item in valid)
