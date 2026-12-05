"""Server-side cache-backed SessionInterface for Flask applications."""

from __future__ import annotations

import hashlib
import hmac
import secrets
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from vertebra.cache import SyncCacheStore
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from flask.sessions import SessionInterface as _BaseSessionInterface
    from flask.sessions import SessionMixin as _BaseSessionMixin

    from vertebra.extensions.flask.cache import CacheBackend
else:
    _sessions_mod = import_optional("flask.sessions")
    _BaseSessionInterface = getattr(_sessions_mod, "SessionInterface", None) if _sessions_mod is not None else None
    _BaseSessionMixin = getattr(_sessions_mod, "SessionMixin", None) if _sessions_mod is not None else None

__all__ = (
    "CacheSession",
    "CacheSessionInterface",
)

_DEFAULT_SESSION_TTL = 3600


class _FallbackSessionMixin:
    """Minimal SessionMixin fallback when ``flask`` is not installed."""

    new: bool = False
    modified: bool = True
    accessed: bool = True

    @property
    def permanent(self) -> bool:
        """Return whether the session persists across browser restarts."""
        return bool(self.get("_permanent", False))

    @permanent.setter
    def permanent(self, value: bool) -> None:
        self["_permanent"] = bool(value)

    def get(self, key: str, default: Any = None) -> Any:
        """Dictionary get stub for static typing."""
        raise NotImplementedError

    def __setitem__(self, key: str, value: Any) -> None:
        raise NotImplementedError


class _CacheSessionBase(dict[str, Any]):
    """Dictionary-backed server session tracking modification and access state."""

    def __init__(
        self,
        initial: dict[str, Any] | None = None,
        *,
        sid: str,
        new: bool = False,
        permanent: bool = False,
    ) -> None:
        super().__init__(initial or {})
        self.sid = sid
        self.new = new
        self.modified = False
        self.accessed = False
        self._had_existing = not new and bool(initial)
        if permanent and "_permanent" not in self:
            super().__setitem__("_permanent", True)

    def __getitem__(self, key: str) -> Any:
        self.accessed = True
        return super().__getitem__(key)

    def get(self, key: str, default: Any = None) -> Any:
        """Return the value for ``key`` if present, marking the session accessed."""
        self.accessed = True
        return super().get(key, default)

    def __contains__(self, key: object) -> bool:
        self.accessed = True
        return super().__contains__(key)

    def __setitem__(self, key: str, value: Any) -> None:
        self.accessed = True
        self.modified = True
        super().__setitem__(key, value)

    def __delitem__(self, key: str) -> None:
        self.accessed = True
        self.modified = True
        super().__delitem__(key)

    def clear(self) -> None:
        """Remove all session keys and mark the session modified."""
        self.accessed = True
        self.modified = True
        super().clear()

    def pop(self, *args: Any) -> Any:
        """Remove and return a session key, marking the session modified when found."""
        self.accessed = True
        if args and super().__contains__(args[0]):
            self.modified = True
        return super().pop(*args)

    def popitem(self) -> tuple[str, Any]:
        """Remove and return the last inserted item, marking the session modified."""
        self.accessed = True
        item = super().popitem()
        self.modified = True
        return item

    def setdefault(self, key: str, default: Any = None) -> Any:
        """Return ``key`` if present, otherwise store ``default`` and mark modified."""
        self.accessed = True
        if not super().__contains__(key):
            self.modified = True
        return super().setdefault(key, default)

    def update(self, *args: Any, **kwargs: Any) -> None:
        """Update session items and mark the session modified."""
        self.accessed = True
        self.modified = True
        super().update(*args, **kwargs)


if TYPE_CHECKING:

    class CacheSession(_CacheSessionBase, _BaseSessionMixin):
        """Server-side Flask session dictionary with SID tracking."""

else:
    _ResolvedSessionMixin: type[Any] = _BaseSessionMixin if _BaseSessionMixin is not None else _FallbackSessionMixin

    class CacheSession(_CacheSessionBase, _ResolvedSessionMixin):
        """Server-side Flask session dictionary with SID tracking."""


class _FallbackSessionInterface:
    """Minimal SessionInterface fallback used when ``flask`` is not installed."""

    pickle_based = False

    def get_cookie_name(self, app: Any) -> str:
        """Return the configured session cookie name."""
        return str((getattr(app, "config", None) or {}).get("SESSION_COOKIE_NAME", "session"))

    def get_cookie_domain(self, app: Any) -> str | None:
        """Return the configured session cookie domain."""
        return (getattr(app, "config", None) or {}).get("SESSION_COOKIE_DOMAIN")

    def get_cookie_path(self, app: Any) -> str:
        """Return the configured session cookie path."""
        cfg = getattr(app, "config", None) or {}
        return str(cfg.get("SESSION_COOKIE_PATH") or cfg.get("APPLICATION_ROOT") or "/")

    def get_cookie_httponly(self, app: Any) -> bool:
        """Return whether the session cookie sets HttpOnly."""
        return bool((getattr(app, "config", None) or {}).get("SESSION_COOKIE_HTTPONLY", True))

    def get_cookie_secure(self, app: Any) -> bool:
        """Return whether the session cookie sets Secure."""
        return bool((getattr(app, "config", None) or {}).get("SESSION_COOKIE_SECURE", False))

    def get_cookie_samesite(self, app: Any) -> str | None:
        """Return the configured SameSite policy."""
        return (getattr(app, "config", None) or {}).get("SESSION_COOKIE_SAMESITE")

    def get_expiration_time(self, app: Any, session: Any) -> datetime | None:
        """Return UTC expiration datetime for permanent sessions."""
        if getattr(session, "permanent", False):
            lifetime = getattr(app, "permanent_session_lifetime", timedelta(seconds=_DEFAULT_SESSION_TTL))
            return datetime.now(UTC) + lifetime
        return None

    def should_set_cookie(self, app: Any, session: Any) -> bool:
        """Return True when the session cookie should be emitted or refreshed."""
        cfg = getattr(app, "config", None) or {}
        return bool(
            getattr(session, "modified", False)
            or (getattr(session, "permanent", False) and cfg.get("SESSION_REFRESH_EACH_REQUEST", True))
        )


class _CacheSessionInterfaceMixin:
    """Server-side session storage logic supporting ``SyncCacheStore`` and ``CacheBackend``."""

    pickle_based = False

    if TYPE_CHECKING:

        def get_cookie_name(self, app: Any) -> str: ...
        def get_cookie_domain(self, app: Any) -> str | None: ...
        def get_cookie_path(self, app: Any) -> str: ...
        def get_cookie_httponly(self, app: Any) -> bool: ...
        def get_cookie_secure(self, app: Any) -> bool: ...
        def get_cookie_samesite(self, app: Any) -> str | None: ...
        def get_expiration_time(self, app: Any, session: Any) -> datetime | None: ...
        def should_set_cookie(self, app: Any, session: Any) -> bool: ...

    def __init__(
        self,
        store: SyncCacheStore | CacheBackend | None = None,
        *,
        key_prefix: str = "vtb:session:",
        default_ttl: int = _DEFAULT_SESSION_TTL,
        sign_cookie: bool = True,
        secret: str | bytes | None = None,
        permanent_by_default: bool = True,
        default_samesite: str = "Lax",
    ) -> None:
        self._store: Any = store if store is not None else SyncCacheStore("memory://", key_prefix=key_prefix)
        self._owns_prefix = isinstance(self._store, SyncCacheStore) and store is None
        self._key_prefix = "" if self._owns_prefix else key_prefix
        self._default_ttl = int(default_ttl)
        self._sign_cookie = sign_cookie
        self._secret = secret
        self._permanent_by_default = permanent_by_default
        self._default_samesite = default_samesite

    @property
    def store(self) -> Any:
        """Return the underlying cache store."""
        return self._store

    def open_session(self, app: Any, request: Any) -> CacheSession:
        """Load an existing session from the backing cache or create a fresh one."""
        cookie_name = self.get_cookie_name(app)
        raw_cookie = request.cookies.get(cookie_name)
        sid = self._unsign_sid(app, raw_cookie) if isinstance(raw_cookie, str) and raw_cookie else None
        if sid is not None:
            data = self._read_store(sid)
            if isinstance(data, dict):
                return CacheSession(data, sid=sid, new=False, permanent=bool(data.get("_permanent", False)))
        new_sid = secrets.token_urlsafe(32)
        return CacheSession(sid=new_sid, new=True, permanent=self._permanent_by_default)

    def save_session(self, app: Any, session: Any, response: Any) -> None:
        """Persist modified sessions, refresh sliding TTLs, and delete cleared sessions."""
        cookie_name = self.get_cookie_name(app)
        domain = self.get_cookie_domain(app)
        path = self.get_cookie_path(app)
        httponly = self.get_cookie_httponly(app)
        secure = self.get_cookie_secure(app)
        samesite = self.get_cookie_samesite(app) or self._default_samesite

        sid = getattr(session, "sid", None)
        if not isinstance(sid, str) or not sid:
            sid = secrets.token_urlsafe(32)

        user_keys = {k: v for k, v in session.items() if k != "_permanent"}
        if not user_keys:
            if getattr(session, "modified", False) or getattr(session, "_had_existing", False):
                self._delete_store(sid)
                response.delete_cookie(
                    cookie_name,
                    domain=domain,
                    path=path,
                    secure=secure,
                    httponly=httponly,
                    samesite=samesite,
                )
            return

        if getattr(session, "accessed", False):
            response.vary.add("Cookie")

        ttl_seconds = self._resolve_ttl_seconds(app, session)
        should_set = self.should_set_cookie(app, session)
        if not getattr(session, "modified", False) and not should_set:
            return

        if getattr(session, "modified", False) or getattr(session, "new", False):
            self._write_store(sid, dict(session), ttl_seconds)
        else:
            self._touch_store(sid, dict(session), ttl_seconds)

        cookie_value = self._sign_sid(app, sid)
        expires = self.get_expiration_time(app, session)
        response.set_cookie(
            cookie_name,
            cookie_value,
            expires=expires,
            httponly=httponly,
            domain=domain,
            path=path,
            secure=secure,
            samesite=samesite,
        )

    def _storage_key(self, sid: str) -> str:
        return f"{self._key_prefix}{sid}"

    def _resolve_secret(self, app: Any) -> bytes | None:
        raw = self._secret if self._secret is not None else getattr(app, "secret_key", None)
        if raw is None or raw == "" or raw == b"":
            return None
        return raw if isinstance(raw, bytes) else str(raw).encode("utf-8")

    def _sign_sid(self, app: Any, sid: str) -> str:
        if not self._sign_cookie:
            return sid
        secret = self._resolve_secret(app)
        if secret is None:
            return sid
        sig = hmac.new(secret, sid.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{sid}.{sig}"

    def _unsign_sid(self, app: Any, cookie_value: str) -> str | None:
        if not self._sign_cookie:
            return cookie_value if self._is_valid_sid_token(cookie_value) else None
        secret = self._resolve_secret(app)
        if secret is None:
            return cookie_value if self._is_valid_sid_token(cookie_value) else None
        sid, sep, provided_sig = cookie_value.rpartition(".")
        if not sep or not self._is_valid_sid_token(sid):
            return None
        expected_sig = hmac.new(secret, sid.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(provided_sig, expected_sig):
            return None
        return sid

    @staticmethod
    def _is_valid_sid_token(token: str) -> bool:
        if not token or len(token) > 256:
            return False
        return all(ch.isalnum() or ch in "-_" for ch in token)

    def _resolve_ttl_seconds(self, app: Any, session: Any) -> int:
        if getattr(session, "permanent", False):
            lifetime = getattr(app, "permanent_session_lifetime", None)
            if isinstance(lifetime, timedelta):
                return max(1, int(lifetime.total_seconds()))
        return max(1, self._default_ttl)

    def _read_store(self, sid: str) -> dict[str, Any] | None:
        raw = self._store.get(self._storage_key(sid))
        if raw is None:
            return None
        if isinstance(raw, dict):
            return raw
        if isinstance(raw, (bytes, bytearray, memoryview, str)):
            try:
                decoded = decode_json(bytes(raw) if isinstance(raw, (bytearray, memoryview)) else raw)
            except Exception:
                return None
            return decoded if isinstance(decoded, dict) else None
        return None

    def _write_store(self, sid: str, payload: dict[str, Any], ttl_seconds: int) -> None:
        key = self._storage_key(sid)
        if isinstance(self._store, SyncCacheStore):
            self._store.set(key, encode_json_bytes(payload), ttl=float(ttl_seconds))
            return
        self._store.set(key, payload, timeout=ttl_seconds)

    def _touch_store(self, sid: str, payload: dict[str, Any], ttl_seconds: int) -> None:
        key = self._storage_key(sid)
        if isinstance(self._store, SyncCacheStore):
            if not self._store.touch(key, ttl=float(ttl_seconds)):
                self._store.set(key, encode_json_bytes(payload), ttl=float(ttl_seconds))
            return
        self._store.set(key, payload, timeout=ttl_seconds)

    def _delete_store(self, sid: str) -> None:
        self._store.delete(self._storage_key(sid))


if TYPE_CHECKING:

    class CacheSessionInterface(_CacheSessionInterfaceMixin, _BaseSessionInterface):
        """Cache-backed Flask ``SessionInterface`` supporting ``SyncCacheStore`` and ``CacheBackend``."""

else:
    _ResolvedInterfaceBase: type[Any] = (
        _BaseSessionInterface if _BaseSessionInterface is not None else _FallbackSessionInterface
    )

    class CacheSessionInterface(_CacheSessionInterfaceMixin, _ResolvedInterfaceBase):
        """Cache-backed Flask ``SessionInterface`` supporting ``SyncCacheStore`` and ``CacheBackend``."""
