"""Server-side cache-backed SessionInterface for Flask applications."""

import hashlib
import hmac
import secrets
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.cache import SyncCacheStore
from vertebra.extensions.web.host_bind import HostBindingSpec, make_host_binder
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from datetime import datetime

    from flask.sessions import SessionInterface as _BaseSessionInterface
    from flask.sessions import SessionMixin as _BaseSessionMixin

    from vertebra.extensions.flask.cache import CacheBackend

__all__ = (
    "CacheSession",
    "CacheSessionInterface",
)

_DEFAULT_SESSION_TTL = 3600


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
        def get_expiration_time(self, app: Any, session: Any) -> "datetime | None": ...
        def should_set_cookie(self, app: Any, session: Any) -> bool: ...

    def __init__(
        self,
        store: "SyncCacheStore | CacheBackend | None" = None,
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
        """Underlying cache store."""
        return self._store

    def open_session(self, app: Any, request: Any) -> "CacheSession":
        """Load an existing session from the backing cache or create a fresh one."""
        session_cls = cast("type[CacheSession]", __getattr__("CacheSession"))
        cookie_name = self.get_cookie_name(app)
        raw_cookie = request.cookies.get(cookie_name)
        sid = self._unsign_sid(app, raw_cookie) if isinstance(raw_cookie, str) and raw_cookie else None
        if sid is not None:
            data = self._read_store(sid)
            if isinstance(data, dict):
                return session_cls(data, sid=sid, new=False, permanent=bool(data.get("_permanent", False)))
        new_sid = secrets.token_urlsafe(32)
        return session_cls(sid=new_sid, new=True, permanent=self._permanent_by_default)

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
        if raw is None or raw in {"", b""}:
            return None
        return raw if isinstance(raw, bytes) else str(raw).encode("utf-8")

    def _sign_sid(self, app: Any, sid: str) -> str:
        if not self._sign_cookie:
            return sid
        secret = self._resolve_secret(app)
        if secret is None:
            msg = "CacheSessionInterface requires app.secret_key or secret= when sign_cookie=True"
            raise RuntimeError(msg)
        sig = hmac.new(secret, sid.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{sid}.{sig}"

    def _unsign_sid(self, app: Any, cookie_value: str) -> str | None:
        if not self._sign_cookie:
            return cookie_value if self._is_valid_sid_token(cookie_value) else None
        secret = self._resolve_secret(app)
        if secret is None:
            msg = "CacheSessionInterface requires app.secret_key or secret= when sign_cookie=True"
            raise RuntimeError(msg)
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
            except msgspec.DecodeError:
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

    class CacheSession(_CacheSessionBase, _BaseSessionMixin):
        """Server-side Flask session dictionary with SID tracking."""

    class CacheSessionInterface(_CacheSessionInterfaceMixin, _BaseSessionInterface):
        """Cache-backed Flask ``SessionInterface`` supporting ``SyncCacheStore`` and ``CacheBackend``."""


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "CacheSession": HostBindingSpec(
            impl_cls=_CacheSessionBase,
            host_module="flask.sessions",
            host_attr="SessionMixin",
            package="flask",
            doc="Server-side Flask session dictionary with SID tracking.",
        ),
        "CacheSessionInterface": HostBindingSpec(
            impl_cls=_CacheSessionInterfaceMixin,
            host_module="flask.sessions",
            host_attr="SessionInterface",
            package="flask",
            doc="Cache-backed Flask ``SessionInterface`` supporting ``SyncCacheStore`` and ``CacheBackend``.",
        ),
    },
    exports=__all__,
)
