"""Server-side HTTP sessions with HMAC-signed cookies, key-value store persistence, and DI."""

import hmac
import secrets
from collections.abc import Callable, Iterator, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.di import Provider
from vertebra.framework.cookies import find_cookie
from vertebra.framework.middleware.pipeline import NextHandler
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.security.crypto import KeyRing
from vertebra.framework.security.surface import matches_excluded_path, normalize_exclude_patterns
from vertebra.framework.stores import KeyValueStoreProtocol
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.security.surface import NormalizedExcludePatterns

__all__ = (
    "ServerSideSessionConfig",
    "ServerSideSessionMiddleware",
    "Session",
    "SessionPlugin",
)

type SessionSameSite = Literal["lax", "strict", "none"]


class Session(MutableMapping[str, Any]):
    """Mutable per-request session mapping tracking dirty, cleared, and rotated state."""

    __slots__ = ("_cleared", "_data", "_modified", "_rotated", "_session_id")

    def __init__(
        self,
        data: Mapping[str, Any] | None = None,
        *,
        session_id: str | None = None,
    ) -> None:
        """Initialize a session container from decoded store data and an optional verified session ID."""
        self._data: dict[str, Any] = dict(data) if data is not None else {}
        self._session_id: str | None = session_id
        self._modified: bool = False
        self._cleared: bool = False
        self._rotated: bool = False

    @property
    def session_id(self) -> str | None:
        """Verified session identifier bound to this request, or None for an unpersisted session."""
        return self._session_id

    @property
    def modified(self) -> bool:
        """Return True when session state changed and must be written or deleted on response."""
        return self._modified

    @modified.setter
    def modified(self, value: bool) -> None:
        """Explicitly mark the session dirty, for example after mutating a nested container in place."""
        self._modified = bool(value)

    @property
    def cleared(self) -> bool:
        """Return True when ``clear()`` was called without subsequent insertions."""
        return self._cleared

    @property
    def rotated(self) -> bool:
        """Return True when ``rotate_id()`` requested a fresh session identifier."""
        return self._rotated

    def __getitem__(self, key: str) -> Any:
        """Return the value stored under ``key``."""
        return self._data[key]

    def __setitem__(self, key: str, value: Any) -> None:
        """Store ``value`` under ``key`` and mark the session modified."""
        self._data[key] = value
        self._modified = True
        self._cleared = False

    def __delitem__(self, key: str) -> None:
        """Remove ``key`` from the session and mark the session modified."""
        del self._data[key]
        self._modified = True

    def __iter__(self) -> Iterator[str]:
        """Iterate over stored session keys in insertion order."""
        return iter(self._data)

    def __len__(self) -> int:
        """Return the number of entries currently stored in the session."""
        return len(self._data)

    def __contains__(self, key: object) -> bool:
        """Return True when ``key`` is present in the session."""
        return key in self._data

    def __repr__(self) -> str:
        """Return a concise developer representation without exposing session values or identifiers."""
        redacted_sid = "'<redacted>'" if self._session_id is not None else "None"
        return f"Session(session_id={redacted_sid}, keys={list(self._data)!r}, modified={self._modified!r})"

    def clear(self) -> None:
        """Remove all session entries, mark cleared, and schedule ID rotation if a session ID is active."""
        self._data.clear()
        self._modified = True
        self._cleared = True
        if self._session_id is not None:
            self._rotated = True

    def rotate_id(self) -> None:
        """Request session ID rotation on response to prevent session fixation after privilege changes."""
        self._rotated = True
        self._modified = True

    def to_dict(self) -> dict[str, Any]:
        """Return a shallow dictionary copy of the session payload."""
        return dict(self._data)

    def _set_session_id(self, session_id: str | None) -> None:
        """Update the active session identifier after persistence, rotation, or deletion."""
        self._session_id = session_id


class ServerSideSessionConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable configuration for HMAC-signed server-side HTTP sessions."""

    secret: str | bytes
    fallback_secrets: tuple[str | bytes, ...] = ()
    use_hkdf: bool = True
    store: str | KeyValueStoreProtocol = "sessions"
    cookie_name: str | None = None
    max_age: int = 14 * 24 * 3600
    renew_on_access: bool = True
    path: str = "/"
    domain: str | None = None
    secure: bool = True
    httponly: bool = True
    samesite: SessionSameSite = "lax"
    key_prefix: str = "session:"
    exclude_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate secret material, RFC 6265bis cookie prefix constraints, TTL, and exclude paths."""
        if isinstance(self.secret, bytes):
            if not self.secret.strip():
                msg = "ServerSideSessionConfig.secret must be a non-empty string or bytes value"
                raise ValueError(msg)
            secret_bytes = self.secret
        else:
            if not self.secret.strip():
                msg = "ServerSideSessionConfig.secret must be a non-empty string or bytes value"
                raise ValueError(msg)
            secret_bytes = self.secret.encode("utf-8")
        if len(secret_bytes) < _MIN_SESSION_SECRET_BYTES:
            msg = f"ServerSideSessionConfig.secret must be at least {_MIN_SESSION_SECRET_BYTES} bytes"
            raise ValueError(msg)

        raw_fallbacks: Any = self.fallback_secrets
        if isinstance(raw_fallbacks, (str, bytes)):
            msg = "ServerSideSessionConfig.fallback_secrets must be a sequence of non-empty strings or bytes"
            raise ValueError(msg)
        if not isinstance(raw_fallbacks, tuple):
            raw_fallbacks = tuple(raw_fallbacks)
            msgspec.structs.force_setattr(self, "fallback_secrets", raw_fallbacks)
        for item in raw_fallbacks:
            if isinstance(item, bytes):
                if not item.strip():
                    msg = "ServerSideSessionConfig.fallback_secrets entries must be non-empty string or bytes values"
                    raise ValueError(msg)
                item_bytes = item
            elif not isinstance(item, str) or not item.strip():
                msg = "ServerSideSessionConfig.fallback_secrets entries must be non-empty string or bytes values"
                raise ValueError(msg)
            else:
                item_bytes = item.encode("utf-8")
            if len(item_bytes) < _MIN_SESSION_SECRET_BYTES:
                msg = (
                    f"ServerSideSessionConfig.fallback_secrets entries must be at least "
                    f"{_MIN_SESSION_SECRET_BYTES} bytes"
                )
                raise ValueError(msg)

        raw_use_hkdf: Any = self.use_hkdf
        if type(raw_use_hkdf) is not bool:
            msg = "ServerSideSessionConfig.use_hkdf must be a boolean"
            raise ValueError(msg)

        if isinstance(self.store, str) and not self.store.strip():
            msg = "ServerSideSessionConfig.store alias must be a non-empty string"
            raise ValueError(msg)

        raw_exclude: Any = self.exclude_paths
        if not isinstance(raw_exclude, tuple):
            msgspec.structs.force_setattr(self, "exclude_paths", tuple(raw_exclude))

        if isinstance(self.max_age, bool) or self.max_age <= 0:
            msg = "ServerSideSessionConfig.max_age must be a positive integer"
            raise ValueError(msg)

        samesite: object = self.samesite
        if samesite not in ("lax", "strict", "none"):
            msg = f"Unsupported ServerSideSessionConfig.samesite value: {self.samesite!r}"
            raise ValueError(msg)

        if self.samesite == "none" and not self.secure:
            msg = "ServerSideSessionConfig requires secure=True when samesite='none'"
            raise ValueError(msg)

        if self.cookie_name is not None and (
            not self.cookie_name or any(ch in _COOKIE_TOKEN_FORBIDDEN for ch in self.cookie_name)
        ):
            msg = "ServerSideSessionConfig.cookie_name must be a valid non-empty HTTP cookie token"
            raise ValueError(msg)

        if not self.path or any(ch in _COOKIE_ATTR_FORBIDDEN for ch in self.path):
            msg = "ServerSideSessionConfig.path must be a non-empty path without ';' or CR/LF"
            raise ValueError(msg)

        if self.domain is not None and (
            not self.domain.strip() or any(ch in _COOKIE_TOKEN_FORBIDDEN for ch in self.domain)
        ):
            msg = "ServerSideSessionConfig.domain must be a valid domain without whitespace, ';', or CR/LF"
            raise ValueError(msg)

        resolved_name = self.effective_cookie_name
        if resolved_name.startswith("__Host-") and (not self.secure or self.path != "/" or self.domain is not None):
            msg = (
                f"Cookie {resolved_name!r} uses the '__Host-' prefix and requires "
                "secure=True, path='/', and domain=None (RFC 6265bis)"
            )
            raise ValueError(msg)

        if resolved_name.startswith("__Secure-") and not self.secure:
            msg = f"Cookie {resolved_name!r} uses the '__Secure-' prefix and requires secure=True (RFC 6265bis)"
            raise ValueError(msg)

    @property
    def effective_cookie_name(self) -> str:
        """Resolved cookie name, defaulting to ``__Host-session`` when RFC 6265bis constraints hold."""
        if self.cookie_name is not None:
            return self.cookie_name
        if self.secure and self.path == "/" and self.domain is None:
            return "__Host-session"
        return "session"

    def middleware(
        self,
        store_resolver: Callable[[], KeyValueStoreProtocol] | None = None,
    ) -> "ServerSideSessionMiddleware":
        """Build a ``ServerSideSessionMiddleware`` bound to this configuration and optional store resolver."""
        return ServerSideSessionMiddleware(self, store_resolver=store_resolver)

    def __repr__(self) -> str:
        """Return a redacted representation omitting signing secrets."""
        return (
            f"ServerSideSessionConfig(secret=<redacted>, "
            f"fallback_secrets=<{len(self.fallback_secrets)} redacted>, "
            f"use_hkdf={self.use_hkdf!r}, "
            f"store={self.store!r}, "
            f"cookie_name={self.cookie_name!r}, "
            f"max_age={self.max_age!r}, "
            f"renew_on_access={self.renew_on_access!r}, "
            f"path={self.path!r}, "
            f"domain={self.domain!r}, "
            f"secure={self.secure!r}, "
            f"httponly={self.httponly!r}, "
            f"samesite={self.samesite!r}, "
            f"key_prefix={self.key_prefix!r}, "
            f"exclude_paths={self.exclude_paths!r})"
        )


class ServerSideSessionMiddleware:
    """Native Vertebra HTTP middleware persisting HMAC-signed server-side sessions in a key-value store."""

    __slots__ = (
        "_config",
        "_cookie_name",
        "_cookie_suffix",
        "_exclude_patterns",
        "_expired_cookie_header",
        "_key_prefix",
        "_key_ring",
        "_store",
        "_store_resolver",
    )

    def __init__(
        self,
        config: ServerSideSessionConfig,
        *,
        store_resolver: Callable[[], KeyValueStoreProtocol] | None = None,
    ) -> None:
        """Initialize the middleware from ``config`` and an optional lazy ``store_resolver``."""
        self._config: ServerSideSessionConfig = config
        self._cookie_name: str = config.effective_cookie_name
        base_ring = KeyRing(config.secret, config.fallback_secrets, min_length=_MIN_SESSION_SECRET_BYTES)
        self._key_ring: KeyRing = base_ring.derive(_SESSION_COOKIE_HKDF_INFO) if config.use_hkdf else base_ring
        self._key_prefix: str = config.key_prefix
        self._exclude_patterns: NormalizedExcludePatterns = normalize_exclude_patterns(config.exclude_paths)
        self._cookie_suffix: str = self._build_cookie_suffix(config)
        self._expired_cookie_header: str = self._build_expired_cookie(self._cookie_name, config)
        self._store_resolver: Callable[[], KeyValueStoreProtocol] | None = store_resolver
        self._store: KeyValueStoreProtocol | None = None if isinstance(config.store, str) else config.store

    @property
    def config(self) -> ServerSideSessionConfig:
        """Immutable session configuration active for this middleware."""
        return self._config

    @property
    def cookie_name(self) -> str:
        """Resolved HTTP cookie name read from requests and emitted in ``Set-Cookie`` headers."""
        return self._cookie_name

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Load the signed session on inbound, attach it to ``request.state``, and persist changes on outbound."""
        if matches_excluded_path(request.path, self._exclude_patterns):
            return await call_next(request)

        store = self._resolve_store()
        raw_cookie = find_cookie(request.headers.get_all("cookie"), self._cookie_name)
        verified_sid, needs_resign = (
            self._verify_cookie_with_rotation(raw_cookie) if raw_cookie is not None else (None, False)
        )

        loaded_sid: str | None = None
        loaded_data: dict[str, Any] | None = None
        if verified_sid is not None:
            renew_for = self._config.max_age if self._config.renew_on_access else None
            raw_payload = await store.get(self._store_key(verified_sid), renew_for=renew_for)
            if raw_payload is not None:
                decoded = self._decode_payload(raw_payload)
                if decoded is not None:
                    loaded_sid = verified_sid
                    loaded_data = decoded

        session = Session(loaded_data, session_id=loaded_sid)
        request.state["session"] = session

        response = await call_next(request)

        active = request.state.get("session")
        if isinstance(active, Session):
            session = active

        if not session:
            if loaded_sid is not None and (session.cleared or session.modified or session.rotated):
                await store.delete(self._store_key(loaded_sid))
                session._set_session_id(None)
                response.append_header("set-cookie", self._expired_cookie_header)
            elif loaded_sid is not None and (self._config.renew_on_access or needs_resign):
                response.append_header("set-cookie", self._format_cookie(self._sign_session_id(loaded_sid)))
            return response

        if session.rotated:
            if loaded_sid is not None:
                await store.delete(self._store_key(loaded_sid))
            new_sid = secrets.token_urlsafe(32)
            session._set_session_id(new_sid)
            await store.set(
                self._store_key(new_sid),
                encode_json_bytes(session.to_dict()),
                expires_in=self._config.max_age,
            )
            response.append_header("set-cookie", self._format_cookie(self._sign_session_id(new_sid)))
            return response

        if session.modified:
            sid = loaded_sid if loaded_sid is not None else secrets.token_urlsafe(32)
            session._set_session_id(sid)
            await store.set(
                self._store_key(sid),
                encode_json_bytes(session.to_dict()),
                expires_in=self._config.max_age,
            )
            response.append_header("set-cookie", self._format_cookie(self._sign_session_id(sid)))
            return response

        if loaded_sid is not None and (self._config.renew_on_access or needs_resign):
            response.append_header("set-cookie", self._format_cookie(self._sign_session_id(loaded_sid)))

        return response

    def _resolve_store(self) -> KeyValueStoreProtocol:
        """Return the active key-value store, resolving lazily when configured by alias."""
        if self._store_resolver is not None:
            return self._store_resolver()
        if self._store is not None:
            return self._store
        msg = (
            f"ServerSideSessionMiddleware requires a store_resolver for store alias {self._config.store!r}; "
            "register sessions via SessionPlugin or pass a KeyValueStoreProtocol instance"
        )
        raise ImproperConfigurationError(msg)

    def _store_key(self, session_id: str) -> str:
        """Build the prefixed store key for ``session_id``."""
        return f"{self._key_prefix}{session_id}"

    def _sign_session_id(self, session_id: str) -> str:
        """Sign ``session_id`` with HMAC-SHA256 using the active key ring and return ``<sid>.<hex-sig>``."""
        sig = self._key_ring.sign(session_id.encode("utf-8", "surrogatepass"))
        return f"{session_id}.{sig}"

    def _verify_cookie_with_rotation(self, raw_cookie: str) -> tuple[str | None, bool]:
        """Verify a signed cookie across primary and fallback keys, reporting whether re-signing is needed."""
        sid, separator, signature = raw_cookie.rpartition(".")
        if not separator or not sid or not signature:
            return None, False
        sid_bytes = sid.encode("utf-8", "surrogatepass")
        primary_expected = self._key_ring.sign(sid_bytes).encode("ascii")
        sig_bytes = signature.encode("utf-8", "surrogatepass")
        if hmac.compare_digest(sig_bytes, primary_expected):
            return sid, False
        matched_fallback = False
        for key in self._key_ring.fallback_keys:
            expected = hmac.digest(key, sid_bytes, "sha256").hex().encode("ascii")
            if hmac.compare_digest(sig_bytes, expected):
                matched_fallback = True
        if matched_fallback:
            return sid, True
        return None, False

    def _format_cookie(self, signed_value: str) -> str:
        """Format the active ``Set-Cookie`` header value carrying ``signed_value``."""
        return f"{self._cookie_name}={signed_value}{self._cookie_suffix}"

    @staticmethod
    def _decode_payload(raw_payload: bytes) -> dict[str, Any] | None:
        """Decode JSON session bytes into a dictionary, returning None if malformed."""
        try:
            decoded = decode_json(raw_payload)
        except (msgspec.DecodeError, ValueError, TypeError):
            return None
        return decoded if isinstance(decoded, dict) else None

    @staticmethod
    def _build_cookie_suffix(config: ServerSideSessionConfig) -> str:
        """Precompute the static RFC 6265 attribute suffix for active session cookies."""
        attrs: list[str] = [f"Path={config.path}", f"Max-Age={config.max_age}"]
        if config.domain is not None:
            attrs.append(f"Domain={config.domain}")
        if config.secure:
            attrs.append("Secure")
        if config.httponly:
            attrs.append("HttpOnly")
        attrs.append(f"SameSite={_SAMESITE_WIRE[config.samesite]}")
        return "; " + "; ".join(attrs)

    @staticmethod
    def _build_expired_cookie(cookie_name: str, config: ServerSideSessionConfig) -> str:
        """Precompute the ``Set-Cookie`` header value that expires and clears the session cookie."""
        parts: list[str] = [
            f"{cookie_name}=",
            f"Path={config.path}",
            "Max-Age=0",
            f"Expires={_EXPIRED_COOKIE_DATE}",
        ]
        if config.domain is not None:
            parts.append(f"Domain={config.domain}")
        if config.secure:
            parts.append("Secure")
        if config.httponly:
            parts.append("HttpOnly")
        parts.append(f"SameSite={_SAMESITE_WIRE[config.samesite]}")
        return "; ".join(parts)


class SessionPlugin(InitPlugin):
    """Init plugin registering server-side session middleware, lazy store resolution, and Session DI."""

    __slots__ = ("_config",)

    def __init__(self, config: ServerSideSessionConfig) -> None:
        """Initialize the session plugin with an immutable ``ServerSideSessionConfig``."""
        self._config: ServerSideSessionConfig = config

    @property
    def config(self) -> ServerSideSessionConfig:
        """Immutable ``ServerSideSessionConfig`` owned by this plugin."""
        return self._config

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register session middleware, deferred store binding, and request-scoped Session DI providers."""
        resolved_store: list[KeyValueStoreProtocol] = []
        if not isinstance(self._config.store, str):
            resolved_store.append(self._config.store)

        def _resolve_store() -> KeyValueStoreProtocol:
            if resolved_store:
                return resolved_store[0]
            msg = f"SessionPlugin store alias {self._config.store!r} is not bound to an application"
            raise ImproperConfigurationError(msg)

        middleware = self._config.middleware(store_resolver=_resolve_store)
        app_config.middleware.append(middleware)
        app_config.state["session_config"] = self._config
        app_config.state["session_plugin"] = self
        app_config.dependencies.setdefault(
            ServerSideSessionConfig,
            Provider.value(self._config, key=ServerSideSessionConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            Session,
            Provider(self._provide_session, key=Session, scope="request", sync_to_thread=False),
        )
        app_config.dependencies.setdefault(
            "session",
            Provider(self._provide_session, key="session", scope="request", sync_to_thread=False),
        )

        if isinstance(self._config.store, str):
            store_alias = self._config.store

            def _bind_store(app: "Vertebra") -> None:
                stores = app.stores
                if store_alias not in stores:
                    available = ", ".join(sorted(stores)) or "none"
                    msg = f"SessionPlugin requires store alias {store_alias!r} in app.stores (available: {available})"
                    raise ImproperConfigurationError(msg)
                candidate = stores[store_alias]
                if not isinstance(candidate, KeyValueStoreProtocol):
                    msg = f"Store {store_alias!r} must implement KeyValueStoreProtocol, got {type(candidate).__name__}"
                    raise ImproperConfigurationError(msg)
                resolved_store.clear()
                resolved_store.append(candidate)

            app_config.on_app_ready.append(_bind_store)

        return app_config

    @staticmethod
    def _provide_session(request: Request | None = None) -> Session:
        """Return the request-scoped ``Session`` populated by ``ServerSideSessionMiddleware``."""
        if request is not None:
            existing = request.state.get("session")
            if isinstance(existing, Session):
                return existing
        return Session()


_MIN_SESSION_SECRET_BYTES: Final[int] = 32
_EXPIRED_COOKIE_DATE: Final[str] = "Thu, 01 Jan 1970 00:00:00 GMT"
_SESSION_COOKIE_HKDF_INFO: Final[bytes] = b"vertebra:session:cookie-hmac-v1"
_SAMESITE_WIRE: Final[dict[SessionSameSite, str]] = {
    "lax": "Lax",
    "strict": "Strict",
    "none": "None",
}
_COOKIE_TOKEN_FORBIDDEN: Final[frozenset[str]] = frozenset(";= \t\r\n")
_COOKIE_ATTR_FORBIDDEN: Final[frozenset[str]] = frozenset(";\r\n")
