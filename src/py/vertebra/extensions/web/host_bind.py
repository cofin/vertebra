"""Shared lazy host-base class binder for optional web-framework extensions."""

import sys
import threading
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from vertebra.framework.security import JWKSVerifier

__all__ = (
    "HostBindingSpec",
    "JWTAuthBackendImpl",
    "get_fastapi_jwt_auth_backend",
    "get_starlette_jwt_auth_backend",
    "make_host_binder",
)

_AUTH_BACKEND_LOCK = threading.Lock()
_AUTH_BACKEND_CACHE: dict[tuple[str, bool], type[Any]] = {}


class HostBindingSpec(msgspec.Struct, frozen=True):
    """Declarative specification for lazily binding a Vertebra mixin to a host base class.

    Args:
        impl_cls: Vertebra implementation mixin placed first in the bound class MRO.
        host_module: Dotted import path of the host module owning ``host_attr``.
        host_attr: Attribute name of the host base class inside ``host_module``.
        package: Optional distribution name forwarded to ``ensure_module`` for error messages.
        base_name: Name of another bound class in the same module to use as the base class.
        slots: Optional ``__slots__`` tuple written into the generated class namespace.
        doc: Optional docstring override; defaults to ``impl_cls.__doc__``.
        post_bind: Optional callback invoked with the created class under the binder lock before caching.
    """

    impl_cls: type[Any]
    host_module: str | None = None
    host_attr: str | None = None
    package: str | None = None
    base_name: str | None = None
    slots: tuple[str, ...] | None = None
    doc: str | None = None
    post_bind: "Callable[[type[Any]], None] | None" = None

    def __post_init__(self) -> None:
        """Validate that exactly one base-class resolution source is configured."""
        has_host_module = self.host_module is not None
        has_host_attr = self.host_attr is not None
        if has_host_module != has_host_attr:
            msg = "host_module and host_attr must either both be set or both be None"
            raise ValueError(msg)
        source_count = int(has_host_module) + int(self.base_name is not None)
        if source_count != 1:
            msg = "Specify exactly one of (host_module, host_attr) or base_name"
            raise ValueError(msg)


def make_host_binder(
    module_name: str,
    bindings: "Mapping[str, HostBindingSpec]",
    *,
    exports: "Iterable[str]" = (),
) -> "tuple[Callable[[str], Any], Callable[[], list[str]]]":
    """Create cached, thread-safe ``__getattr__`` and ``__dir__`` hooks for host-bound classes.

    Args:
        module_name: Owning module ``__name__`` assigned to each built class's ``__module__``.
        bindings: Mapping of public class name to its ``HostBindingSpec``.
        exports: Public export names (typically ``__all__``) included in ``__dir__``.

    Returns:
        A ``(__getattr__, __dir__)`` tuple ready for assignment at module scope.
    """
    spec_map = dict(bindings)
    export_names = frozenset(exports)
    for name, spec in spec_map.items():
        if spec.base_name is not None:
            if spec.base_name == name:
                msg = f"Host binding {name!r} cannot reference itself as base_name"
                raise ValueError(msg)
            if spec.base_name not in spec_map:
                msg = f"Host binding {name!r} references unknown base_name {spec.base_name!r}"
                raise ValueError(msg)

    lock = threading.RLock()
    cache: dict[str, type[Any]] = {}
    resolving: set[str] = set()

    def _resolve(name: str) -> type[Any]:
        cached = cache.get(name)
        if cached is not None:
            return cached
        with lock:
            cached = cache.get(name)
            if cached is not None:
                return cached
            if name in resolving:
                msg = f"Cyclic host binding detected while resolving {module_name}.{name}"
                raise RuntimeError(msg)
            resolving.add(name)
            try:
                spec = spec_map[name]
                if spec.base_name is not None:
                    base_cls = _resolve(spec.base_name)
                else:
                    if spec.host_module is None or spec.host_attr is None:
                        msg = f"Host binding {name!r} is missing host_module or host_attr"
                        raise RuntimeError(msg)
                    host_mod = ensure_module(spec.host_module, package=spec.package)
                    base_cls = getattr(host_mod, spec.host_attr)

                namespace: dict[str, Any] = {
                    "__module__": module_name,
                    "__doc__": spec.impl_cls.__doc__ if spec.doc is None else spec.doc,
                }
                if spec.slots is not None:
                    namespace["__slots__"] = spec.slots

                created = type(name, (spec.impl_cls, base_cls), namespace)
                if spec.post_bind is not None:
                    spec.post_bind(created)
                cache[name] = created
                target_module = sys.modules.get(module_name)
                if target_module is not None:
                    target_module.__dict__[name] = created
                return created
            finally:
                resolving.discard(name)

    def _getattr(name: str) -> Any:
        if name in spec_map:
            return _resolve(name)
        msg = f"module {module_name!r} has no attribute {name!r}"
        raise AttributeError(msg)

    def _dir() -> list[str]:
        target_module = sys.modules.get(module_name)
        mod_keys = set(target_module.__dict__.keys()) if target_module is not None else set()
        return sorted(mod_keys | export_names | spec_map.keys())

    return _getattr, _dir


class JWTAuthBackendImpl:
    """Shared Starlette/FastAPI authentication backend delegating to ``JWTAuthGuard`` or ``JWKSVerifier``."""

    __slots__ = (
        "_auth_credentials_cls",
        "_auth_error_cls",
        "_guard",
        "_header_name",
        "_jwks_verifier",
        "_raise_on_invalid",
    )

    def __init__(
        self,
        secret: str | bytes = b"",
        *,
        header_name: str = "authorization",
        scheme: str = "Bearer",
        leeway_secs: int = 60,
        jwks_verifier: "JWKSVerifier | None" = None,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        raise_on_invalid: bool = True,
    ) -> None:
        """Initialize the backend with an HMAC secret or a JWKS verifier.

        ``issuer`` and ``audience`` apply to secret-verified tokens. A JWKS verifier
        checks the values configured on its own ``JWKSConfig``, so combining them
        with ``jwks_verifier`` is rejected.
        """
        if jwks_verifier is not None and (issuer is not None or audience is not None):
            msg = "issuer and audience apply to secret verification; set them on JWKSConfig for jwks_verifier"
            raise ValueError(msg)
        jwt_auth_guard_cls = ensure_module("vertebra.framework.security").JWTAuthGuard
        auth_mod = (
            ensure_module("starlette.authentication", package="starlette")
            if raise_on_invalid
            else import_optional("starlette.authentication")
        )
        self._auth_credentials_cls = getattr(auth_mod, "AuthCredentials", None) if auth_mod is not None else None
        self._auth_error_cls = getattr(auth_mod, "AuthenticationError", None) if auth_mod is not None else None
        self._jwks_verifier = jwks_verifier
        self._guard = (
            jwt_auth_guard_cls(secret, leeway_secs=leeway_secs, issuer=issuer, audience=audience, scheme=scheme)
            if jwks_verifier is None
            else None
        )
        self._header_name = header_name.lower()
        self._raise_on_invalid = raise_on_invalid

    async def authenticate(self, conn: Any) -> tuple[Any, Any] | None:
        """Validate Bearer JWT token on ``conn``, raising or returning ``None`` on invalid credentials."""
        headers = getattr(conn, "headers", None) or {}
        auth_val = headers.get(self._header_name)
        if not auth_val or not isinstance(auth_val, str):
            return None
        try:
            if self._jwks_verifier is not None:
                principal = await self._jwks_verifier.verify_header(auth_val)
            else:
                if self._guard is None:
                    msg = "JWTAuthBackendImpl requires either jwks_verifier or guard"
                    raise RuntimeError(msg)
                principal = self._guard.verify_header(auth_val)
        except ValueError as exc:
            if self._raise_on_invalid and self._auth_error_cls is not None:
                raise self._auth_error_cls("Invalid or expired credentials") from exc
            return None
        if principal is None:
            if self._raise_on_invalid and self._auth_error_cls is not None:
                raise self._auth_error_cls("Invalid or expired credentials")
            return None
        if self._auth_credentials_cls is not None:
            return self._auth_credentials_cls(list(principal.scopes)), principal
        return principal.scopes, principal


class _StarletteJWTAuthBackendImpl(JWTAuthBackendImpl):
    """Starlette authentication backend raising ``AuthenticationError`` on invalid credentials."""

    __slots__ = ()

    def __init__(
        self,
        secret: str | bytes = b"",
        *,
        header_name: str = "authorization",
        scheme: str = "Bearer",
        leeway_secs: int = 60,
        jwks_verifier: "JWKSVerifier | None" = None,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> None:
        super().__init__(
            secret,
            header_name=header_name,
            scheme=scheme,
            leeway_secs=leeway_secs,
            jwks_verifier=jwks_verifier,
            issuer=issuer,
            audience=audience,
            raise_on_invalid=True,
        )


class _FastAPIJWTAuthBackendImpl(JWTAuthBackendImpl):
    """FastAPI authentication backend returning ``None`` on invalid credentials."""

    __slots__ = ()

    def __init__(
        self,
        secret: str | bytes = b"",
        *,
        header_name: str = "authorization",
        scheme: str = "Bearer",
        leeway_secs: int = 60,
        jwks_verifier: "JWKSVerifier | None" = None,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> None:
        super().__init__(
            secret,
            header_name=header_name,
            scheme=scheme,
            leeway_secs=leeway_secs,
            jwks_verifier=jwks_verifier,
            issuer=issuer,
            audience=audience,
            raise_on_invalid=False,
        )


def _get_jwt_auth_backend(*, module_name: str, raise_on_invalid: bool) -> type[Any]:
    key = (module_name, raise_on_invalid)
    cached = _AUTH_BACKEND_CACHE.get(key)
    if cached is not None:
        return cached
    with _AUTH_BACKEND_LOCK:
        cached = _AUTH_BACKEND_CACHE.get(key)
        if cached is not None:
            return cached
        auth_mod = (
            ensure_module("starlette.authentication", package="starlette")
            if raise_on_invalid
            else import_optional("starlette.authentication")
        )
        base_cls = getattr(auth_mod, "AuthenticationBackend", object) if auth_mod is not None else object
        impl_cls = _StarletteJWTAuthBackendImpl if raise_on_invalid else _FastAPIJWTAuthBackendImpl
        bases = (impl_cls,) if base_cls is object else (impl_cls, base_cls)
        doc = (
            "Starlette authentication backend delegating to neutral JWTAuthGuard or JWKSVerifier."
            if raise_on_invalid
            else "FastAPI authentication backend backed by framework JWTAuthGuard or JWKSVerifier."
        )
        created = type("JWTAuthBackend", bases, {"__module__": module_name, "__doc__": doc, "__slots__": ()})
        _AUTH_BACKEND_CACHE[key] = created
        return created


def get_starlette_jwt_auth_backend() -> type[Any]:
    """Lazily bind and cache Starlette's ``JWTAuthBackend`` class."""
    return _get_jwt_auth_backend(module_name="vertebra.extensions.starlette", raise_on_invalid=True)


def get_fastapi_jwt_auth_backend() -> type[Any]:
    """Lazily bind and cache FastAPI's ``JWTAuthBackend`` class."""
    return _get_jwt_auth_backend(module_name="vertebra.extensions.fastapi", raise_on_invalid=False)
