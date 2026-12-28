"""Vertebra security extension for litestar-security."""

import math
import threading
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    import ipaddress
    from collections.abc import Callable, Sequence

    from litestar.config.app import AppConfig
    from litestar.connection import ASGIConnection
    from litestar.openapi.spec import SecurityScheme
    from litestar_security import AuthenticationMechanism, SecurityConfig

    from vertebra.framework.security import JWKSVerifier

    type _IPNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network

__all__ = (
    "BearerTokenSlot",
    "IngressIdentityAuthenticator",
    "IngressIdentityMechanism",
    "IngressIdentityResolver",
    "IngressIdentitySlot",
    "JWTAuthenticationMechanism",
    "JWTAuthenticator",
    "JWTIdentityResolver",
    "RateLimitGuard",
    "configure_vertebra_exclusions",
    "create_ingress_identity_mechanism",
    "create_jwt_authentication_mechanism",
    "exempt_vertebra_routes",
)

_HOST_BINDER_LOCK = threading.Lock()
_HOST_BINDER: "tuple[Any, Any] | None" = None


def configure_vertebra_exclusions(
    security_config: "SecurityConfig[Any]",
    *,
    has_vertebra_routes: bool = False,
    routes: "Sequence[Any] | None" = None,
) -> "SecurityConfig[Any]":
    """Safely configure /__vertebra route exclusions without triggering unmatched-exclusion warnings."""
    ensure_module("litestar_security", package="litestar-security")
    should_exclude = has_vertebra_routes
    if not should_exclude and routes:
        for r in routes:
            path = str(getattr(r, "path", "") or "")
            if path == "/__vertebra" or path.startswith("/__vertebra/"):
                should_exclude = True
                break
    if should_exclude:
        raw_exclude = security_config.exclude
        if raw_exclude is None:
            current_exclude: list[str] = []
        elif isinstance(raw_exclude, str):
            current_exclude = [raw_exclude]
        else:
            current_exclude = list(raw_exclude)
        pattern = "^/__vertebra(?:/|$)"
        if pattern not in current_exclude:
            current_exclude.append(pattern)
            security_config.exclude = tuple(current_exclude)
    return security_config


def exempt_vertebra_routes(app_config: "AppConfig") -> "AppConfig":
    """Exempt all registered /__vertebra routes from authentication via route opt."""
    ensure_module("litestar_security", package="litestar-security")
    for handler in getattr(app_config, "route_handlers", ()):
        paths = getattr(handler, "paths", None)
        if paths and any(str(p) == "/__vertebra" or str(p).startswith("/__vertebra/") for p in paths):
            opt = getattr(handler, "opt", None)
            if isinstance(opt, dict):
                opt["exclude_from_auth"] = True
    return app_config


class RateLimitGuard:
    """Litestar route guard powered by neutral token-bucket RateLimitGuard."""

    __slots__ = ("_guard", "_key_func", "_too_many_requests_cls")

    def __init__(
        self,
        capacity: int = 100,
        refill_rate_per_sec: float = 10.0,
        *,
        key_func: "Callable[[ASGIConnection[Any, Any, Any, Any]], str] | None" = None,
    ) -> None:
        """Initialize the token bucket rate limiter guard with capacity and refill rate."""
        exc_mod = ensure_module("litestar.exceptions", package="litestar")
        sec_fw = ensure_module("vertebra.framework.security")
        self._too_many_requests_cls = exc_mod.TooManyRequestsException
        self._guard = sec_fw.RateLimitGuard(capacity, refill_rate_per_sec)
        self._key_func = key_func

    @property
    def capacity(self) -> int:
        """Burst token bucket capacity."""
        return cast("int", self._guard.capacity)

    @property
    def refill_rate_per_sec(self) -> float:
        """Refill rate in tokens per second."""
        return cast("float", self._guard.refill_rate)

    def __call__(self, connection: "ASGIConnection[Any, Any, Any, Any]", _: Any) -> None:
        """Evaluate rate limit admission for the incoming connection."""
        if self._key_func is not None:
            key = self._key_func(connection)
        else:
            client = getattr(connection, "client", None)
            key = getattr(client, "host", None) or "global"

        if not self._guard.allow(str(key)):
            raise self._too_many_requests_cls(detail="Rate limit exceeded")


class BearerTokenSlot:
    """Synchronous credential slot extracting Bearer tokens from the Authorization header."""

    __slots__ = ("_sec_mod", "name")

    def __init__(self, name: str = "bearer") -> None:
        """Initialize the bearer token slot."""
        self._sec_mod = ensure_module("litestar_security", package="litestar-security")
        self.name = name

    def extract(self, connection: "ASGIConnection[Any, Any, Any, Any]") -> Any:
        """Extract Bearer credential from connection headers."""
        sec_mod = self._sec_mod
        auth_header = connection.headers.get("authorization")
        if not auth_header:
            return sec_mod.NoCredentials()
        parts = auth_header.split(" ", 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return sec_mod.InvalidCredentials("Malformed Authorization header; expected 'Bearer <token>'")
        token = parts[1].strip()
        if not token:
            return sec_mod.InvalidCredentials("Empty Bearer token in Authorization header")
        return sec_mod.PresentedCredential(token)


class JWTAuthenticator:
    """Async credential verifier delegating HS256 or asymmetric JWKS validation to neutral guards."""

    __slots__ = ("_guard", "_jwks_verifier", "_sec_mod", "name", "participates_by_default", "slot")

    def __init__(
        self,
        secret: str | bytes | None = None,
        *,
        leeway_secs: int = 60,
        name: str = "jwt",
        slot: str = "bearer",
        participates_by_default: bool = True,
        jwks_verifier: "JWKSVerifier | None" = None,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> None:
        """Initialize the JWT authenticator with secret or JWKS verifier and leeway.

        ``issuer`` and ``audience`` are the values secret-verified tokens must
        carry. A JWKS verifier checks the ones in its own ``JWKSConfig``, so
        combining them with ``jwks_verifier`` is rejected.
        """
        self._sec_mod = ensure_module("litestar_security", package="litestar-security")
        if jwks_verifier is None and secret is None:
            msg = "Either secret or jwks_verifier must be provided"
            raise ValueError(msg)
        if jwks_verifier is not None and (issuer is not None or audience is not None):
            msg = "issuer and audience apply to secret verification; set them on JWKSConfig for jwks_verifier"
            raise ValueError(msg)
        self._jwks_verifier = jwks_verifier
        if secret is not None:
            sec_fw = ensure_module("vertebra.framework.security")
            self._guard: Any = sec_fw.JWTAuthGuard(secret, leeway_secs=leeway_secs, issuer=issuer, audience=audience)
        else:
            self._guard = None
        self.name = name
        self.slot = slot
        self.participates_by_default = participates_by_default

    async def authenticate(
        self,
        credential: Any,
        connection: "ASGIConnection[Any, Any, Any, Any]",
    ) -> Any:
        """Verify the presented JWT token and produce claims."""
        _ = connection
        sec_mod = self._sec_mod
        token = getattr(credential, "value", credential)
        if not isinstance(token, str):
            return sec_mod.InvalidCredentials("Invalid token format")
        try:
            if self._jwks_verifier is not None:
                principal = await self._jwks_verifier.verify_token(token)
            elif self._guard is not None:
                principal = self._guard.verify_token(token)
            else:
                return sec_mod.InvalidCredentials("JWT verifier is not configured")
            claims = dict(principal.claims)
        except (RuntimeError, OSError, TimeoutError, ConnectionError):
            if self._jwks_verifier is not None:
                return sec_mod.VerificationUnavailable()
            return sec_mod.InvalidCredentials("Invalid or expired JWT")
        except Exception:
            _logger = ensure_module("logging").getLogger(__name__)
            _logger.debug("JWT verification failed", exc_info=True)
            return sec_mod.InvalidCredentials("Invalid or expired JWT")

        expires_at: datetime | None = None
        exp = claims.get("exp")
        if exp is not None:
            if not isinstance(exp, (int, float)) or isinstance(exp, bool) or not math.isfinite(exp):
                return sec_mod.InvalidCredentials("Invalid JWT expiration claim")
            try:
                expires_at = datetime.fromtimestamp(exp, tz=UTC)
            except (OverflowError, OSError, ValueError):
                return sec_mod.InvalidCredentials("Invalid JWT expiration claim")

        evidence = sec_mod.AuthenticationEvidence(
            mechanism=self.name,
            slot=self.slot,
            authenticated_at=datetime.now(UTC),
            expires_at=expires_at,
        )
        return sec_mod.Authenticated(claims=claims, evidence=evidence)


class JWTIdentityResolver:
    """Async identity resolver mapping verified JWT claims to a Principal."""

    __slots__ = ("_principal_factory", "_sec_mod")

    def __init__(
        self,
        principal_factory: "Callable[[dict[str, Any]], Any] | None" = None,
    ) -> None:
        """Initialize the identity resolver with an optional principal factory."""
        self._sec_mod = ensure_module("litestar_security", package="litestar-security")
        self._principal_factory = principal_factory

    async def resolve(self, claims: dict[str, Any]) -> Any:
        """Resolve verified claims to an application principal."""
        sec_mod = self._sec_mod
        sub = claims.get("sub")
        if sub is None:
            return sec_mod.InvalidCredentials("Missing subject claim in JWT")

        user = self._principal_factory(claims) if self._principal_factory is not None else claims

        return sec_mod.Principal(
            id=str(sub),
            display_name=claims.get("name"),
            user=user,
        )


def create_jwt_authentication_mechanism(
    secret: str | bytes | None = None,
    *,
    leeway_secs: int = 60,
    scheme_name: str = "BearerAuth",
    security_scheme: "SecurityScheme | None" = None,
    principal_factory: "Callable[[dict[str, Any]], Any] | None" = None,
    slot: str = "bearer",
    session_capable: bool = False,
    header_credential: bool | None = None,
    jwks_verifier: "JWKSVerifier | None" = None,
    issuer: str | None = None,
    audience: str | tuple[str, ...] | None = None,
) -> "AuthenticationMechanism[Any, Any, Any]":
    """Create an AuthenticationMechanism backed by neutral JWTAuthGuard or JWKSVerifier."""
    mechanism_cls = cast("type[JWTAuthenticationMechanism]", __getattr__("JWTAuthenticationMechanism"))
    return mechanism_cls(
        secret,
        leeway_secs=leeway_secs,
        scheme_name=scheme_name,
        security_scheme=security_scheme,
        principal_factory=principal_factory,
        slot=slot,
        session_capable=session_capable,
        header_credential=header_credential,
        jwks_verifier=jwks_verifier,
        issuer=issuer,
        audience=audience,
    )


class _JWTAuthenticationMechanismImpl:
    """Pair a JWT authenticator with an identity resolver and OpenAPI scheme."""

    def __init__(
        self,
        secret: str | bytes | None = None,
        *,
        leeway_secs: int = 60,
        scheme_name: str = "BearerAuth",
        security_scheme: "SecurityScheme | None" = None,
        principal_factory: "Callable[[dict[str, Any]], Any] | None" = None,
        slot: str = "bearer",
        session_capable: bool = False,
        header_credential: bool | None = None,
        jwks_verifier: "JWKSVerifier | None" = None,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> None:
        """Initialize the JWT authentication mechanism."""
        sec_mod = ensure_module("litestar_security", package="litestar-security")
        spec_mod = ensure_module("litestar.openapi.spec", package="litestar")
        authenticator = JWTAuthenticator(
            secret,
            leeway_secs=leeway_secs,
            slot=slot,
            jwks_verifier=jwks_verifier,
            issuer=issuer,
            audience=audience,
        )
        resolver = JWTIdentityResolver(principal_factory)
        resolved_scheme = (
            security_scheme
            if security_scheme is not None
            else spec_mod.SecurityScheme(type="http", scheme="bearer", bearer_format="JWT")
        )
        resolved_header_credential = (
            not session_capable and resolved_scheme.security_scheme_in != "cookie"
            if header_credential is None
            else header_credential
        )
        sec_mod.AuthenticationMechanism.__init__(
            self,
            authenticator=authenticator,
            resolver=resolver,
            scheme_name=scheme_name,
            security_scheme=resolved_scheme,
            session_capable=session_capable,
            header_credential=resolved_header_credential,
        )


class IngressIdentitySlot:
    """Synchronous credential slot extracting mTLS / XFCC identity headers from trusted ingress."""

    __slots__ = ("_header_names", "_sec_mod", "_trusted_proxies", "name")

    def __init__(
        self,
        name: str = "ingress_identity",
        *,
        header_names: "Sequence[str]" = (
            "x-forwarded-client-cert",
            "ssl-client-subject-dn",
            "x-client-ssl-san-uri",
        ),
        trusted_proxies: "Sequence[str]" = (),
    ) -> None:
        """Initialize the ingress identity slot with target header names and optional CIDR allowlist."""
        self._sec_mod = ensure_module("litestar_security", package="litestar-security")
        self.name = name
        self._header_names = tuple(h.lower() for h in header_names)
        self._trusted_proxies = _parse_trusted_proxies(trusted_proxies)

    def extract(self, connection: "ASGIConnection[Any, Any, Any, Any]") -> Any:
        """Extract ingress identity header from connection headers when peer is trusted."""
        sec_mod = self._sec_mod
        if not _is_trusted_peer(connection, self._trusted_proxies):
            return sec_mod.NoCredentials()
        for header_name in self._header_names:
            val = connection.headers.get(header_name)
            if val:
                return sec_mod.PresentedCredential({"header": header_name, "raw": val})
        return sec_mod.NoCredentials()


class IngressIdentityAuthenticator:
    """Async credential verifier validating extracted ingress identity claims."""

    __slots__ = ("_sec_mod", "_trusted_proxies", "_trusted_san_prefixes", "name", "participates_by_default", "slot")

    def __init__(
        self,
        *,
        trusted_san_prefixes: "Sequence[str]" = (),
        trusted_proxies: "Sequence[str]" = (),
        name: str = "ingress",
        slot: str = "ingress_identity",
        participates_by_default: bool = True,
    ) -> None:
        """Initialize the authenticator with optional trusted SAN prefixes and proxy CIDRs."""
        self._sec_mod = ensure_module("litestar_security", package="litestar-security")
        self._trusted_san_prefixes = tuple(trusted_san_prefixes)
        self._trusted_proxies = _parse_trusted_proxies(trusted_proxies)
        self.name = name
        self.slot = slot
        self.participates_by_default = participates_by_default

    async def authenticate(
        self,
        credential: Any,
        connection: "ASGIConnection[Any, Any, Any, Any]",
    ) -> Any:
        """Verify the presented ingress certificate or XFCC headers."""
        sec_mod = self._sec_mod
        if not _is_trusted_peer(connection, self._trusted_proxies):
            return sec_mod.InvalidCredentials("Ingress identity header from untrusted peer")
        payload = getattr(credential, "value", credential)
        if not isinstance(payload, dict):
            return sec_mod.InvalidCredentials("Malformed ingress credential")

        raw = payload.get("raw", "")
        header_name = payload.get("header", "x-forwarded-client-cert")

        claims: dict[str, Any] = {"header": header_name}
        if header_name == "x-forwarded-client-cert":
            parsed = self._parse_xfcc(raw)
            claims.update(parsed)
        else:
            claims["subject"] = raw
            claims["identity"] = raw

        identity = claims.get("uri") or claims.get("subject") or claims.get("identity")
        if not identity:
            return sec_mod.InvalidCredentials("No identity found in ingress credentials")

        if self._trusted_san_prefixes and not any(
            _matches_trusted_san_prefix(identity, prefix) for prefix in self._trusted_san_prefixes
        ):
            return sec_mod.InvalidCredentials("Ingress identity does not match any trusted prefix")

        evidence = sec_mod.AuthenticationEvidence(
            mechanism=self.name,
            slot=self.slot,
            authenticated_at=datetime.now(UTC),
        )
        return sec_mod.Authenticated(claims=claims, evidence=evidence)

    def _parse_xfcc(self, header: str) -> dict[str, str]:
        """Parse Envoy / Istio XFCC header fields using quote-aware multi-hop splitting."""
        hops: list[dict[str, str]] = []
        for hop_text in _split_quoted(header, ","):
            hop_fields: dict[str, str] = {}
            for raw_part in _split_quoted(hop_text, ";"):
                part = raw_part.strip()
                if "=" in part:
                    k, v = part.split("=", 1)
                    key = k.strip().lower()
                    if key:
                        hop_fields[key] = _unquote_xfcc_value(v)
            if hop_fields:
                hops.append(hop_fields)
        return hops[-1] if hops else {}


class IngressIdentityResolver:
    """Async identity resolver mapping verified ingress claims to an authenticated Principal."""

    __slots__ = ("_principal_factory", "_sec_mod")

    def __init__(
        self,
        principal_factory: "Callable[[dict[str, Any]], Any] | None" = None,
    ) -> None:
        """Initialize the identity resolver with an optional principal factory."""
        self._sec_mod = ensure_module("litestar_security", package="litestar-security")
        self._principal_factory = principal_factory

    async def resolve(self, claims: dict[str, Any]) -> Any:
        """Resolve verified ingress claims to a Principal."""
        sec_mod = self._sec_mod
        identity = claims.get("uri") or claims.get("subject") or claims.get("identity")
        if not identity:
            return sec_mod.InvalidCredentials("Missing identity in ingress claims")

        user = self._principal_factory(claims) if self._principal_factory is not None else claims

        return sec_mod.Principal(
            id=str(identity),
            display_name=claims.get("subject", identity),
            user=user,
        )


def create_ingress_identity_mechanism(
    *,
    trusted_san_prefixes: "Sequence[str]" = (),
    trusted_proxies: "Sequence[str]" = (),
    scheme_name: str = "IngressIdentity",
    security_scheme: "SecurityScheme | None" = None,
    principal_factory: "Callable[[dict[str, Any]], Any] | None" = None,
    slot: str = "ingress_identity",
    session_capable: bool = False,
    header_credential: bool | None = None,
) -> "AuthenticationMechanism[Any, Any, Any]":
    """Create an IngressIdentityMechanism for trusted mTLS/XFCC proxy ingress.

    ``header_credential`` defaults to ``False`` because proxy-injected mTLS/XFCC
    headers are ambient on browser requests; service-mesh callers can opt in
    explicitly with ``header_credential=True`` when ``session_capable=False``.
    """
    mechanism_cls = cast("type[IngressIdentityMechanism]", __getattr__("IngressIdentityMechanism"))
    return mechanism_cls(
        trusted_san_prefixes=trusted_san_prefixes,
        trusted_proxies=trusted_proxies,
        scheme_name=scheme_name,
        security_scheme=security_scheme,
        principal_factory=principal_factory,
        slot=slot,
        session_capable=session_capable,
        header_credential=header_credential,
    )


class _IngressIdentityMechanismImpl:
    """Pair an ingress identity authenticator with an identity resolver and OpenAPI scheme."""

    def __init__(
        self,
        *,
        trusted_san_prefixes: "Sequence[str]" = (),
        trusted_proxies: "Sequence[str]" = (),
        scheme_name: str = "IngressIdentity",
        security_scheme: "SecurityScheme | None" = None,
        principal_factory: "Callable[[dict[str, Any]], Any] | None" = None,
        slot: str = "ingress_identity",
        session_capable: bool = False,
        header_credential: bool | None = None,
    ) -> None:
        """Initialize the ingress identity mechanism."""
        sec_mod = ensure_module("litestar_security", package="litestar-security")
        spec_mod = ensure_module("litestar.openapi.spec", package="litestar")
        authenticator = IngressIdentityAuthenticator(
            trusted_san_prefixes=trusted_san_prefixes,
            trusted_proxies=trusted_proxies,
            slot=slot,
        )
        resolver = IngressIdentityResolver(principal_factory)
        resolved_scheme = (
            security_scheme
            if security_scheme is not None
            else spec_mod.SecurityScheme(
                type="apiKey",
                name="x-forwarded-client-cert",
                security_scheme_in="header",
                description="Trusted mTLS ingress client certificate identity",
            )
        )
        resolved_header_credential = False if header_credential is None else header_credential
        sec_mod.AuthenticationMechanism.__init__(
            self,
            authenticator=authenticator,
            resolver=resolver,
            scheme_name=scheme_name,
            security_scheme=resolved_scheme,
            session_capable=session_capable,
            header_credential=resolved_header_credential,
        )


def _parse_trusted_proxies(trusted_proxies: "Sequence[str]") -> "tuple[_IPNetwork, ...]":
    if not trusted_proxies:
        return ()
    ipaddress_mod = ensure_module("ipaddress")
    return tuple(ipaddress_mod.ip_network(entry.strip(), strict=False) for entry in trusted_proxies if entry.strip())


def _is_trusted_peer(connection: Any, networks: "tuple[_IPNetwork, ...]") -> bool:
    if not networks:
        return True
    client = getattr(connection, "client", None)
    host = getattr(client, "host", None)
    if not isinstance(host, str) or not host:
        scope = getattr(connection, "scope", None)
        if scope is not None and (isinstance(scope, dict) or hasattr(scope, "get")):
            raw_client = scope.get("client")
            if isinstance(raw_client, tuple | list) and raw_client and isinstance(raw_client[0], str):
                host = raw_client[0]
    if not isinstance(host, str) or not host:
        return False
    ipaddress_mod = ensure_module("ipaddress")
    try:
        peer_ip = ipaddress_mod.ip_address(host.strip())
    except ValueError:
        return False
    return any(peer_ip in net for net in networks)


def _matches_trusted_san_prefix(identity: str, prefix: str) -> bool:
    if not prefix:
        return False
    if prefix.endswith("/"):
        return identity.startswith(prefix)
    return identity == prefix or identity.startswith(f"{prefix}/")


def _split_quoted(text: str, delimiter: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    in_quotes = escaped = False
    for ch in text:
        if escaped:
            buf.append(ch)
            escaped = False
        elif in_quotes and ch == "\\":
            buf.append(ch)
            escaped = True
        elif ch == '"':
            in_quotes = not in_quotes
            buf.append(ch)
        elif ch == delimiter and not in_quotes:
            parts.append("".join(buf))
            buf.clear()
        else:
            buf.append(ch)
    parts.append("".join(buf))
    return parts


def _unquote_xfcc_value(raw: str) -> str:
    stripped = raw.strip()
    if len(stripped) < 2 or stripped[0] != '"' or stripped[-1] != '"':
        return stripped
    out: list[str] = []
    escaped = False
    for ch in stripped[1:-1]:
        if escaped:
            out.append(ch)
            escaped = False
        elif ch == "\\":
            escaped = True
        else:
            out.append(ch)
    if escaped:
        out.append("\\")
    return "".join(out)


def _get_host_binder() -> tuple[Any, Any]:
    global _HOST_BINDER
    binder = _HOST_BINDER
    if binder is not None:
        return binder
    with _HOST_BINDER_LOCK:
        binder = _HOST_BINDER
        if binder is None:
            host_bind = ensure_module("vertebra.extensions.web.host_bind")
            binder = host_bind.make_host_binder(
                __name__,
                {
                    "JWTAuthenticationMechanism": host_bind.HostBindingSpec(
                        impl_cls=_JWTAuthenticationMechanismImpl,
                        host_module="litestar_security",
                        host_attr="AuthenticationMechanism",
                        package="litestar-security",
                    ),
                    "IngressIdentityMechanism": host_bind.HostBindingSpec(
                        impl_cls=_IngressIdentityMechanismImpl,
                        host_module="litestar_security",
                        host_attr="AuthenticationMechanism",
                        package="litestar-security",
                    ),
                },
                exports=__all__,
            )
            _HOST_BINDER = binder
        return binder


if TYPE_CHECKING:

    class JWTAuthenticationMechanism(
        _JWTAuthenticationMechanismImpl, AuthenticationMechanism[Any, dict[str, Any], Any]
    ):
        """Pair a JWT authenticator with an identity resolver and OpenAPI scheme."""

    class IngressIdentityMechanism(_IngressIdentityMechanismImpl, AuthenticationMechanism[Any, dict[str, Any], Any]):
        """Pair an ingress identity authenticator with an identity resolver and OpenAPI scheme."""


def __getattr__(name: str) -> Any:
    """Lazily resolve host-bound authentication mechanisms."""
    if name in {"JWTAuthenticationMechanism", "IngressIdentityMechanism"}:
        binder_getattr, _ = _get_host_binder()
        return binder_getattr(name)
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Include lazy host-bound exports in module directory listings."""
    return sorted(set(globals()) | set(__all__))
