"""Trusted mTLS and XFCC ingress identity authentication mechanism."""

import ipaddress
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from vertebra.extensions.web.host_bind import HostBindingSpec, make_host_binder
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from litestar.connection import ASGIConnection
    from litestar.openapi.spec import SecurityScheme
    from litestar_security import AuthenticationMechanism

__all__ = (
    "IngressIdentityAuthenticator",
    "IngressIdentityMechanism",
    "IngressIdentityResolver",
    "IngressIdentitySlot",
    "create_ingress_identity_mechanism",
)

type _IPNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network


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


def _parse_trusted_proxies(trusted_proxies: "Sequence[str]") -> tuple[_IPNetwork, ...]:
    return tuple(ipaddress.ip_network(entry.strip(), strict=False) for entry in trusted_proxies if entry.strip())


def _is_trusted_peer(connection: Any, networks: tuple[_IPNetwork, ...]) -> bool:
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
    try:
        peer_ip = ipaddress.ip_address(host.strip())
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
    in_quotes = False
    escaped = False
    for ch in text:
        if escaped:
            buf.append(ch)
            escaped = False
            continue
        if in_quotes and ch == "\\":
            escaped = True
            buf.append(ch)
            continue
        if ch == '"':
            in_quotes = not in_quotes
            buf.append(ch)
            continue
        if ch == delimiter and not in_quotes:
            parts.append("".join(buf))
            buf = []
            continue
        buf.append(ch)
    parts.append("".join(buf))
    return parts


def _unquote_xfcc_value(raw: str) -> str:
    stripped = raw.strip()
    if len(stripped) >= 2 and stripped[0] == '"' and stripped[-1] == '"':
        inner = stripped[1:-1]
        out: list[str] = []
        escaped = False
        for ch in inner:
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
    return stripped


if TYPE_CHECKING:

    class IngressIdentityMechanism(_IngressIdentityMechanismImpl, AuthenticationMechanism[Any, dict[str, Any], Any]):
        """Pair an ingress identity authenticator with an identity resolver and OpenAPI scheme."""


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "IngressIdentityMechanism": HostBindingSpec(
            impl_cls=_IngressIdentityMechanismImpl,
            host_module="litestar_security",
            host_attr="AuthenticationMechanism",
            package="litestar-security",
        ),
    },
    exports=__all__,
)
