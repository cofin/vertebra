"""Principal identities, RBAC/ABAC guards, security contexts, and security error types."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

import msgspec

from vertebra.framework._exceptions import PermissionDeniedException, ServiceUnavailableException

__all__ = (
    "AuthenticatedPrincipal",
    "Guard",
    "JWKSUnavailableError",
    "NoCredentials",
    "PermissionDeniedError",
    "Principal",
    "SecurityContext",
    "_principal_from_claims",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
)


class JWKSUnavailableError(ServiceUnavailableException, RuntimeError):
    """Raised when a remote JWKS document cannot be fetched, translating to HTTP 503."""


class NoCredentials(Exception):
    """Raised by an authentication mechanism when it establishes no usable identity, allowing fallthrough."""


class PermissionDeniedError(PermissionDeniedException, PermissionError):
    """Raised when a security guard rejects a principal or request."""

    def __new__(cls, *args: Any, **kwargs: Any) -> PermissionDeniedError:
        """Construct the dual-inherited PermissionError while tolerating HTTPException keyword arguments."""
        first_msg = args[0] if args else kwargs.get("detail", "Forbidden")
        return PermissionError.__new__(cls, first_msg)


class Principal(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Authenticated subject identity with roles, scopes, capabilities, and tenant context."""

    subject: str
    email: str | None = None
    tenant_id: str | None = None
    roles: frozenset[str] = msgspec.field(default_factory=frozenset)
    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)
    capabilities: frozenset[str] = msgspec.field(default_factory=frozenset)
    claims: dict[str, Any] = msgspec.field(default_factory=dict)

    def has_role(self, role: str) -> bool:
        """Return True if the principal holds role."""
        return role in self.roles

    def has_scope(self, scope: str) -> bool:
        """Return True if the principal holds scope."""
        return scope in self.scopes

    def has_capability(self, capability: str) -> bool:
        """Return True if the principal holds capability."""
        return capability in self.capabilities

    @classmethod
    def from_jwt(
        cls,
        authenticated: AuthenticatedPrincipal,
        *,
        tenant_claim: str = "tenant_id",
        roles_claim: str = "roles",
        capabilities_claim: str = "capabilities",
    ) -> Principal:
        """Construct a Principal from a verified JWT AuthenticatedPrincipal and its claims."""
        claims = authenticated.claims
        raw_email = claims.get("email")
        email = raw_email if isinstance(raw_email, str) and raw_email else None
        raw_tenant = claims.get(tenant_claim)
        tenant_id = raw_tenant.strip() if isinstance(raw_tenant, str) and raw_tenant.strip() else None
        roles = _parse_claim_set(claims.get(roles_claim))
        capabilities = _parse_claim_set(claims.get(capabilities_claim))
        return cls(
            subject=authenticated.sub,
            email=email,
            tenant_id=tenant_id,
            roles=roles,
            scopes=frozenset(authenticated.scopes),
            capabilities=capabilities,
            claims=dict(claims),
        )


class AuthenticatedPrincipal(msgspec.Struct, frozen=True, gc=False):
    """Verified JWT principal decoded from HMAC or asymmetric JWKS tokens."""

    sub: str
    scopes: tuple[str, ...] = ()
    claims: dict[str, Any] = msgspec.field(default_factory=dict)

    @property
    def is_authenticated(self) -> bool:
        """Always True for verified principals."""
        return True

    @property
    def display_name(self) -> str:
        """Authenticated subject identifier (``sub`` claim)."""
        return self.sub


class Guard:
    """Security guard evaluating a SecurityContext."""

    __slots__ = ("__name__", "_any_role", "_capabilities", "_roles", "_scopes", "_tenants")

    def __init__(
        self,
        *,
        roles: Iterable[str] = (),
        scopes: Iterable[str] = (),
        capabilities: Iterable[str] = (),
        tenants: Iterable[str] = (),
        any_role: bool = False,
        name: str | None = None,
    ) -> None:
        """Initialize guard with required identity attributes."""
        self._roles = frozenset(roles)
        self._scopes = frozenset(scopes)
        self._capabilities = frozenset(capabilities)
        self._tenants = frozenset(tenants)
        self._any_role = any_role
        self.__name__ = name or "Guard.requires"

    def __call__(self, ctx: SecurityContext) -> bool:
        """Evaluate the security context against this guard's rules."""
        if ctx.principal is None:
            return False
        if self._roles:
            if self._any_role:
                if not (ctx.principal.roles & self._roles):
                    return False
            elif not self._roles.issubset(ctx.principal.roles):
                return False
        if self._scopes and not self._scopes.issubset(ctx.principal.scopes):
            return False
        if self._capabilities and not self._capabilities.issubset(ctx.principal.capabilities):
            return False
        return not (self._tenants and (ctx.principal.tenant_id is None or ctx.principal.tenant_id not in self._tenants))

    @classmethod
    def requires(
        cls,
        *,
        roles: Iterable[str] = (),
        scopes: Iterable[str] = (),
        capabilities: Iterable[str] = (),
        tenants: Iterable[str] = (),
        any_role: bool = False,
    ) -> Guard:
        """Construct a compiled guard with required roles, scopes, capabilities, or tenants."""
        return cls(
            roles=roles,
            scopes=scopes,
            capabilities=capabilities,
            tenants=tenants,
            any_role=any_role,
        )


class SecurityContext(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Request-scoped security context evaluated by route guards."""

    principal: Principal | None = None
    client_ip: str = "127.0.0.1"
    headers: dict[str, str] = msgspec.field(default_factory=dict)

    @property
    def is_authenticated(self) -> bool:
        """Whether a verified ``Principal`` is attached to this context."""
        return self.principal is not None

    def enforce(self, *guards: Callable[[SecurityContext], bool] | Guard) -> Principal:
        """Evaluate all guards and return the authenticated Principal or raise PermissionDeniedError."""
        if self.principal is None:
            msg = "Authentication required"
            raise PermissionDeniedError(msg)
        for guard in guards:
            if not guard(self):
                guard_name = getattr(guard, "__name__", repr(guard))
                msg = f"Security guard {guard_name} rejected principal {self.principal.subject!r}"
                raise PermissionDeniedError(msg)
        return self.principal


def requires_role(*roles: str, any_role: bool = False) -> Guard:
    """Return a guard requiring all (or any) of the specified roles."""
    return Guard.requires(roles=roles, any_role=any_role)


def requires_scope(*scopes: str) -> Guard:
    """Return a guard requiring all specified OAuth2/OIDC scopes."""
    return Guard.requires(scopes=scopes)


def requires_tenant(allowed_tenants: str | Iterable[str]) -> Guard:
    """Return a guard restricting access to principals belonging to allowed_tenants."""
    tenants = (allowed_tenants,) if isinstance(allowed_tenants, str) else tuple(allowed_tenants)
    return Guard.requires(tenants=tenants)


def requires_capability(*capabilities: str) -> Guard:
    """Return a guard requiring all specified fine-grained capabilities."""
    return Guard.requires(capabilities=capabilities)


def _principal_from_claims(claims: dict[str, Any]) -> AuthenticatedPrincipal:
    """Build an AuthenticatedPrincipal from decoded JWT claims."""
    sub = str(claims.get("sub", ""))
    raw_scopes = claims.get("scope") or claims.get("scopes") or ()
    if isinstance(raw_scopes, str):
        scopes = tuple(s for s in raw_scopes.split() if s)
    elif isinstance(raw_scopes, list | tuple):
        scopes = tuple(str(s) for s in raw_scopes)
    else:
        scopes = ()
    return AuthenticatedPrincipal(sub=sub, scopes=scopes, claims=claims)


def _parse_claim_set(raw_value: Any) -> frozenset[str]:
    """Normalize a whitespace-delimited string or collection claim into a frozenset of strings."""
    if isinstance(raw_value, str):
        return frozenset(item for item in raw_value.split() if item)
    if isinstance(raw_value, list | tuple | set | frozenset):
        return frozenset(str(item) for item in raw_value if str(item))
    return frozenset()
