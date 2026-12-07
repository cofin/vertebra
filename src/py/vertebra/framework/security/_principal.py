"""Principal identities, authorization snapshots, RBAC/ABAC predicates, security contexts, and security error types."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Any, Generic, overload

import msgspec

from vertebra.framework._exceptions import (
    NotAuthorizedException,
    PermissionDeniedException,
    ServiceUnavailableException,
)
from vertebra.framework.di import Dependency
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from typing_extensions import TypeVar as _TypeVar

    UserT = _TypeVar("UserT", default=Any)

__all__ = (
    "AssuranceRequirement",
    "AssuranceTrait",
    "AuthenticatedPrincipal",
    "AuthenticationEvidence",
    "AuthorizationDecision",
    "AuthorizationPredicate",
    "AuthorizationSnapshot",
    "CredentialRestrictions",
    "CurrentUser",
    "Guard",
    "JWKSUnavailableError",
    "NoCredentials",
    "PermissionDeniedError",
    "Principal",
    "ResourcePermission",
    "SecurityContext",
    "_principal_from_claims",
    "requires_all_of",
    "requires_any_of",
    "requires_assurance",
    "requires_at_least",
    "requires_authenticated",
    "requires_capability",
    "requires_one_of",
    "requires_resource_permission",
    "requires_role",
    "requires_scope",
    "requires_tenant",
    "requires_tenant_role",
    "resolve_authorization",
)

type CurrentUser[T] = Annotated[T, Dependency("current_user")]


class JWKSUnavailableError(ServiceUnavailableException, RuntimeError):
    """Raised when a remote JWKS document cannot be fetched, translating to HTTP 503."""


class NoCredentials(Exception):
    """Raised or returned by an authentication mechanism when it establishes no usable identity, allowing fallthrough."""


class PermissionDeniedError(PermissionDeniedException, PermissionError):
    """Raised when a security guard rejects a principal or request."""

    def __new__(cls, *args: Any, **kwargs: Any) -> PermissionDeniedError:
        """Construct the dual-inherited PermissionError while tolerating HTTPException keyword arguments."""
        first_msg = args[0] if args else kwargs.get("detail", "Forbidden")
        return PermissionError.__new__(cls, first_msg)


class AssuranceTrait(StrEnum):
    """Assurance properties characterizing an authentication event."""

    PHISHING_RESISTANT = "phishing_resistant"
    USER_VERIFIED = "user_verified"
    HARDWARE_BACKED = "hardware_backed"


class ResourcePermission(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fine-grained permission binding a resource identifier to a set of granted scopes."""

    resource: str
    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)

    def __post_init__(self) -> None:
        """Validate the resource identifier and normalize granted scopes to a frozenset."""
        raw_resource: Any = self.resource
        if not isinstance(raw_resource, str) or not raw_resource.strip():
            msg = "ResourcePermission.resource must be a non-empty string"
            raise ImproperConfigurationError(msg)
        raw_scopes: Any = self.scopes
        if not isinstance(raw_scopes, frozenset):
            msgspec.structs.force_setattr(self, "scopes", _coerce_str_frozenset(raw_scopes))


class AuthenticationEvidence(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable record of a verified authentication event produced by a mechanism."""

    mechanism: str
    slot: str = ""
    authenticated_at: datetime | float | None = None
    expires_at: datetime | float | None = None
    methods: frozenset[str] = msgspec.field(default_factory=frozenset)
    traits: frozenset[AssuranceTrait] = msgspec.field(default_factory=frozenset)
    acr: str | None = None
    amr: tuple[str, ...] = ()
    purpose: str | None = None

    def __post_init__(self) -> None:
        """Normalize methods, traits, and AMR entries into immutable collections."""
        raw_methods: Any = self.methods
        if not isinstance(raw_methods, frozenset):
            msgspec.structs.force_setattr(self, "methods", _coerce_str_frozenset(raw_methods))
        raw_traits: Any = self.traits
        if not isinstance(raw_traits, frozenset) or any(not isinstance(item, AssuranceTrait) for item in raw_traits):
            msgspec.structs.force_setattr(self, "traits", _coerce_assurance_traits(raw_traits))
        raw_amr: Any = self.amr
        if not isinstance(raw_amr, tuple):
            msgspec.structs.force_setattr(self, "amr", tuple(str(item) for item in _as_iterable(raw_amr) if str(item)))


class AuthorizationSnapshot(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable, serializable request-scoped authorization grants evaluated synchronously by guards."""

    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)
    roles: frozenset[str] = msgspec.field(default_factory=frozenset)
    capabilities: frozenset[str] = msgspec.field(default_factory=frozenset)
    tenant_roles: Mapping[str, frozenset[str]] = msgspec.field(default_factory=FrozenDict)
    tenant_ids: frozenset[str] = msgspec.field(default_factory=frozenset)
    resources: tuple[ResourcePermission, ...] = ()
    attributes: Mapping[str, Any] = msgspec.field(default_factory=FrozenDict)

    def __post_init__(self) -> None:
        """Normalize grant sets, tenant role mappings, resource permissions, and attributes."""
        raw_scopes: Any = self.scopes
        if not isinstance(raw_scopes, frozenset):
            msgspec.structs.force_setattr(self, "scopes", _coerce_str_frozenset(raw_scopes))
        raw_roles: Any = self.roles
        if not isinstance(raw_roles, frozenset):
            msgspec.structs.force_setattr(self, "roles", _coerce_str_frozenset(raw_roles))
        raw_caps: Any = self.capabilities
        if not isinstance(raw_caps, frozenset):
            msgspec.structs.force_setattr(self, "capabilities", _coerce_str_frozenset(raw_caps))
        raw_tenants: Any = self.tenant_ids
        if not isinstance(raw_tenants, frozenset):
            msgspec.structs.force_setattr(self, "tenant_ids", _coerce_str_frozenset(raw_tenants))
        raw_tenant_roles: Any = self.tenant_roles
        if isinstance(raw_tenant_roles, Mapping):
            normalized_tr = FrozenDict(
                {
                    str(tenant): (roles if isinstance(roles, frozenset) else _coerce_str_frozenset(roles))
                    for tenant, roles in raw_tenant_roles.items()
                }
            )
            msgspec.structs.force_setattr(self, "tenant_roles", normalized_tr)
        else:
            msgspec.structs.force_setattr(self, "tenant_roles", FrozenDict())
        raw_resources: Any = self.resources
        if not isinstance(raw_resources, tuple):
            msgspec.structs.force_setattr(self, "resources", tuple(_as_iterable(raw_resources)))
        raw_attrs: Any = self.attributes
        if not isinstance(raw_attrs, FrozenDict):
            msgspec.structs.force_setattr(
                self,
                "attributes",
                FrozenDict.from_mapping(raw_attrs if isinstance(raw_attrs, Mapping) else None),
            )


class CredentialRestrictions(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Upper-bound grant restrictions carried by a credential such as a scoped API key or token."""

    scopes: frozenset[str] | None = None
    roles: frozenset[str] | None = None
    capabilities: frozenset[str] | None = None
    tenant_ids: frozenset[str] | None = None
    tenant_roles: Mapping[str, frozenset[str]] | None = None
    resources: tuple[ResourcePermission, ...] | None = None

    def __post_init__(self) -> None:
        """Normalize optional restriction collections to immutable types."""
        raw_scopes: Any = self.scopes
        if raw_scopes is not None and not isinstance(raw_scopes, frozenset):
            msgspec.structs.force_setattr(self, "scopes", _coerce_str_frozenset(raw_scopes))
        raw_roles: Any = self.roles
        if raw_roles is not None and not isinstance(raw_roles, frozenset):
            msgspec.structs.force_setattr(self, "roles", _coerce_str_frozenset(raw_roles))
        raw_caps: Any = self.capabilities
        if raw_caps is not None and not isinstance(raw_caps, frozenset):
            msgspec.structs.force_setattr(self, "capabilities", _coerce_str_frozenset(raw_caps))
        raw_tenants: Any = self.tenant_ids
        if raw_tenants is not None and not isinstance(raw_tenants, frozenset):
            msgspec.structs.force_setattr(self, "tenant_ids", _coerce_str_frozenset(raw_tenants))
        raw_tenant_roles: Any = self.tenant_roles
        if raw_tenant_roles is not None:
            normalized_tr = FrozenDict(
                {
                    str(tenant): (roles if isinstance(roles, frozenset) else _coerce_str_frozenset(roles))
                    for tenant, roles in raw_tenant_roles.items()
                }
            )
            msgspec.structs.force_setattr(self, "tenant_roles", normalized_tr)
        raw_resources: Any = self.resources
        if raw_resources is not None and not isinstance(raw_resources, tuple):
            msgspec.structs.force_setattr(self, "resources", tuple(_as_iterable(raw_resources)))


class AssuranceRequirement(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Step-up assurance constraints evaluated against request authentication evidence."""

    methods: frozenset[str] = msgspec.field(default_factory=frozenset)
    traits: frozenset[AssuranceTrait] = msgspec.field(default_factory=frozenset)
    max_age: timedelta | int | float | None = None
    purpose: str | None = None

    def __post_init__(self) -> None:
        """Normalize methods and traits and validate max_age."""
        raw_methods: Any = self.methods
        if not isinstance(raw_methods, frozenset):
            msgspec.structs.force_setattr(self, "methods", _coerce_str_frozenset(raw_methods))
        raw_traits: Any = self.traits
        if not isinstance(raw_traits, frozenset) or any(not isinstance(item, AssuranceTrait) for item in raw_traits):
            msgspec.structs.force_setattr(self, "traits", _coerce_assurance_traits(raw_traits))
        if self.max_age is not None:
            if isinstance(self.max_age, bool):
                msg = "AssuranceRequirement.max_age must be a non-negative timedelta or number"
                raise ImproperConfigurationError(msg)
            age_seconds = self.max_age.total_seconds() if isinstance(self.max_age, timedelta) else float(self.max_age)
            if age_seconds < 0:
                msg = "AssuranceRequirement.max_age must be non-negative"
                raise ImproperConfigurationError(msg)


class AuthorizationDecision(msgspec.Struct, frozen=True, gc=False):
    """Structured authorization predicate outcome distinguishing 401 authentication from 403 denial."""

    granted: bool
    code: str = ""
    path: tuple[str, ...] = ()
    authentication_required: bool = False

    def __post_init__(self) -> None:
        """Populate a default decision code when omitted."""
        if not self.code:
            default_code = (
                "granted"
                if self.granted
                else ("authentication_required" if self.authentication_required else "permission_denied")
            )
            msgspec.structs.force_setattr(self, "code", default_code)


class AuthorizationPredicate:
    """Base class for composable synchronous authorization predicates evaluated against a SecurityContext."""

    __slots__ = ()

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        """Evaluate this predicate against ``ctx``, returning an ``AuthorizationDecision``."""
        msg = f"{type(self).__name__} must implement decide()"
        raise NotImplementedError(msg)

    def __call__(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> bool:
        """Return True when ``decide`` grants access for ``ctx``."""
        return self.decide(ctx, request=request, route=route).granted


class _PrincipalBase(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Shared subject identity fields and helper methods for generic Principal."""

    subject: str
    email: str | None = None
    display_name: str | None = None
    tenant_id: str | None = None
    roles: frozenset[str] = msgspec.field(default_factory=frozenset)
    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)
    capabilities: frozenset[str] = msgspec.field(default_factory=frozenset)
    claims: dict[str, Any] = msgspec.field(default_factory=dict)

    @property
    def id(self) -> str:
        """Canonical subject identifier matching ``subject``."""
        return self.subject

    @property
    def is_authenticated(self) -> bool:
        """Return True when this principal carries a non-empty subject."""
        return bool(self.subject)

    def has_role(self, role: str) -> bool:
        """Return True if the principal holds role."""
        return role in self.roles

    def has_scope(self, scope: str) -> bool:
        """Return True if the principal holds scope."""
        return scope in self.scopes

    def has_capability(self, capability: str) -> bool:
        """Return True if the principal holds capability."""
        return capability in self.capabilities


if TYPE_CHECKING:

    class Principal(_PrincipalBase, Generic[UserT], frozen=True, gc=False, kw_only=True):
        """Authenticated subject identity with optional typed user model, roles, scopes, capabilities, and tenant."""

        user: UserT | None = None

        @property
        def has_user(self) -> bool:
            """Return True when a domain user object is attached to this principal."""
            return self.user is not None

        def require_user(self) -> UserT:
            """Return the attached domain user or raise NotAuthorizedException when absent."""
            if self.user is None:
                msg = "Authentication required"
                raise NotAuthorizedException(msg)
            return self.user

        @classmethod
        def anonymous(cls) -> Principal[Any]:
            """Construct an unauthenticated anonymous Principal."""
            return cls(subject="")

        @classmethod
        def from_jwt(
            cls,
            authenticated: AuthenticatedPrincipal,
            *,
            tenant_claim: str = "tenant_id",
            roles_claim: str = "roles",
            capabilities_claim: str = "capabilities",
        ) -> Principal[Any]:
            """Construct a Principal from a verified JWT AuthenticatedPrincipal and its claims."""
            ...
else:

    class Principal[UserT](_PrincipalBase, frozen=True, gc=False, kw_only=True):
        """Authenticated subject identity with optional typed user model, roles, scopes, capabilities, and tenant."""

        user: UserT | None = None

        @property
        def has_user(self) -> bool:
            """Return True when a domain user object is attached to this principal."""
            return self.user is not None

        def require_user(self) -> UserT:
            """Return the attached domain user or raise NotAuthorizedException when absent."""
            if self.user is None:
                msg = "Authentication required"
                raise NotAuthorizedException(msg)
            return self.user

        @classmethod
        def anonymous(cls) -> Principal[Any]:
            """Construct an unauthenticated anonymous Principal."""
            return cls(subject="")

        @classmethod
        def from_jwt(
            cls,
            authenticated: AuthenticatedPrincipal,
            *,
            tenant_claim: str = "tenant_id",
            roles_claim: str = "roles",
            capabilities_claim: str = "capabilities",
        ) -> Principal[Any]:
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


class Guard(AuthorizationPredicate):
    """Security guard evaluating a SecurityContext against roles, scopes, capabilities, and static tenants."""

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

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        """Evaluate this guard against ``ctx.effective_authorization`` and return a structured decision."""
        if not ctx.is_authenticated:
            return AuthorizationDecision(
                granted=False,
                code="authentication_required",
                path=(self.__name__,),
                authentication_required=True,
            )
        snapshot = ctx.effective_authorization
        if self._roles:
            if self._any_role:
                if not (snapshot.roles & self._roles):
                    return AuthorizationDecision(granted=False, code="missing_role", path=(self.__name__,))
            elif not self._roles.issubset(snapshot.roles):
                return AuthorizationDecision(granted=False, code="missing_role", path=(self.__name__,))
        if self._scopes and not self._scopes.issubset(snapshot.scopes):
            return AuthorizationDecision(granted=False, code="missing_scope", path=(self.__name__,))
        if self._capabilities and not self._capabilities.issubset(snapshot.capabilities):
            return AuthorizationDecision(granted=False, code="missing_capability", path=(self.__name__,))
        if self._tenants:
            effective_tenants = snapshot.tenant_ids | frozenset(snapshot.tenant_roles.keys())
            if not (effective_tenants & self._tenants):
                return AuthorizationDecision(granted=False, code="tenant_denied", path=(self.__name__,))
        return AuthorizationDecision(granted=True, code="granted", path=(self.__name__,))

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
    """Request-scoped security context carrying principal, authorization snapshot, evidence, and restrictions."""

    principal: Principal[Any] | None = None
    client_ip: str = "127.0.0.1"
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    authorization: AuthorizationSnapshot | None = None
    evidence: tuple[AuthenticationEvidence, ...] = ()
    restrictions: tuple[CredentialRestrictions, ...] = ()

    @property
    def is_authenticated(self) -> bool:
        """Whether an authenticated ``Principal`` is attached to this context."""
        return self.principal is not None and self.principal.is_authenticated

    @property
    def effective_authorization(self) -> AuthorizationSnapshot:
        """Effective ``AuthorizationSnapshot`` synthesized from ``principal`` when absent and narrowed by restrictions."""
        if self.authorization is not None:
            base = self.authorization
        elif self.principal is not None and self.principal.is_authenticated:
            tenant_ids = frozenset({self.principal.tenant_id}) if self.principal.tenant_id else frozenset()
            base = AuthorizationSnapshot(
                scopes=self.principal.scopes,
                roles=self.principal.roles,
                capabilities=self.principal.capabilities,
                tenant_ids=tenant_ids,
            )
        else:
            base = AuthorizationSnapshot()
        if not self.restrictions:
            return base
        return resolve_authorization(base, self.restrictions)

    def enforce(self, *guards: Callable[[SecurityContext], bool] | Guard | AuthorizationPredicate) -> Principal[Any]:
        """Evaluate all guards and return the authenticated Principal or raise PermissionDeniedError."""
        if self.principal is None or not self.principal.is_authenticated:
            msg = "Authentication required"
            raise PermissionDeniedError(msg)
        for guard in guards:
            if not guard(self):
                guard_name = getattr(guard, "__name__", repr(guard))
                msg = f"Security guard {guard_name} rejected principal {self.principal.subject!r}"
                raise PermissionDeniedError(msg)
        return self.principal


def resolve_authorization(
    snapshot: AuthorizationSnapshot,
    restrictions: CredentialRestrictions | Sequence[CredentialRestrictions] | None = None,
) -> AuthorizationSnapshot:
    """Narrow ``snapshot`` by intersecting every field constrained by ``restrictions`` without ever expanding grants."""
    if restrictions is None:
        return snapshot
    restriction_list: tuple[CredentialRestrictions, ...] = (
        (restrictions,) if isinstance(restrictions, CredentialRestrictions) else tuple(restrictions)
    )
    if not restriction_list:
        return snapshot

    scopes = snapshot.scopes
    roles = snapshot.roles
    capabilities = snapshot.capabilities
    tenant_ids = snapshot.tenant_ids
    tenant_roles: dict[str, frozenset[str]] = dict(snapshot.tenant_roles)
    resources = snapshot.resources

    for restriction in restriction_list:
        if restriction.scopes is not None:
            scopes = scopes & restriction.scopes
        if restriction.roles is not None:
            roles = roles & restriction.roles
        if restriction.capabilities is not None:
            capabilities = capabilities & restriction.capabilities
        if restriction.tenant_ids is not None:
            allowed_tenants = restriction.tenant_ids
            tenant_ids = tenant_ids & allowed_tenants
            tenant_roles = {tid: troles for tid, troles in tenant_roles.items() if tid in allowed_tenants}
        if restriction.tenant_roles is not None:
            narrowed_tr: dict[str, frozenset[str]] = {}
            for tid, held in tenant_roles.items():
                allowed_roles = restriction.tenant_roles.get(tid)
                if allowed_roles is None:
                    continue
                common = held & allowed_roles
                if common:
                    narrowed_tr[tid] = common
            tenant_roles = narrowed_tr
        if restriction.resources is not None:
            resources = _intersect_resource_permissions(resources, restriction.resources)

    return AuthorizationSnapshot(
        scopes=scopes,
        roles=roles,
        capabilities=capabilities,
        tenant_roles=FrozenDict(tenant_roles),
        tenant_ids=tenant_ids,
        resources=resources,
        attributes=snapshot.attributes,
    )


def requires_authenticated() -> AuthorizationPredicate:
    """Return an authorization predicate requiring an authenticated principal."""
    return _AuthenticatedPredicate()


def requires_role(*roles: str, any_role: bool = False) -> Guard:
    """Return a guard requiring all (or any) of the specified roles."""
    return Guard.requires(roles=roles, any_role=any_role)


def requires_scope(*scopes: str) -> Guard:
    """Return a guard requiring all specified OAuth2/OIDC scopes."""
    return Guard.requires(scopes=scopes)


def requires_capability(*capabilities: str) -> Guard:
    """Return a guard requiring all specified fine-grained capabilities."""
    return Guard.requires(capabilities=capabilities)


@overload
def requires_tenant(
    allowed_tenants: str | Iterable[str],
    /,
    *extra_tenants: str | Iterable[str],
    tenant_parameter: None = None,
) -> Guard: ...


@overload
def requires_tenant(
    *allowed_tenants: str | Iterable[str],
    tenant_parameter: str,
) -> AuthorizationPredicate: ...


@overload
def requires_tenant() -> AuthorizationPredicate: ...


def requires_tenant(
    *allowed_tenants: str | Iterable[str],
    tenant_parameter: str | None = None,
) -> Guard | AuthorizationPredicate:
    """Return a guard restricting access by static allowed tenants or dynamic path-bound tenant membership."""
    flattened = _flatten_str_args(allowed_tenants)
    if tenant_parameter is not None:
        if not tenant_parameter.strip():
            msg = "requires_tenant() tenant_parameter must be a non-empty string"
            raise ImproperConfigurationError(msg)
        return _TenantPathPredicate(tenant_parameter=tenant_parameter, allowed_tenants=flattened)
    if not flattened:
        return _TenantPathPredicate(tenant_parameter="tenant_id", allowed_tenants=())
    return Guard.requires(tenants=flattened)


def requires_tenant_role(
    *roles: str,
    tenant_parameter: str = "tenant_id",
    any_role: bool = False,
) -> AuthorizationPredicate:
    """Return an authorization predicate requiring tenant-scoped roles matching the request path tenant."""
    if not roles:
        msg = "requires_tenant_role() requires at least one role"
        raise ImproperConfigurationError(msg)
    if not tenant_parameter.strip():
        msg = "requires_tenant_role() tenant_parameter must be a non-empty string"
        raise ImproperConfigurationError(msg)
    return _TenantRolePredicate(
        roles=frozenset(roles),
        tenant_parameter=tenant_parameter,
        any_role=any_role,
    )


def requires_resource_permission(resource: str, *scopes: str) -> AuthorizationPredicate:
    """Return an authorization predicate requiring granted permission and scopes for ``resource``."""
    raw_resource: Any = resource
    if not isinstance(raw_resource, str) or not raw_resource.strip():
        msg = "requires_resource_permission() resource must be a non-empty string"
        raise ImproperConfigurationError(msg)
    return _ResourcePermissionPredicate(resource=resource, scopes=frozenset(scopes))


def requires_assurance(
    *,
    methods: Iterable[str] = (),
    traits: Iterable[AssuranceTrait | str] = (),
    max_age: timedelta | int | float | None = None,
    purpose: str | None = None,
    clock: Callable[[], datetime | float] | None = None,
) -> AuthorizationPredicate:
    """Return an authorization predicate gating on authentication evidence methods, traits, age, and purpose."""
    requirement = AssuranceRequirement(
        methods=_coerce_str_frozenset(methods),
        traits=_coerce_assurance_traits(traits),
        max_age=max_age,
        purpose=purpose,
    )
    return _AssurancePredicate(requirement=requirement, clock=clock)


def requires_any_of(*children: AuthorizationPredicate) -> AuthorizationPredicate:
    """Return a combinator predicate granting access when at least one child predicate grants."""
    validated = _validate_predicate_children(children, name="requires_any_of")
    return _CombinatorPredicate(mode="any_of", children=validated, minimum=1)


def requires_all_of(*children: AuthorizationPredicate) -> AuthorizationPredicate:
    """Return a combinator predicate granting access when every child predicate grants."""
    validated = _validate_predicate_children(children, name="requires_all_of")
    return _CombinatorPredicate(mode="all_of", children=validated, minimum=len(validated))


def requires_one_of(*children: AuthorizationPredicate) -> AuthorizationPredicate:
    """Return a combinator predicate granting access when exactly one child predicate grants."""
    validated = _validate_predicate_children(children, name="requires_one_of")
    return _CombinatorPredicate(mode="one_of", children=validated, minimum=1)


def requires_at_least(count: int, *children: AuthorizationPredicate) -> AuthorizationPredicate:
    """Return a combinator predicate granting access when at least ``count`` child predicates grant."""
    raw_count: Any = count
    if not isinstance(raw_count, int) or isinstance(raw_count, bool):
        msg = "requires_at_least() count must be an integer"
        raise ImproperConfigurationError(msg)
    validated = _validate_predicate_children(children, name="requires_at_least")
    if count < 1 or count > len(validated):
        msg = f"requires_at_least() count must be between 1 and {len(validated)}, got {count}"
        raise ImproperConfigurationError(msg)
    return _CombinatorPredicate(mode="at_least", children=validated, minimum=count)


class _AuthenticatedPredicate(AuthorizationPredicate):
    """Predicate requiring an authenticated non-anonymous principal."""

    __slots__ = ()
    __name__ = "requires_authenticated"

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        if ctx.is_authenticated:
            return AuthorizationDecision(granted=True, code="granted", path=("requires_authenticated",))
        return AuthorizationDecision(
            granted=False,
            code="authentication_required",
            path=("requires_authenticated",),
            authentication_required=True,
        )


class _TenantPathPredicate(AuthorizationPredicate):
    """Predicate comparing a path parameter tenant identifier against the principal's snapshot."""

    __slots__ = ("__name__", "_allowed_tenants", "_tenant_parameter")

    def __init__(self, *, tenant_parameter: str, allowed_tenants: tuple[str, ...]) -> None:
        self._tenant_parameter = tenant_parameter
        self._allowed_tenants = frozenset(allowed_tenants)
        self.__name__ = f"requires_tenant({tenant_parameter})"

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        if not ctx.is_authenticated:
            return AuthorizationDecision(
                granted=False,
                code="authentication_required",
                path=(self.__name__,),
                authentication_required=True,
            )
        tenant_value = _extract_request_path_param(request, route, self._tenant_parameter)
        if not tenant_value:
            return AuthorizationDecision(
                granted=False,
                code="missing_tenant_parameter",
                path=(self.__name__,),
            )
        if self._allowed_tenants and tenant_value not in self._allowed_tenants:
            return AuthorizationDecision(granted=False, code="tenant_denied", path=(self.__name__,))
        snapshot = ctx.effective_authorization
        if tenant_value in snapshot.tenant_ids or tenant_value in snapshot.tenant_roles:
            return AuthorizationDecision(granted=True, code="granted", path=(self.__name__,))
        return AuthorizationDecision(granted=False, code="tenant_denied", path=(self.__name__,))


class _TenantRolePredicate(AuthorizationPredicate):
    """Predicate requiring tenant-scoped roles for the tenant extracted from the request path."""

    __slots__ = ("__name__", "_any_role", "_roles", "_tenant_parameter")

    def __init__(
        self,
        *,
        roles: frozenset[str],
        tenant_parameter: str,
        any_role: bool,
    ) -> None:
        self._roles = roles
        self._tenant_parameter = tenant_parameter
        self._any_role = any_role
        self.__name__ = f"requires_tenant_role({tenant_parameter})"

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        if not ctx.is_authenticated:
            return AuthorizationDecision(
                granted=False,
                code="authentication_required",
                path=(self.__name__,),
                authentication_required=True,
            )
        tenant_value = _extract_request_path_param(request, route, self._tenant_parameter)
        if not tenant_value:
            return AuthorizationDecision(
                granted=False,
                code="missing_tenant_parameter",
                path=(self.__name__,),
            )
        held_roles = ctx.effective_authorization.tenant_roles.get(tenant_value, frozenset())
        satisfied = bool(held_roles & self._roles) if self._any_role else self._roles.issubset(held_roles)
        if satisfied:
            return AuthorizationDecision(granted=True, code="granted", path=(self.__name__,))
        return AuthorizationDecision(granted=False, code="missing_tenant_role", path=(self.__name__,))


class _ResourcePermissionPredicate(AuthorizationPredicate):
    """Predicate requiring a resource permission grant and all specified resource scopes."""

    __slots__ = ("__name__", "_resource", "_scopes")

    def __init__(self, *, resource: str, scopes: frozenset[str]) -> None:
        self._resource = resource
        self._scopes = scopes
        self.__name__ = f"requires_resource_permission({resource})"

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        if not ctx.is_authenticated:
            return AuthorizationDecision(
                granted=False,
                code="authentication_required",
                path=(self.__name__,),
                authentication_required=True,
            )
        matched = False
        granted_scopes: set[str] = set()
        for permission in ctx.effective_authorization.resources:
            if permission.resource == self._resource:
                matched = True
                granted_scopes.update(permission.scopes)
        if not matched:
            return AuthorizationDecision(
                granted=False,
                code="missing_resource_permission",
                path=(self.__name__,),
            )
        if self._scopes and not self._scopes.issubset(granted_scopes):
            return AuthorizationDecision(
                granted=False,
                code="missing_resource_permission",
                path=(self.__name__,),
            )
        return AuthorizationDecision(granted=True, code="granted", path=(self.__name__,))


class _AssurancePredicate(AuthorizationPredicate):
    """Predicate evaluating authentication evidence against an AssuranceRequirement."""

    __slots__ = ("__name__", "_clock", "_max_age_seconds", "_requirement")

    def __init__(
        self,
        *,
        requirement: AssuranceRequirement,
        clock: Callable[[], datetime | float] | None,
    ) -> None:
        self._requirement = requirement
        self._clock = clock
        max_age = requirement.max_age
        self._max_age_seconds: float | None = (
            max_age.total_seconds()
            if isinstance(max_age, timedelta)
            else (float(max_age) if max_age is not None else None)
        )
        self.__name__ = "requires_assurance"

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        if not ctx.is_authenticated:
            return AuthorizationDecision(
                granted=False,
                code="authentication_required",
                path=(self.__name__,),
                authentication_required=True,
            )
        if not ctx.evidence:
            return AuthorizationDecision(granted=False, code="insufficient_assurance", path=(self.__name__,))

        now_ts = _to_epoch_seconds(self._clock()) if self._clock is not None else datetime.now(UTC).timestamp()
        req = self._requirement
        attrs = ctx.effective_authorization.attributes
        attr_purpose_match = _attributes_match_purpose(attrs, req.purpose) if req.purpose is not None else False

        for evidence in ctx.evidence:
            if not self._evidence_satisfies(evidence, now_ts=now_ts, attr_purpose_match=attr_purpose_match):
                continue
            return AuthorizationDecision(granted=True, code="granted", path=(self.__name__,))

        return AuthorizationDecision(granted=False, code="insufficient_assurance", path=(self.__name__,))

    def _evidence_satisfies(
        self,
        evidence: AuthenticationEvidence,
        *,
        now_ts: float,
        attr_purpose_match: bool,
    ) -> bool:
        """Return True when a single AuthenticationEvidence entry meets all requirement constraints."""
        req = self._requirement
        if evidence.expires_at is not None and now_ts > _to_epoch_seconds(evidence.expires_at):
            return False
        if req.methods:
            observed_methods = evidence.methods | frozenset(evidence.amr) | {evidence.mechanism}
            if not (observed_methods & req.methods):
                return False
        if req.traits and not req.traits.issubset(evidence.traits):
            return False
        if self._max_age_seconds is not None:
            if evidence.authenticated_at is None:
                return False
            age = now_ts - _to_epoch_seconds(evidence.authenticated_at)
            if age < 0.0 or age > self._max_age_seconds:
                return False
        return not (
            req.purpose is not None
            and not attr_purpose_match
            and evidence.purpose != req.purpose
            and evidence.acr != req.purpose
            and req.purpose not in evidence.methods
            and f"purpose:{req.purpose}" not in evidence.methods
            and req.purpose not in evidence.amr
        )


class _CombinatorPredicate(AuthorizationPredicate):
    """Boolean and threshold combinator over child AuthorizationPredicate instances."""

    __slots__ = ("__name__", "_children", "_minimum", "_mode")

    def __init__(
        self,
        *,
        mode: str,
        children: tuple[AuthorizationPredicate, ...],
        minimum: int,
    ) -> None:
        self._mode = mode
        self._children = children
        self._minimum = minimum
        self.__name__ = f"requires_{mode}"

    def decide(
        self,
        ctx: SecurityContext,
        request: Any = None,
        route: Any = None,
    ) -> AuthorizationDecision:
        decisions = tuple(child.decide(ctx, request=request, route=route) for child in self._children)
        granted_count = sum(1 for item in decisions if item.granted)
        failed = tuple(item for item in decisions if not item.granted)

        if self._mode == "any_of":
            if granted_count >= 1:
                return AuthorizationDecision(granted=True, code="granted", path=("any_of",))
            auth_req = any(item.authentication_required for item in failed)
            return AuthorizationDecision(
                granted=False,
                code="authentication_required" if auth_req else "any_of_denied",
                path=("any_of", *(failed[0].path if failed else ())),
                authentication_required=auth_req,
            )

        if self._mode == "all_of":
            if not failed:
                return AuthorizationDecision(granted=True, code="granted", path=("all_of",))
            auth_req = any(item.authentication_required for item in failed)
            return AuthorizationDecision(
                granted=False,
                code="authentication_required" if auth_req else failed[0].code,
                path=("all_of", *failed[0].path),
                authentication_required=auth_req,
            )

        if self._mode == "one_of":
            if granted_count == 1:
                return AuthorizationDecision(granted=True, code="granted", path=("one_of",))
            if granted_count > 1:
                return AuthorizationDecision(
                    granted=False,
                    code="one_of_multiple_matched",
                    path=("one_of",),
                    authentication_required=False,
                )
            auth_req = any(item.authentication_required for item in failed)
            return AuthorizationDecision(
                granted=False,
                code="authentication_required" if auth_req else "one_of_none_matched",
                path=("one_of", *(failed[0].path if failed else ())),
                authentication_required=auth_req,
            )

        if granted_count >= self._minimum:
            return AuthorizationDecision(granted=True, code="granted", path=("at_least",))
        recoverable_auth = sum(1 for item in failed if item.authentication_required)
        auth_req = recoverable_auth > 0 and (granted_count + recoverable_auth) >= self._minimum
        return AuthorizationDecision(
            granted=False,
            code="authentication_required" if auth_req else "at_least_denied",
            path=("at_least", *(failed[0].path if failed else ())),
            authentication_required=auth_req,
        )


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


def _as_iterable(raw: object) -> Iterable[Any]:
    """Coerce a raw collection value into an iterable without iterating over raw strings."""
    if isinstance(raw, str | bytes):
        return (raw,)
    if isinstance(raw, Iterable):
        return raw
    return ()


def _coerce_str_frozenset(raw: object) -> frozenset[str]:
    """Normalize an iterable of strings into a frozenset."""
    if isinstance(raw, frozenset):
        return frozenset(str(item) for item in raw if str(item))
    if isinstance(raw, str):
        return frozenset({raw}) if raw else frozenset()
    if isinstance(raw, Iterable):
        return frozenset(str(item) for item in raw if str(item))
    return frozenset()


def _coerce_assurance_traits(raw: object) -> frozenset[AssuranceTrait]:
    """Normalize an iterable of AssuranceTrait values or strings into a frozenset of AssuranceTrait."""
    resolved: list[AssuranceTrait] = []
    for item in _as_iterable(raw):
        if isinstance(item, AssuranceTrait):
            resolved.append(item)
        elif isinstance(item, str):
            try:
                resolved.append(AssuranceTrait(item))
            except ValueError as exc:
                msg = f"Unknown AssuranceTrait value: {item!r}"
                raise ImproperConfigurationError(msg) from exc
        else:
            msg = f"AssuranceTrait expected, got {type(item).__name__}"
            raise ImproperConfigurationError(msg)
    return frozenset(resolved)


def _flatten_str_args(values: tuple[str | Iterable[str], ...]) -> tuple[str, ...]:
    """Flatten mixed string and string-iterable arguments into a deduplicated tuple."""
    collected: list[str] = []
    for item in values:
        if isinstance(item, str):
            if item:
                collected.append(item)
        else:
            collected.extend(str(entry) for entry in item if str(entry))
    return tuple(dict.fromkeys(collected))


def _validate_predicate_children(
    children: tuple[object, ...],
    *,
    name: str,
) -> tuple[AuthorizationPredicate, ...]:
    """Validate that a combinator received one or more AuthorizationPredicate children."""
    if not children:
        msg = f"{name}() requires at least one AuthorizationPredicate"
        raise ImproperConfigurationError(msg)
    validated: list[AuthorizationPredicate] = []
    for child in children:
        if not isinstance(child, AuthorizationPredicate):
            msg = f"{name}() expects AuthorizationPredicate children, got {type(child).__name__}"
            raise ImproperConfigurationError(msg)
        validated.append(child)
    return tuple(validated)


def _intersect_resource_permissions(
    current: tuple[ResourcePermission, ...],
    allowed: tuple[ResourcePermission, ...],
) -> tuple[ResourcePermission, ...]:
    """Intersect two resource permission tuples by matching resource name and intersecting scopes."""
    current_map: dict[str, set[str]] = {}
    for item in current:
        current_map.setdefault(item.resource, set()).update(item.scopes)
    allowed_map: dict[str, set[str]] = {}
    for item in allowed:
        allowed_map.setdefault(item.resource, set()).update(item.scopes)

    narrowed: list[ResourcePermission] = []
    for resource, held_scopes in current_map.items():
        if resource not in allowed_map:
            continue
        permitted_scopes = allowed_map[resource]
        if not held_scopes and not permitted_scopes:
            narrowed.append(ResourcePermission(resource=resource, scopes=frozenset()))
        elif common_scopes := (held_scopes & permitted_scopes):
            narrowed.append(ResourcePermission(resource=resource, scopes=frozenset(common_scopes)))
    return tuple(narrowed)


def _to_epoch_seconds(value: datetime | int | float) -> float:
    """Convert a datetime or numeric timestamp into UTC epoch seconds."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC).timestamp()
        return value.timestamp()
    return float(value)


def _attributes_match_purpose(attributes: Mapping[str, Any], purpose: str) -> bool:
    """Return True when snapshot attributes declare a matching step-up assurance purpose."""
    if attributes.get("purpose") == purpose:
        return True
    for key in ("step_up_purposes", "assurance_purposes", "purposes"):
        raw = attributes.get(key)
        if isinstance(raw, (list, tuple, set, frozenset)) and purpose in raw:
            return True
    return False


def _extract_request_path_param(request: Any, route: Any, param_name: str) -> str | None:
    """Extract a named path parameter from ``request.path_params`` or by matching ``route.segments``."""
    if request is None:
        return None
    path_params = getattr(request, "path_params", None)
    if isinstance(path_params, Mapping) and param_name in path_params:
        raw = path_params[param_name]
        return str(raw) if raw is not None else None
    raw_path = getattr(request, "path", None)
    segments = getattr(route, "segments", None) if route is not None else None
    if isinstance(raw_path, str) and segments:
        extracted = _match_path_segments(segments, raw_path)
        if extracted is not None and param_name in extracted:
            return extracted[param_name]
    return None


def _match_path_segments(segments: Sequence[Any], raw_path: str) -> dict[str, str] | None:
    """Match compiled route segments against ``raw_path`` and return stringified path parameter values."""
    clean_path = raw_path.split("?", 1)[0]
    path_parts = [part for part in clean_path.strip("/").split("/") if part] if clean_path != "/" else []
    params: dict[str, str] = {}
    seg_index = 0
    for segment in segments:
        if isinstance(segment, str):
            if seg_index >= len(path_parts) or path_parts[seg_index] != segment:
                return None
            seg_index += 1
            continue
        seg_name = getattr(segment, "name", None)
        seg_type = getattr(segment, "param_type", "str")
        if not isinstance(seg_name, str):
            return None
        if seg_type == "path":
            params[seg_name] = "/".join(path_parts[seg_index:])
            return params
        if seg_index >= len(path_parts):
            return None
        params[seg_name] = path_parts[seg_index]
        seg_index += 1
    if seg_index != len(path_parts):
        return None
    return params
