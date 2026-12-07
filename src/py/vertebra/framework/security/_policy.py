"""Layered authentication policies, mechanism descriptors, outcomes, and compiled runtime plans."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Final, Literal, final

import msgspec

from vertebra.framework.security._principal import AuthenticationEvidence, CredentialRestrictions
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "AUTH_OPT_KEY",
    "RUNTIME_PLAN_OPT_KEY",
    "Authenticated",
    "AuthenticationMechanism",
    "AuthenticationPolicy",
    "ExcludePolicy",
    "InvalidCredentials",
    "MechanismPolicy",
    "MechanismRequirement",
    "OptionalPolicy",
    "PresentedCredential",
    "PublicPolicy",
    "SecurityRuntimePlan",
    "VerificationUnavailable",
    "all_of",
    "any_of",
    "at_least",
    "exclude",
    "mechanism",
    "optional",
    "public",
    "required",
)

AUTH_OPT_KEY: Final[str] = "auth"
RUNTIME_PLAN_OPT_KEY: Final[str] = "__vertebra_security_plan__"

type MechanismPolicyMode = Literal["required", "any_of", "all_of", "at_least"]


class AuthenticationPolicy(msgspec.Struct, frozen=True, gc=False):
    """Closed base class for layered route authentication policies."""


@final
class PublicPolicy(AuthenticationPolicy, frozen=True, gc=False, kw_only=True):
    """Authentication policy permitting unauthenticated access with optional CSRF cookie issuance."""

    issue_csrf_cookie: bool = False

    def __post_init__(self) -> None:
        """Enforce a strict boolean flag for issue_csrf_cookie."""
        raw_flag: Any = self.issue_csrf_cookie
        if not isinstance(raw_flag, bool):
            msg = f"public(issue_csrf_cookie=...) requires a strict bool, got {type(raw_flag).__name__}"
            raise ImproperConfigurationError(msg)


@final
class ExcludePolicy(AuthenticationPolicy, frozen=True, gc=False):
    """Authentication policy bypassing authentication while leaving CSRF handling untouched."""


class MechanismRequirement(msgspec.Struct, frozen=True, gc=False):
    """Single named authentication mechanism requirement with optional required scopes."""

    name: str
    scopes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate the mechanism name and deduplicate required scopes."""
        raw_name: Any = self.name
        if not isinstance(raw_name, str) or not raw_name.strip() or raw_name != raw_name.strip():
            msg = f"MechanismRequirement.name must be a non-empty trimmed string, got {raw_name!r}"
            raise ImproperConfigurationError(msg)
        raw_scopes: Any = self.scopes
        if isinstance(raw_scopes, str) or not isinstance(raw_scopes, tuple):
            msg = f"MechanismRequirement.scopes must be a tuple of strings, got {type(raw_scopes).__name__}"
            raise ImproperConfigurationError(msg)
        normalized_scopes: list[str] = []
        for item in raw_scopes:
            raw_item: Any = item
            if not isinstance(raw_item, str) or not raw_item.strip():
                msg = f"MechanismRequirement scope must be a non-empty string, got {raw_item!r}"
                raise ImproperConfigurationError(msg)
            normalized_scopes.append(raw_item)
        deduped = tuple(dict.fromkeys(normalized_scopes))
        if deduped != self.scopes:
            msgspec.structs.force_setattr(self, "scopes", deduped)


@final
class MechanismPolicy(AuthenticationPolicy, frozen=True, gc=False, kw_only=True):
    """Authentication policy requiring one, all, or at least N authentication mechanisms."""

    mode: MechanismPolicyMode = "required"
    requirements: tuple[MechanismRequirement, ...] = ()
    minimum: int = 1

    def __post_init__(self) -> None:
        """Validate mechanism mode, uniqueness, and threshold invariants."""
        raw_mode: Any = self.mode
        if raw_mode not in {"required", "any_of", "all_of", "at_least"}:
            msg = f"Unsupported MechanismPolicy mode {raw_mode!r}"
            raise ImproperConfigurationError(msg)
        raw_min: Any = self.minimum
        if not isinstance(raw_min, int) or isinstance(raw_min, bool) or raw_min < 1:
            msg = f"MechanismPolicy.minimum must be a positive integer, got {raw_min!r}"
            raise ImproperConfigurationError(msg)
        seen_names: set[str] = set()
        for req in self.requirements:
            raw_req: Any = req
            if not isinstance(raw_req, MechanismRequirement):
                msg = f"MechanismPolicy.requirements must contain MechanismRequirement items, got {type(raw_req).__name__}"
                raise ImproperConfigurationError(msg)
            if raw_req.name in seen_names:
                msg = f"Duplicate authentication mechanism {raw_req.name!r} in policy"
                raise ImproperConfigurationError(msg)
            seen_names.add(raw_req.name)

        count = len(self.requirements)
        if self.mode == "required":
            expected_min = 1 if count == 0 else count
            if self.minimum != expected_min:
                msg = f"required() policy minimum must be {expected_min}, got {self.minimum}"
                raise ImproperConfigurationError(msg)
        elif self.mode == "any_of":
            if count == 0:
                msg = "any_of() requires at least one mechanism"
                raise ImproperConfigurationError(msg)
            if self.minimum != 1:
                msg = f"any_of() policy minimum must be 1, got {self.minimum}"
                raise ImproperConfigurationError(msg)
        elif self.mode == "all_of":
            if count == 0:
                msg = "all_of() requires at least one mechanism"
                raise ImproperConfigurationError(msg)
            if self.minimum != count:
                msg = f"all_of() policy minimum must equal {count}, got {self.minimum}"
                raise ImproperConfigurationError(msg)
        elif count == 0 or self.minimum > count:
            msg = f"at_least() count must be between 1 and {count}, got {self.minimum}"
            raise ImproperConfigurationError(msg)


@final
class OptionalPolicy(AuthenticationPolicy, frozen=True, gc=False, kw_only=True):
    """Authentication policy authenticating when credentials are presented without requiring them."""

    policy: MechanismPolicy

    def __post_init__(self) -> None:
        """Reject nested optional(), public(), exclude(), or non-mechanism policies."""
        raw_policy: Any = self.policy
        if isinstance(raw_policy, OptionalPolicy):
            msg = "optional() cannot wrap another optional() policy"
            raise ImproperConfigurationError(msg)
        if isinstance(raw_policy, PublicPolicy):
            msg = "optional() cannot wrap public()"
            raise ImproperConfigurationError(msg)
        if isinstance(raw_policy, ExcludePolicy):
            msg = "optional() cannot wrap exclude()"
            raise ImproperConfigurationError(msg)
        if not isinstance(raw_policy, MechanismPolicy):
            msg = f"optional() requires a MechanismPolicy, got {type(raw_policy).__name__}"
            raise ImproperConfigurationError(msg)


class PresentedCredential[T](msgspec.Struct, frozen=True, gc=False):
    """Raw credential extracted from a request transport slot before verification."""

    value: T
    slot: str = ""
    mechanism: str = ""


class Authenticated[T](msgspec.Struct, frozen=True, gc=False):
    """Successful authentication outcome carrying a principal, evidence, and optional credential restrictions."""

    principal: T
    evidence: AuthenticationEvidence | None = None
    restrictions: tuple[CredentialRestrictions, ...] = ()


class InvalidCredentials(msgspec.Struct, frozen=True, gc=False):
    """Terminal authentication rejection indicating presented credentials failed verification."""

    code: str = "invalid_credentials"
    detail: str | None = None


class VerificationUnavailable(msgspec.Struct, frozen=True, gc=False):
    """Fail-closed authentication outcome indicating an upstream verification dependency is unavailable."""

    code: str = "verification_unavailable"
    retry_after: int | None = None
    detail: str | None = None

    def __post_init__(self) -> None:
        """Validate optional retry_after delay is a non-negative integer."""
        if self.retry_after is not None:
            raw_retry: Any = self.retry_after
            if not isinstance(raw_retry, int) or isinstance(raw_retry, bool) or raw_retry < 0:
                msg = f"VerificationUnavailable.retry_after must be a non-negative integer, got {raw_retry!r}"
                raise ImproperConfigurationError(msg)


class AuthenticationMechanism(msgspec.Struct, frozen=True, gc=False):
    """Descriptor for a registered authentication mechanism participating in layered policies."""

    name: str
    authenticate: Callable[..., Any]
    session_capable: bool = False
    header_credential: bool = False
    participates_by_default: bool = True
    security_scheme: dict[str, Any] | None = None
    security_scheme_name: str | None = None
    security_scheme_in: str | None = None

    def __post_init__(self) -> None:
        """Validate mechanism invariants including session/header mutual exclusion and OpenAPI scheme consistency."""
        raw_name: Any = self.name
        if not isinstance(raw_name, str) or not raw_name.strip() or raw_name != raw_name.strip():
            msg = f"AuthenticationMechanism.name must be a non-empty trimmed string, got {raw_name!r}"
            raise ImproperConfigurationError(msg)
        raw_auth: Any = self.authenticate
        if not callable(raw_auth):
            msg = f"AuthenticationMechanism {self.name!r} authenticate must be callable"
            raise ImproperConfigurationError(msg)
        for flag_name in ("session_capable", "header_credential", "participates_by_default"):
            raw_flag: Any = getattr(self, flag_name)
            if not isinstance(raw_flag, bool):
                msg = f"AuthenticationMechanism.{flag_name} must be a strict bool, got {type(raw_flag).__name__}"
                raise ImproperConfigurationError(msg)
        if self.session_capable and self.header_credential:
            msg = (
                f"AuthenticationMechanism {self.name!r} cannot set both session_capable=True and header_credential=True"
            )
            raise ImproperConfigurationError(msg)
        if self.header_credential and _is_cookie_openapi_scheme(self.security_scheme, self.security_scheme_in):
            msg = (
                f"AuthenticationMechanism {self.name!r} with header_credential=True "
                "cannot declare a cookie OpenAPI security scheme"
            )
            raise ImproperConfigurationError(msg)


class SecurityRuntimePlan(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Compiled route-level authentication and CSRF execution plan stored under ``RUNTIME_PLAN_OPT_KEY``."""

    policy: AuthenticationPolicy
    csrf_required: bool = False
    issue_csrf_cookie: bool = False
    csrf_exempt_header_credentials: bool = False
    alternatives: tuple[tuple[MechanismRequirement, ...], ...] = ()
    policy_fingerprint: str = ""
    is_public: bool = False
    is_excluded: bool = False
    is_optional: bool = False


def public(*, issue_csrf_cookie: bool = False) -> PublicPolicy:
    """Declare a route as publicly accessible without authentication."""
    return PublicPolicy(issue_csrf_cookie=issue_csrf_cookie)


def exclude() -> ExcludePolicy:
    """Declare a route as excluded from authentication without altering CSRF handling."""
    return ExcludePolicy()


def mechanism(name: str, *scopes: str) -> MechanismRequirement:
    """Construct a named authentication mechanism requirement with optional scopes."""
    return MechanismRequirement(name=name, scopes=scopes)


def required(*requirements: str | MechanismRequirement) -> MechanismPolicy:
    """Require any default-participating mechanism, or all explicitly named mechanisms."""
    coerced = _coerce_requirements(requirements, allow_empty=True, caller="required")
    minimum = 1 if not coerced else len(coerced)
    return MechanismPolicy(mode="required", requirements=coerced, minimum=minimum)


def any_of(*requirements: str | MechanismRequirement) -> MechanismPolicy:
    """Require at least one of the specified authentication mechanisms."""
    coerced = _coerce_requirements(requirements, allow_empty=False, caller="any_of")
    return MechanismPolicy(mode="any_of", requirements=coerced, minimum=1)


def all_of(*requirements: str | MechanismRequirement) -> MechanismPolicy:
    """Require every specified authentication mechanism to succeed for the same subject."""
    coerced = _coerce_requirements(requirements, allow_empty=False, caller="all_of")
    return MechanismPolicy(mode="all_of", requirements=coerced, minimum=len(coerced))


def at_least(count: int, *requirements: str | MechanismRequirement) -> MechanismPolicy:
    """Require at least ``count`` of the specified authentication mechanisms."""
    raw_count: Any = count
    if not isinstance(raw_count, int) or isinstance(raw_count, bool):
        msg = f"at_least() count must be an integer, got {type(raw_count).__name__}"
        raise ImproperConfigurationError(msg)
    coerced = _coerce_requirements(requirements, allow_empty=False, caller="at_least")
    if count < 1 or count > len(coerced):
        msg = f"at_least() count must be between 1 and {len(coerced)}, got {count}"
        raise ImproperConfigurationError(msg)
    return MechanismPolicy(mode="at_least", requirements=coerced, minimum=count)


def optional(policy: AuthenticationPolicy) -> OptionalPolicy:
    """Wrap a MechanismPolicy so authentication runs when credentials are present without failing if absent."""
    if isinstance(policy, OptionalPolicy):
        msg = "optional() cannot wrap another optional() policy"
        raise ImproperConfigurationError(msg)
    if isinstance(policy, PublicPolicy):
        msg = "optional() cannot wrap public()"
        raise ImproperConfigurationError(msg)
    if isinstance(policy, ExcludePolicy):
        msg = "optional() cannot wrap exclude()"
        raise ImproperConfigurationError(msg)
    if not isinstance(policy, MechanismPolicy):
        msg = f"optional() requires a MechanismPolicy, got {type(policy).__name__}"
        raise ImproperConfigurationError(msg)
    return OptionalPolicy(policy=policy)


def _coerce_requirements(
    requirements: tuple[str | MechanismRequirement, ...],
    *,
    allow_empty: bool,
    caller: str,
) -> tuple[MechanismRequirement, ...]:
    """Validate and coerce raw mechanism names or MechanismRequirement items."""
    if not requirements and not allow_empty:
        msg = f"{caller}() requires at least one mechanism name or MechanismRequirement"
        raise ImproperConfigurationError(msg)
    coerced: list[MechanismRequirement] = []
    for item in requirements:
        raw_item: Any = item
        if isinstance(raw_item, MechanismRequirement):
            coerced.append(raw_item)
        elif isinstance(raw_item, str):
            coerced.append(MechanismRequirement(name=raw_item))
        else:
            msg = f"{caller}() expects mechanism names (str) or MechanismRequirement, got {type(raw_item).__name__}"
            raise ImproperConfigurationError(msg)
    return tuple(coerced)


def _is_cookie_openapi_scheme(
    security_scheme: Mapping[str, Any] | None,
    security_scheme_in: str | None,
) -> bool:
    """Return True when an OpenAPI security scheme configuration declares cookie transport."""
    if isinstance(security_scheme_in, str) and security_scheme_in.strip().lower() == "cookie":
        return True
    if isinstance(security_scheme, Mapping):
        for key in ("in", "security_scheme_in"):
            raw_in = security_scheme.get(key)
            if isinstance(raw_in, str) and raw_in.strip().lower() == "cookie":
                return True
    return False
