"""Authentication mechanism selection, verification, and principal resolution."""

import inspect
import logging
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra._vertebra import Headers, Request
from vertebra.framework.cookies import find_cookie
from vertebra.framework.exceptions import NotAuthorizedException, ServiceUnavailableException
from vertebra.framework.security.policy import (
    Authenticated,
    AuthenticationMechanism,
    InvalidCredentials,
    MechanismRequirement,
    SecurityRuntimePlan,
    VerificationUnavailable,
)
from vertebra.framework.security.principal import (
    AuthenticationEvidence,
    AuthorizationSnapshot,
    CredentialRestrictions,
    JWKSUnavailableError,
    NoCredentials,
    Principal,
    SecurityContext,
)
from vertebra.framework.security.surface import (
    _decode_request_raw_path,
    _forwarded_hop,
    _matches_excluded_path,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from vertebra.di import DependencyKey, Provider
    from vertebra.framework.security.plugin.core import SecurityPlugin

__all__ = (
    "_is_async_callable",
    "_ordered_participant_names",
    "_provider_takes_request",
    "_resolver_takes_request",
    "apply_authorization_resolver_async",
    "apply_authorization_resolver_sync",
    "apply_identity_resolver_async",
    "apply_identity_resolver_sync",
    "authenticate_bearer_async",
    "authenticate_bearer_sync",
    "authenticate_cookie_jwt_async",
    "authenticate_cookie_jwt_sync",
    "authenticate_iap_by_name",
    "challenge_headers",
    "collect_guard_security_keys",
    "enforce_security_epoch_async",
    "evaluate_mechanisms_async",
    "evaluate_mechanisms_sync",
    "extract_client_ip",
    "materialize_headers",
    "read_request_context",
    "resolve_hmac_principal",
    "resolve_iap_principal",
    "resolve_principal_async",
    "resolve_principal_sync",
    "run_mechanism_async",
    "run_mechanism_sync",
    "select_alternative",
    "synthetic_evidence",
    "verify_security_epoch_async",
)

_logger = logging.getLogger(__name__)
_PRESENTED_MECHANISMS_STATE_KEY: Final[str] = "_vertebra_presented_mechanisms"
type _HeadersLike = Mapping[str, str] | Headers


def evaluate_mechanisms_sync(
    plugin: "SecurityPlugin",
    request: Request,
    *,
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None,
    plan: SecurityRuntimePlan | None,
) -> tuple[Principal[Any] | None, tuple[AuthenticationEvidence, ...], tuple[CredentialRestrictions, ...]]:
    alternatives, participant_names = _resolve_plan_participants(plugin, plan)
    outcomes: dict[str, Authenticated[Any] | InvalidCredentials | NoCredentials] = {}
    presented: set[str] = set()
    any_invalid = False

    for name in participant_names:
        mech = plugin._mechanisms_by_name.get(name)
        if mech is None:
            continue
        outcome = run_mechanism_sync(plugin, mech, request, headers=headers, excluded=excluded, raw_path=raw_path)
        if _record_mechanism_outcome(name, outcome, outcomes, presented):
            any_invalid = True

    request.state[_PRESENTED_MECHANISMS_STATE_KEY] = frozenset(presented)
    return select_alternative(plugin, alternatives, outcomes, any_invalid=any_invalid, excluded=excluded, plan=plan)


async def evaluate_mechanisms_async(
    plugin: "SecurityPlugin",
    request: Request,
    *,
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None,
    plan: SecurityRuntimePlan | None,
) -> tuple[Principal[Any] | None, tuple[AuthenticationEvidence, ...], tuple[CredentialRestrictions, ...]]:
    alternatives, participant_names = _resolve_plan_participants(plugin, plan)
    outcomes: dict[str, Authenticated[Any] | InvalidCredentials | NoCredentials] = {}
    presented: set[str] = set()
    any_invalid = False

    for name in participant_names:
        mech = plugin._mechanisms_by_name.get(name)
        if mech is None:
            continue
        outcome = await run_mechanism_async(
            plugin,
            mech,
            request,
            headers=headers,
            excluded=excluded,
            raw_path=raw_path,
        )
        if _record_mechanism_outcome(name, outcome, outcomes, presented):
            any_invalid = True

    request.state[_PRESENTED_MECHANISMS_STATE_KEY] = frozenset(presented)
    return select_alternative(plugin, alternatives, outcomes, any_invalid=any_invalid, excluded=excluded, plan=plan)


def run_mechanism_sync(
    plugin: "SecurityPlugin",
    mech: AuthenticationMechanism,
    request: Request,
    *,
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None,
) -> Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable:
    if mech.authenticate is plugin._builtin_bearer_placeholder:
        return authenticate_bearer_sync(plugin, headers, excluded)
    if mech.authenticate is plugin._builtin_cookie_jwt_placeholder:
        return authenticate_cookie_jwt_sync(plugin, request, excluded)
    if mech.authenticate is plugin._builtin_iap_placeholder:
        return authenticate_iap_by_name(plugin, mech.name, headers, excluded, raw_path)
    try:
        raw = mech.authenticate(request)
    except NoCredentials:
        return NoCredentials()
    except NotAuthorizedException as exc:
        return InvalidCredentials(detail=str(exc))
    except ServiceUnavailableException:
        raise
    return _normalize_mechanism_result(raw, mech.name)


async def run_mechanism_async(
    plugin: "SecurityPlugin",
    mech: AuthenticationMechanism,
    request: Request,
    *,
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None,
) -> Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable:
    if mech.authenticate is plugin._builtin_bearer_placeholder:
        return await authenticate_bearer_async(plugin, headers, excluded)
    if mech.authenticate is plugin._builtin_cookie_jwt_placeholder:
        return await authenticate_cookie_jwt_async(plugin, request, excluded)
    if mech.authenticate is plugin._builtin_iap_placeholder:
        iap_entry = plugin._iap_sources_by_name.get(mech.name)
        if iap_entry is None or iap_entry[1] not in headers:
            return NoCredentials()
        return await run_sync(authenticate_iap_by_name, plugin, mech.name, headers, excluded, raw_path)
    try:
        raw = mech.authenticate(request)
        if inspect.isawaitable(raw):
            raw = await raw
    except NoCredentials:
        return NoCredentials()
    except NotAuthorizedException as exc:
        return InvalidCredentials(detail=str(exc))
    except ServiceUnavailableException:
        raise
    return _normalize_mechanism_result(raw, mech.name)


def authenticate_bearer_sync(
    plugin: "SecurityPlugin",
    headers: _HeadersLike,
    excluded: bool,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    if plugin._config.epoch_store is not None:
        msg = "SecurityPlugin with epoch_store configured requires async authentication"
        raise ImproperConfigurationError(msg)
    auth_header = _last_header_value(headers, "authorization")
    if not auth_header:
        return NoCredentials()
    return _verify_jwt_sync(
        plugin,
        auth_header=auth_header,
        excluded=excluded,
        mechanism="bearer",
        slot="authorization.bearer",
    )


async def authenticate_bearer_async(
    plugin: "SecurityPlugin",
    headers: _HeadersLike,
    excluded: bool,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    auth_header = _last_header_value(headers, "authorization")
    if not auth_header:
        return NoCredentials()
    return await _verify_jwt_async(
        plugin,
        auth_header=auth_header,
        excluded=excluded,
        mechanism="bearer",
        slot="authorization.bearer",
        preserve_auth_detail=True,
    )


def authenticate_cookie_jwt_sync(
    plugin: "SecurityPlugin",
    request: Request,
    excluded: bool,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    if plugin._config.epoch_store is not None:
        msg = "SecurityPlugin with epoch_store configured requires async authentication"
        raise ImproperConfigurationError(msg)
    token_cookies = plugin._config.token_cookies
    if token_cookies is None:
        return NoCredentials()
    raw_token = find_cookie(request.headers.get_all("cookie"), token_cookies.access_cookie_name)
    if not raw_token:
        return NoCredentials()
    return _verify_jwt_sync(
        plugin,
        raw_token=raw_token,
        excluded=excluded,
        mechanism="jwt_cookie",
        slot="cookie",
    )


async def authenticate_cookie_jwt_async(
    plugin: "SecurityPlugin",
    request: Request,
    excluded: bool,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    token_cookies = plugin._config.token_cookies
    if token_cookies is None:
        return NoCredentials()
    raw_token = find_cookie(request.headers.get_all("cookie"), token_cookies.access_cookie_name)
    if not raw_token:
        return NoCredentials()
    return await _verify_jwt_async(
        plugin,
        raw_token=raw_token,
        excluded=excluded,
        mechanism="jwt_cookie",
        slot="cookie",
        preserve_auth_detail=False,
    )


async def verify_security_epoch_async(plugin: "SecurityPlugin", principal: Principal[Any]) -> bool:
    """Validate ``principal`` against ``SecurityConfig.epoch_store``, failing closed on errors."""
    epoch_store = plugin._config.epoch_store
    if epoch_store is None:
        return True
    subject = principal.subject.strip()
    if not subject:
        return False
    raw_token_epoch = principal.claims.get("se")
    if type(raw_token_epoch) is not int or raw_token_epoch < 0:
        return False
    try:
        authoritative_epoch = await epoch_store.current_epoch(subject)
    except ServiceUnavailableException:
        raise
    except Exception as exc:
        _logger.exception("Security epoch lookup failed for subject %r", subject)
        msg = "Security epoch store is unavailable"
        raise ServiceUnavailableException(msg) from exc
    if type(authoritative_epoch) is not int or authoritative_epoch < 0:
        msg = "Security epoch store returned an invalid epoch value"
        raise ServiceUnavailableException(msg)
    return raw_token_epoch >= authoritative_epoch


async def enforce_security_epoch_async(
    plugin: "SecurityPlugin",
    principal: Principal[Any],
    *,
    excluded: bool,
) -> Principal[Any] | None:
    """Return ``principal`` when its epoch is valid, ``None`` when excluded, else raise HTTP 401."""
    if await verify_security_epoch_async(plugin, principal):
        return principal
    if excluded:
        return None
    raise NotAuthorizedException(
        "Invalid authentication credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )


def authenticate_iap_by_name(
    plugin: "SecurityPlugin",
    mech_name: str,
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    entry = plugin._iap_sources_by_name.get(mech_name)
    if entry is None:
        return NoCredentials()
    _name, header_name, source = entry
    if header_name not in headers:
        return NoCredentials()
    identity_req = plugin._identity_request_type(headers=_ensure_iap_headers(plugin, headers), raw_path=raw_path)
    try:
        identity = source.resolve(identity_req)
    except NoCredentials:
        return NoCredentials()
    if identity is None:
        return NoCredentials() if excluded else InvalidCredentials(detail="Invalid IAP assertion")
    if not identity.is_authenticated:
        return NoCredentials()
    principal = _principal_from_iap_identity(identity)
    return Authenticated(
        principal=principal,
        evidence=AuthenticationEvidence(mechanism=mech_name, slot=header_name),
    )


def select_alternative(
    plugin: "SecurityPlugin",
    alternatives: tuple[tuple[MechanismRequirement, ...], ...],
    outcomes: Mapping[str, Authenticated[Any] | InvalidCredentials | NoCredentials],
    *,
    any_invalid: bool,
    excluded: bool,
    plan: SecurityRuntimePlan | None,
) -> tuple[Principal[Any] | None, tuple[AuthenticationEvidence, ...], tuple[CredentialRestrictions, ...]]:
    for alt in alternatives:
        if not alt:
            continue
        matched_results: list[Authenticated[Any]] = []
        satisfied = True
        expected_subject: str | None = None
        for req in alt:
            outcome = outcomes.get(req.name)
            if not isinstance(outcome, Authenticated):
                satisfied = False
                break
            principal = outcome.principal
            if not isinstance(principal, Principal) or not principal.is_authenticated:
                satisfied = False
                break
            if req.scopes and not frozenset(req.scopes).issubset(principal.scopes):
                satisfied = False
                break
            if expected_subject is None:
                expected_subject = principal.subject
            elif principal.subject != expected_subject:
                satisfied = False
                break
            matched_results.append(outcome)
        if satisfied and matched_results:
            primary = matched_results[0].principal
            evidences: list[AuthenticationEvidence] = []
            restrictions: list[CredentialRestrictions] = []
            for res in matched_results:
                if res.evidence is not None:
                    evidences.append(res.evidence)
                restrictions.extend(res.restrictions)
            return primary, tuple(evidences), tuple(restrictions)

    if any_invalid and not excluded:
        raise NotAuthorizedException("Invalid authentication credentials", headers=challenge_headers(plugin))
    if plan is not None and not plan.is_optional and not excluded:
        raise NotAuthorizedException("Authentication required", headers=challenge_headers(plugin))
    return None, (), ()


def challenge_headers(plugin: "SecurityPlugin") -> dict[str, str] | None:
    if plugin._jwt_auth is not None or plugin._jwks_verifier is not None or "bearer" in plugin._mechanisms_by_name:
        return {"WWW-Authenticate": "Bearer"}
    return None


def synthetic_evidence(
    plugin: "SecurityPlugin",
    principal: Principal[Any] | None,
    headers: _HeadersLike,
) -> tuple[AuthenticationEvidence, ...]:
    if principal is None or not principal.is_authenticated:
        return ()
    for iap_name, header_name, _src in plugin._iap_sources:
        if header_name in headers:
            return (AuthenticationEvidence(mechanism=iap_name, slot=header_name),)
    if "authorization" in headers:
        return (AuthenticationEvidence(mechanism="bearer", slot="authorization.bearer"),)
    return ()


def apply_identity_resolver_sync(
    plugin: "SecurityPlugin",
    principal: Principal[Any] | None,
    request: Request,
) -> Principal[Any] | None:
    resolver = plugin._config.identity_resolver
    if resolver is None or principal is None or not principal.is_authenticated:
        return principal
    resolved = resolver(principal, request) if plugin._identity_resolver_takes_request else resolver(principal)
    return _coerce_resolved_identity(principal, resolved)


async def apply_identity_resolver_async(
    plugin: "SecurityPlugin",
    principal: Principal[Any] | None,
    request: Request,
) -> Principal[Any] | None:
    resolver = plugin._config.identity_resolver
    if resolver is None or principal is None or not principal.is_authenticated:
        return principal
    resolved = resolver(principal, request) if plugin._identity_resolver_takes_request else resolver(principal)
    if inspect.isawaitable(resolved):
        resolved = await resolved
    return _coerce_resolved_identity(principal, resolved)


def apply_authorization_resolver_sync(
    plugin: "SecurityPlugin",
    principal: Principal[Any] | None,
    request: Request,
) -> AuthorizationSnapshot | None:
    resolver = plugin._config.authorization_resolver
    if resolver is None or principal is None or not principal.is_authenticated:
        return None
    resolved = resolver(principal, request) if plugin._authorization_resolver_takes_request else resolver(principal)
    return _coerce_authorization_snapshot(resolved)


async def apply_authorization_resolver_async(
    plugin: "SecurityPlugin",
    principal: Principal[Any] | None,
    request: Request,
) -> AuthorizationSnapshot | None:
    resolver = plugin._config.authorization_resolver
    if resolver is None or principal is None or not principal.is_authenticated:
        return None
    resolved = resolver(principal, request) if plugin._authorization_resolver_takes_request else resolver(principal)
    if inspect.isawaitable(resolved):
        resolved = await resolved
    return _coerce_authorization_snapshot(resolved)


def extract_client_ip(plugin: "SecurityPlugin", request: Request) -> str:
    """Extract the trusted client IP from ``x-forwarded-for`` or ``request.client`` without copying headers."""
    peer = getattr(request, "client", None)
    peer_ip = peer[0] if isinstance(peer, tuple) and peer and isinstance(peer[0], str) and peer[0] else "127.0.0.1"
    forwarded = request.headers.get_all("x-forwarded-for")
    if forwarded:
        return _forwarded_hop(forwarded, plugin._client_hops) or peer_ip
    return peer_ip


def materialize_headers(plugin: "SecurityPlugin", request: Request) -> dict[str, str]:
    """Materialize a populated lowercased header dict (``LoweredHeaders`` when IAP is active)."""
    if plugin._lowered_headers_type is not None:
        return cast("dict[str, str]", plugin._lowered_headers_type.from_pairs(request.headers.items(), lowered=True))
    return request.headers_dict()


def read_request_context(plugin: "SecurityPlugin", request: Request) -> tuple[_HeadersLike, str, bool, str | None]:
    """Extract request header view, trusted client IP, exclusion status, and ASCII raw path without copying headers."""
    client_ip = extract_client_ip(plugin, request)
    excluded = _matches_excluded_path(request.path, plugin._exclude_patterns)
    raw_path = _decode_request_raw_path(request)
    return request.headers, client_ip, excluded, raw_path


def resolve_principal_sync(
    plugin: "SecurityPlugin",
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None = None,
) -> Principal | None:
    """Verify inbound IAP or HMAC JWT headers synchronously and return a Principal."""
    if plugin._iap_sources:
        iap_principal = resolve_iap_principal(plugin, headers, excluded, raw_path)
        if iap_principal is not None:
            return iap_principal
    return resolve_hmac_principal(plugin, _last_header_value(headers, "authorization"), excluded)


async def resolve_principal_async(
    plugin: "SecurityPlugin",
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None = None,
) -> Principal | None:
    """Verify inbound IAP, JWKS, or HMAC JWT headers asynchronously and return a Principal.

    IAP verification can fetch signing keys over blocking I/O, so it runs on a worker thread.
    A mechanism signalling ``NoCredentials`` (or returning an identity with no authenticated
    subject) falls through to the next configured mechanism or Bearer verification.
    """
    if plugin._iap_sources and any(header_name in headers for _name, header_name, _src in plugin._iap_sources):
        iap_principal = await run_sync(resolve_iap_principal, plugin, headers, excluded, raw_path)
        if iap_principal is not None:
            return iap_principal

    auth_header = _last_header_value(headers, "authorization")
    if not auth_header:
        return None
    outcome = await _verify_jwt_async(
        plugin,
        auth_header=auth_header,
        excluded=excluded,
        mechanism="bearer",
        slot="authorization.bearer",
        preserve_auth_detail=True,
    )
    if isinstance(outcome, Authenticated):
        return outcome.principal
    if isinstance(outcome, InvalidCredentials) and not excluded:
        raise NotAuthorizedException(
            outcome.detail or "Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return None


def resolve_iap_principal(
    plugin: "SecurityPlugin",
    headers: _HeadersLike,
    excluded: bool,
    raw_path: str | None = None,
) -> Principal | None:
    """Verify presented IAP assertion headers in order, falling through on ``NoCredentials``."""
    if not plugin._iap_sources:
        return None
    identity_req: Any = None
    for _name, header_name, source in plugin._iap_sources:
        if header_name not in headers:
            continue
        if identity_req is None:
            identity_req = plugin._identity_request_type(
                headers=_ensure_iap_headers(plugin, headers), raw_path=raw_path
            )
        try:
            identity = source.resolve(identity_req)
        except NoCredentials:
            continue
        if identity is None:
            if excluded:
                return None
            raise NotAuthorizedException("Invalid IAP assertion")
        if not identity.is_authenticated:
            continue
        return _principal_from_iap_identity(identity)
    return None


def resolve_hmac_principal(plugin: "SecurityPlugin", auth_header: str | None, excluded: bool) -> Principal | None:
    """Verify a bearer token with the HMAC guard, applying SecurityConfig issuer and audience it lacks."""
    guard = plugin._jwt_auth
    if guard is None:
        return None
    try:
        authenticated = guard.verify_header(auth_header, issuer=plugin._hmac_issuer, audience=plugin._hmac_audience)
    except (ValueError, NotAuthorizedException) as exc:
        if excluded:
            return None
        if isinstance(exc, NotAuthorizedException):
            raise
        raise NotAuthorizedException(
            "Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc
    return Principal.from_jwt(authenticated) if authenticated is not None else None


def _resolve_plan_participants(
    plugin: "SecurityPlugin",
    plan: SecurityRuntimePlan | None,
) -> tuple[tuple[tuple[MechanismRequirement, ...], ...], tuple[str, ...]]:
    if plan is not None and plan.alternatives:
        names = plan.participant_names or _ordered_participant_names(plan.alternatives, plugin._mechanisms)
        return plan.alternatives, names
    return plugin._default_alternatives, plugin._default_participant_names


def _record_mechanism_outcome(
    name: str,
    outcome: Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable,
    outcomes: dict[str, Authenticated[Any] | InvalidCredentials | NoCredentials],
    presented: set[str],
) -> bool:
    if isinstance(outcome, VerificationUnavailable):
        hdrs = {"Retry-After": str(outcome.retry_after)} if outcome.retry_after is not None else None
        raise ServiceUnavailableException(outcome.detail or "Authentication verification unavailable", headers=hdrs)
    if isinstance(outcome, Authenticated):
        presented.add(name)
        outcomes[name] = outcome
        return False
    if isinstance(outcome, InvalidCredentials):
        presented.add(name)
        outcomes[name] = outcome
        return True
    outcomes[name] = NoCredentials()
    return False


def _ensure_iap_headers(plugin: "SecurityPlugin", headers: _HeadersLike) -> dict[str, str]:
    if isinstance(headers, dict):
        return headers
    if plugin._lowered_headers_type is not None:
        return cast("dict[str, str]", plugin._lowered_headers_type.from_pairs(headers.items(), lowered=True))
    return dict(headers.items())


async def _finalize_async_jwt(
    plugin: "SecurityPlugin",
    authenticated: Any,
    *,
    excluded: bool,
    mechanism: str,
    slot: str,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    principal = Principal.from_jwt(authenticated)
    if not await verify_security_epoch_async(plugin, principal):
        return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
    return Authenticated(principal=principal, evidence=AuthenticationEvidence(mechanism=mechanism, slot=slot))


def _verify_jwt_sync(
    plugin: "SecurityPlugin",
    *,
    auth_header: str | None = None,
    raw_token: str | None = None,
    excluded: bool,
    mechanism: str,
    slot: str,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    guard = plugin._jwt_auth
    if guard is None:
        return NoCredentials()
    try:
        authenticated = (
            guard.verify_header(auth_header, issuer=plugin._hmac_issuer, audience=plugin._hmac_audience)
            if auth_header is not None
            else guard.verify_token(raw_token or "", issuer=plugin._hmac_issuer, audience=plugin._hmac_audience)
        )
    except (ValueError, NotAuthorizedException):
        return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
    if authenticated is None:
        return NoCredentials()
    return Authenticated(
        principal=Principal.from_jwt(authenticated),
        evidence=AuthenticationEvidence(mechanism=mechanism, slot=slot),
    )


async def _verify_jwt_async(
    plugin: "SecurityPlugin",
    *,
    auth_header: str | None = None,
    raw_token: str | None = None,
    excluded: bool,
    mechanism: str,
    slot: str,
    preserve_auth_detail: bool,
) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
    jwks_rejection: Exception | None = None
    revocation = plugin._config.revocation_store
    if plugin._jwks_verifier is not None:
        verifier = plugin._jwks_verifier
        try:
            jwks_fn = verifier.verify_header if auth_header is not None else verifier.verify_token
            authenticated = await jwks_fn(
                auth_header if auth_header is not None else (raw_token or ""),
                issuer=plugin._jwks_issuer,
                audience=plugin._jwks_audience,
                revocation=revocation,
            )
            if authenticated is not None:
                return await _finalize_async_jwt(
                    plugin, authenticated, excluded=excluded, mechanism=mechanism, slot=slot
                )
        except (JWKSUnavailableError, ServiceUnavailableException):
            raise
        except NotAuthorizedException as exc:
            if plugin._jwt_auth is None:
                detail = str(exc) if preserve_auth_detail else "Invalid authentication credentials"
                return NoCredentials() if excluded else InvalidCredentials(detail=detail)
            jwks_rejection = exc
        except ValueError as exc:
            jwks_rejection = exc

    if plugin._jwt_auth is not None:
        guard = plugin._jwt_auth
        value = auth_header if auth_header is not None else (raw_token or "")
        try:
            if guard.revocation is not None or revocation is not None:
                hmac_async = guard.verify_header_async if auth_header is not None else guard.verify_token_async
                authenticated = await hmac_async(
                    value, issuer=plugin._hmac_issuer, audience=plugin._hmac_audience, revocation=revocation
                )
            else:
                hmac_sync = guard.verify_header if auth_header is not None else guard.verify_token
                authenticated = hmac_sync(value, issuer=plugin._hmac_issuer, audience=plugin._hmac_audience)
            if authenticated is not None:
                return await _finalize_async_jwt(
                    plugin, authenticated, excluded=excluded, mechanism=mechanism, slot=slot
                )
        except ServiceUnavailableException:
            raise
        except NotAuthorizedException as exc:
            detail = str(exc) if preserve_auth_detail else "Invalid authentication credentials"
            return NoCredentials() if excluded else InvalidCredentials(detail=detail)
        except ValueError:
            return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")

    if jwks_rejection is not None and not excluded:
        detail = (
            str(jwks_rejection)
            if preserve_auth_detail and isinstance(jwks_rejection, NotAuthorizedException)
            else "Invalid authentication credentials"
        )
        return InvalidCredentials(detail=detail)
    return NoCredentials()


def _is_async_callable(obj: Any) -> bool:
    return obj is not None and is_coroutine_callable(obj)


def _principal_from_iap_identity(identity: Any) -> Principal[Any]:
    claims: dict[str, Any] = {}
    extra_claims = getattr(identity, "additional_claims", None)
    if isinstance(extra_claims, Mapping) and extra_claims:
        claims.update(extra_claims)
    for claim_field in ("identity_source", "workforce_identity", "iam_principal", "hd", "azp"):
        claim_val = getattr(identity, claim_field, None)
        if claim_val is not None:
            claims[claim_field] = claim_val
    subject = identity.user_id or getattr(identity, "iam_principal", None) or identity.email or ""
    return Principal(
        subject=subject,
        email=identity.email,
        tenant_id=identity.tenant_id,
        roles=frozenset(identity.roles),
        scopes=frozenset(identity.scopes),
        claims=claims,
    )


def _ordered_participant_names(
    alternatives: tuple[tuple[MechanismRequirement, ...], ...],
    mechanisms: tuple[AuthenticationMechanism, ...],
) -> tuple[str, ...]:
    needed = {req.name for alt in alternatives for req in alt}
    ordered = [mech.name for mech in mechanisms if mech.name in needed]
    for name in needed:
        if name not in ordered:
            ordered.append(name)
    return tuple(ordered)


def _normalize_mechanism_result(
    raw: Any,
    mech_name: str,
) -> Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable:
    if raw is None or isinstance(raw, NoCredentials):
        return NoCredentials()
    if isinstance(raw, (InvalidCredentials, VerificationUnavailable)):
        return raw
    if isinstance(raw, Authenticated):
        evidence = raw.evidence if raw.evidence is not None else AuthenticationEvidence(mechanism=mech_name)
        return Authenticated(
            principal=raw.principal,
            evidence=evidence,
            restrictions=raw.restrictions,
        )
    if isinstance(raw, Principal):
        return Authenticated(
            principal=raw,
            evidence=AuthenticationEvidence(mechanism=mech_name),
        )
    return InvalidCredentials(detail=f"Mechanism {mech_name!r} returned an unexpected result")


def _callable_accepts_positional(fn: Callable[..., Any] | None, *, min_positional: int, fallback: bool) -> bool:
    if fn is None:
        return False
    try:
        params = list(inspect.signature(fn).parameters.values())
    except (TypeError, ValueError):
        return fallback
    positional = sum(
        1 for p in params if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    )
    return any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in params) or positional >= min_positional


def _resolver_takes_request(resolver: Callable[..., Any] | None) -> bool:
    return _callable_accepts_positional(resolver, min_positional=2, fallback=True)


def _provider_takes_request(provider: Callable[..., Any] | None) -> bool:
    return _callable_accepts_positional(provider, min_positional=1, fallback=False)


def _coerce_resolved_identity(principal: Principal[Any], resolved: Any) -> Principal[Any]:
    if resolved is None:
        msg = "Authentication identity could not be resolved"
        raise NotAuthorizedException(msg)
    if isinstance(resolved, Principal):
        return resolved
    return msgspec.structs.replace(principal, user=resolved)


def collect_guard_security_keys(providers: "Mapping[DependencyKey, Provider]") -> "list[DependencyKey]":
    """Return the first non-seed security provider key consulted when evaluating security guards."""
    candidates: tuple[DependencyKey, ...] = (Principal, "principal")
    candidates = (SecurityContext, "security_context", *candidates)
    for key in candidates:
        provider = providers.get(key)
        if provider is not None and not provider.is_seed:
            return [key]
    return []


def _last_header_value(headers: _HeadersLike, name: str) -> str | None:
    """Return the last header value matching ``name`` for both native ``Headers`` and plain mappings."""
    if isinstance(headers, Headers):
        return headers.get_last(name)
    get_last = getattr(headers, "get_last", None)
    if callable(get_last):
        return cast("str | None", get_last(name))
    return headers.get(name)


def _coerce_authorization_snapshot(resolved: Any) -> AuthorizationSnapshot | None:
    if resolved is None:
        return None
    if isinstance(resolved, AuthorizationSnapshot):
        return resolved
    msg = f"authorization_resolver must return AuthorizationSnapshot or None, got {type(resolved).__name__}"
    raise TypeError(msg)
