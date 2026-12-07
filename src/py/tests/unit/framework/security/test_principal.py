"""Unit tests for Principal, SecurityContext, RBAC/ABAC guards, and security package exports."""

from __future__ import annotations

import hashlib
import hmac

import pytest

from vertebra.framework import security as security_mod
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    Guard,
    PermissionDeniedError,
    Principal,
    RateLimitGuard,
    SecurityContext,
    requires_capability,
    requires_role,
    requires_scope,
    requires_tenant,
)


def test_security_principal_and_guards() -> None:
    """Verify Principal and RBAC/ABAC guards (requires_role, requires_scope, requires_tenant, requires_capability)."""
    principal = Principal(
        subject="user-1",
        tenant_id="org-acme",
        roles=frozenset({"admin", "editor"}),
        scopes=frozenset({"items:read", "items:write"}),
        capabilities=frozenset({"approve_po"}),
    )
    ctx = SecurityContext(principal=principal)
    verified = ctx.enforce(
        requires_role("admin"),
        requires_scope("items:write"),
        requires_tenant("org-acme"),
        requires_capability("approve_po"),
    )
    assert verified.subject == "user-1"

    with pytest.raises(PermissionDeniedError):
        ctx.enforce(requires_role("superadmin"))


def test_guard_requires_and_security_middleware() -> None:
    """Verify compiled Guard.requires, CsrfMiddleware signed token validation, and RateLimitGuard token bucket."""
    principal = Principal(
        subject="admin-42",
        tenant_id="tenant-corp",
        roles=frozenset({"admin", "billing"}),
        scopes=frozenset({"finance:write"}),
        capabilities=frozenset({"reconcile"}),
    )
    ctx = SecurityContext(principal=principal)

    guard = Guard.requires(
        roles=("admin", "billing"),
        scopes=("finance:write",),
        capabilities=("reconcile",),
        tenants=("tenant-corp",),
    )
    assert ctx.enforce(guard).subject == "admin-42"

    failing_guard = Guard.requires(roles=("superadmin",))
    with pytest.raises(PermissionDeniedError):
        ctx.enforce(failing_guard)

    csrf = CsrfMiddleware(CsrfConfig(secret="test-secret"))
    token = csrf.generate_token()
    nonce, _, signature = token.rpartition(".")
    assert nonce
    assert signature == hmac.new(b"test-secret", nonce.encode("ascii"), hashlib.sha256).hexdigest()
    assert csrf.generate_token() != token
    assert csrf.verify_request("GET", {}, {}) is True
    assert csrf.verify_request("POST", {"x-csrf-token": token}, {"vtb_csrf": token}) is True
    assert csrf.verify_request("POST", {"x-csrf-token": "bad"}, {"vtb_csrf": token}) is False
    assert csrf.verify_request("POST", {}, {"vtb_csrf": token}) is False

    limiter = RateLimitGuard(capacity=2, refill_rate=2 / 60)
    assert limiter.allow("client-1") is True
    assert limiter.allow("client-1") is True
    assert limiter.allow("client-1") is False
    assert limiter.remaining("client-1") == 0
    assert limiter.reset_after("client-1") > 0.0
    assert limiter.allow("client-2") is True


_EXPECTED_SECURITY_EXPORTS: tuple[str, ...] = (
    "AUTH_OPT_KEY",
    "DEFAULT_RATE_LIMIT_POLICIES",
    "DEFAULT_STEP_UP_TTL",
    "LOGIN",
    "LOGIN_MFA",
    "MAXIMUM_CONNECT_TOKEN_TTL",
    "MAX_STEP_UP_TTL",
    "MFA_RECOVERY_CONSUME",
    "MFA_RECOVERY_REPLACE",
    "MFA_TOTP_ENROLL",
    "MFA_TOTP_REMOVE",
    "MFA_TOTP_VERIFY",
    "PASSKEY_ASSERT",
    "PASSKEY_AUTH_OPTIONS",
    "PASSKEY_REGISTER_OPTIONS",
    "PASSKEY_REGISTER_VERIFY",
    "PASSKEY_REMOVE",
    "PASSWORD_RESET",
    "PASSWORD_VERIFY",
    "RATE_LIMITED_OPERATIONS",
    "RECOVERY",
    "REFRESH_ROTATE",
    "REGISTRATION",
    "RESERVED_QUERY_PARAMETERS",
    "RUNTIME_PLAN_OPT_KEY",
    "VERIFICATION_CONSUME",
    "VERIFICATION_RESEND",
    "AESGCMSecretProtector",
    "AccessTokenRevocationStore",
    "AssuranceRequirement",
    "AssuranceTrait",
    "AuthSession",
    "Authenticated",
    "AuthenticatedPrincipal",
    "AuthenticationEvidence",
    "AuthenticationMechanism",
    "AuthenticationPolicy",
    "AuthorizationDecision",
    "AuthorizationPredicate",
    "AuthorizationSnapshot",
    "CSPMode",
    "CSPNonce",
    "ContentSecurityPolicy",
    "CredentialRestrictions",
    "CsrfConfig",
    "CsrfMiddleware",
    "CurrentUser",
    "ExcludePolicy",
    "FixedWindowOperationRateLimiter",
    "Guard",
    "IapConfig",
    "InvalidCredentials",
    "IssuedWebSocketConnectToken",
    "JWKSConfig",
    "JWKSUnavailableError",
    "JWKSVerifier",
    "JWTAuthGuard",
    "KVAccessTokenRevocationStore",
    "KVSessionStore",
    "KeyRing",
    "MCPSurfaceMiddleware",
    "MechanismPolicy",
    "MechanismRequirement",
    "MemoryAccessTokenRevocationStore",
    "MemoryRateLimitStore",
    "MemorySecurityEpochStore",
    "MemorySecurityEventSink",
    "MemorySessionStore",
    "MemoryStepUpStore",
    "MemoryWebSocketConnectTokenStore",
    "NoCredentials",
    "NoOpSecurityEventSink",
    "OidcInvokerGuard",
    "OperationRateLimitGuard",
    "OperationRateLimiter",
    "OptionalPolicy",
    "PermissionDeniedError",
    "PresentedCredential",
    "Principal",
    "ProtectedSecret",
    "PublicController",
    "PublicPolicy",
    "RateLimitAttempt",
    "RateLimitConfig",
    "RateLimitDecision",
    "RateLimitGuard",
    "RateLimitPolicy",
    "RateLimitStore",
    "RateLimitUnavailable",
    "RateLimited",
    "RedisRateLimitStore",
    "RequestPathAudience",
    "ResourcePermission",
    "RevocationUnavailable",
    "RevocationUnavailableError",
    "SQLSpecAccessTokenRevocationStore",
    "SQLSpecRateLimitStore",
    "SQLSpecSessionStore",
    "SecretProtector",
    "SecretProtectorKey",
    "SecureController",
    "SecurityConfig",
    "SecurityContext",
    "SecurityEpochStore",
    "SecurityEvent",
    "SecurityEventSink",
    "SecurityHeadersConfig",
    "SecurityPlugin",
    "SecurityRuntimePlan",
    "SessionAuthMechanism",
    "SessionAuthentication",
    "SessionBindingConfig",
    "SessionStore",
    "StepUpCredential",
    "StepUpGrantState",
    "StepUpService",
    "StepUpStore",
    "StoreRateLimiter",
    "UnlimitedRateLimiter",
    "ValkeyRateLimitStore",
    "VerificationUnavailable",
    "WebSocketCloseCodes",
    "WebSocketConnectAuthorization",
    "WebSocketConnectTokenIssuer",
    "WebSocketConnectTokenService",
    "WebSocketConnectTokenStore",
    "WebSocketConnectTokenUnavailableError",
    "WebSocketHandshakeResult",
    "WebSocketSecurityConfig",
    "all_of",
    "any_of",
    "at_least",
    "collect_guard_security_keys",
    "composite_rate_limit_key",
    "emit_security_event",
    "exclude",
    "extract_websocket_handshake",
    "forwarded_client_key",
    "hkdf_sha256",
    "mechanism",
    "optional",
    "public",
    "required",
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
    "trusted_client_key",
    "validate_websocket_origin",
)


@pytest.mark.parametrize("name", _EXPECTED_SECURITY_EXPORTS)
def test_security_package_exports_public_surface(name: str) -> None:
    """Every public security symbol imports directly from the vertebra.framework.security package."""
    assert set(security_mod.__all__) == set(_EXPECTED_SECURITY_EXPORTS)
    assert getattr(security_mod, name) is not None
    assert not hasattr(security_mod, "_normalize_request_path")
    assert not hasattr(security_mod, "_principal_from_claims")
    assert not hasattr(security_mod, "_extract_bearer_token")
