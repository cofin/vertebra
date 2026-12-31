"""Unit tests for Principal, SecurityContext, RBAC/ABAC guards, and security package exports."""

import gc
import hashlib
import hmac
import threading
import weakref
from datetime import timedelta
from typing import Any

import msgspec
import pytest

import vertebra.framework.security.principal as principal_mod
from vertebra.framework.security import (
    AssuranceRequirement,
    AssuranceTrait,
    AuthenticatedPrincipal,
    AuthenticationEvidence,
    AuthorizationDecision,
    AuthorizationSnapshot,
    CredentialRestrictions,
    CsrfConfig,
    CsrfMiddleware,
    Guard,
    PermissionDeniedError,
    Principal,
    RateLimitGuard,
    ResourcePermission,
    SecurityContext,
    requires_capability,
    requires_role,
    requires_scope,
    requires_tenant,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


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

    csrf_secret = "test-csrf-secret-key-at-least-32-bytes"
    csrf = CsrfMiddleware(CsrfConfig(secret=csrf_secret, ttl_seconds=None))
    token = csrf.generate_token()
    nonce, _, signature = token.rpartition(".")
    assert nonce
    assert signature == hmac.new(csrf_secret.encode("utf-8"), nonce.encode("ascii"), hashlib.sha256).hexdigest()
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
    "CookieTokenResponse",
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
    "KVRateLimitStore",
    "KVRefreshTokenStore",
    "KVSessionStore",
    "KeyRing",
    "MCPSurfaceMiddleware",
    "MechanismPolicy",
    "MechanismRequirement",
    "MemoryAccessTokenRevocationStore",
    "MemoryRateLimitStore",
    "MemoryRefreshTokenStore",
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
    "RefreshRotationOutcome",
    "RefreshRotationResult",
    "RefreshTokenConfig",
    "RefreshTokenRecord",
    "RefreshTokenRequest",
    "RefreshTokenService",
    "RefreshTokenStore",
    "RequestPathAudience",
    "ResourcePermission",
    "RevocationUnavailable",
    "RevocationUnavailableError",
    "SQLSpecAccessTokenRevocationStore",
    "SQLSpecRateLimitStore",
    "SQLSpecRefreshTokenStore",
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
    "TokenCookieConfig",
    "TokenDelivery",
    "TokenErrorResponse",
    "TokenPair",
    "TokenPairService",
    "TokenRouteConfig",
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


@pytest.mark.parametrize(
    ("instance", "expected_tracked"),
    [
        pytest.param(
            ResourcePermission(resource="doc:1", scopes=frozenset({"read", "write"})),
            False,
            id="resource-permission",
        ),
        pytest.param(
            AuthenticationEvidence(
                mechanism="session",
                methods=frozenset({"passkey"}),
                traits=frozenset({AssuranceTrait.PHISHING_RESISTANT}),
                amr=("hwk",),
            ),
            False,
            id="authentication-evidence",
        ),
        pytest.param(
            CredentialRestrictions(
                scopes=frozenset({"items:read"}),
                roles=frozenset({"viewer"}),
                tenant_roles={"tenant-1": frozenset({"member"})},
                resources=(ResourcePermission(resource="doc:1", scopes=frozenset({"read"})),),
            ),
            True,
            id="credential-restrictions",
        ),
        pytest.param(
            AssuranceRequirement(
                methods=frozenset({"totp"}),
                traits=frozenset({AssuranceTrait.USER_VERIFIED}),
                max_age=timedelta(minutes=5),
                purpose="billing",
            ),
            False,
            id="assurance-requirement",
        ),
        pytest.param(
            AuthorizationDecision(granted=True),
            False,
            id="authorization-decision",
        ),
        pytest.param(
            Principal(subject="user-1", claims={"role": "admin"}),
            True,
            id="principal",
        ),
        pytest.param(
            AuthenticatedPrincipal(sub="user-1", claims={"scope": "read"}),
            True,
            id="authenticated-principal",
        ),
        pytest.param(
            SecurityContext(principal=Principal(subject="user-1")),
            True,
            id="security-context",
        ),
        pytest.param(
            AuthorizationSnapshot(attributes={"org": {"nested": True}}),
            True,
            id="authorization-snapshot",
        ),
    ],
)
def test_security_struct_gc_tracking(instance: msgspec.Struct, expected_tracked: bool) -> None:
    """Verify acyclic frozen security structs opt out of cyclic GC while cyclic-capable structs remain tracked."""
    assert gc.is_tracked(instance) is expected_tracked


def test_acyclic_security_structs_normalization_replace_and_serialization() -> None:
    """Verify __post_init__ normalization, msgspec.structs.replace, and serialization with gc=False."""
    raw_perm: dict[str, Any] = {"resource": "project:42", "scopes": ["read", "write"]}
    perm = ResourcePermission(**raw_perm)
    assert perm.scopes == frozenset({"read", "write"})
    assert gc.is_tracked(perm) is False
    perm_replaced = msgspec.structs.replace(perm, scopes=frozenset({"read"}))
    assert perm_replaced == ResourcePermission(resource="project:42", scopes=frozenset({"read"}))
    assert msgspec.to_builtins(perm_replaced) == {"resource": "project:42", "scopes": ["read"]}
    assert msgspec.json.decode(msgspec.json.encode(perm_replaced), type=ResourcePermission) == perm_replaced

    raw_evidence: dict[str, Any] = {
        "mechanism": "oidc",
        "methods": ["pwd", "mfa"],
        "traits": ["phishing_resistant"],
        "amr": ["pwd", "hwk"],
    }
    evidence = AuthenticationEvidence(**raw_evidence)
    assert evidence.methods == frozenset({"pwd", "mfa"})
    assert evidence.traits == frozenset({AssuranceTrait.PHISHING_RESISTANT})
    assert evidence.amr == ("pwd", "hwk")
    assert gc.is_tracked(evidence) is False
    evidence_replaced = msgspec.structs.replace(evidence, slot="primary")
    assert evidence_replaced.slot == "primary"
    assert msgspec.json.decode(msgspec.json.encode(evidence_replaced), type=AuthenticationEvidence) == evidence_replaced

    raw_restrictions: dict[str, Any] = {
        "scopes": ["items:read"],
        "tenant_roles": {"org-1": ["admin"]},
        "resources": [perm],
    }
    restrictions = CredentialRestrictions(**raw_restrictions)
    assert restrictions.scopes == frozenset({"items:read"})
    assert restrictions.tenant_roles is not None
    assert restrictions.tenant_roles["org-1"] == frozenset({"admin"})
    assert restrictions.resources == (perm,)
    assert gc.is_tracked(restrictions) is True
    assert msgspec.to_builtins(restrictions)["tenant_roles"] == {"org-1": ["admin"]}
    assert msgspec.json.decode(msgspec.json.encode(restrictions))["tenant_roles"] == {"org-1": ["admin"]}

    raw_req: dict[str, Any] = {
        "methods": ["passkey"],
        "traits": ["user_verified"],
        "max_age": 300,
        "purpose": "transfer",
    }
    req = AssuranceRequirement(**raw_req)
    assert req.methods == frozenset({"passkey"})
    assert req.traits == frozenset({AssuranceTrait.USER_VERIFIED})
    assert gc.is_tracked(req) is False
    req_replaced = msgspec.structs.replace(req, max_age=60)
    assert req_replaced.max_age == 60
    assert msgspec.json.decode(msgspec.json.encode(req_replaced), type=AssuranceRequirement) == req_replaced


def test_effective_authorization_memoized_and_evicted_on_gc(monkeypatch: pytest.MonkeyPatch) -> None:
    """SecurityContext.effective_authorization evaluates resolve_authorization once and evicts on GC."""
    calls = 0
    real_resolve = principal_mod.resolve_authorization

    def counting_resolve(
        snapshot: AuthorizationSnapshot,
        restrictions: CredentialRestrictions | Any = None,
    ) -> AuthorizationSnapshot:
        nonlocal calls
        calls += 1
        return real_resolve(snapshot, restrictions)

    monkeypatch.setattr(principal_mod, "resolve_authorization", counting_resolve)

    principal = Principal(
        subject="user-memo",
        roles=frozenset({"admin", "editor", "viewer"}),
        scopes=frozenset({"read", "write", "delete"}),
        capabilities=frozenset({"export", "import"}),
        tenant_id="tenant-a",
    )
    ctx = SecurityContext(
        principal=principal,
        headers={"authorization": "Bearer tok", "x-request-id": "req-1"},
        restrictions=(
            CredentialRestrictions(roles=frozenset({"admin", "editor"})),
            CredentialRestrictions(scopes=frozenset({"read", "write"})),
            CredentialRestrictions(capabilities=frozenset({"export"})),
        ),
    )
    ctx_id = id(ctx)
    guards = (
        Guard.requires(roles=("admin",)),
        Guard.requires(scopes=("read",)),
        Guard.requires(capabilities=("export",)),
        Guard.requires(tenants=("tenant-a",)),
    )
    for guard in guards:
        assert guard(ctx) is True

    assert calls == 1
    assert (ctx_id, "authz") in principal_mod._AUTHZ_CACHE
    encoded = decode_json(encode_json_bytes(ctx))
    assert encoded["headers"] == {"authorization": "Bearer tok", "x-request-id": "req-1"}
    assert ctx == SecurityContext(
        principal=principal,
        headers={"authorization": "Bearer tok", "x-request-id": "req-1"},
        restrictions=ctx.restrictions,
    )

    del ctx
    gc.collect()
    assert (ctx_id, "authz") not in principal_mod._AUTHZ_CACHE


def test_security_context_authz_cache_trivial_fast_path_reentrancy_and_id_reuse() -> None:
    """effective_authorization skips caching trivial contexts, evicts re-entrantly, and guards id() reuse."""
    explicit = AuthorizationSnapshot(roles=frozenset({"reader"}))
    explicit_ctx = SecurityContext(authorization=explicit)
    assert explicit_ctx.effective_authorization is explicit
    assert (id(explicit_ctx), "authz") not in principal_mod._AUTHZ_CACHE

    empty_ctx = SecurityContext()
    anon_ctx = SecurityContext(principal=Principal.anonymous())
    assert empty_ctx.effective_authorization is principal_mod._EMPTY_AUTHORIZATION
    assert anon_ctx.effective_authorization is principal_mod._EMPTY_AUTHORIZATION
    assert (id(empty_ctx), "authz") not in principal_mod._AUTHZ_CACHE
    assert (id(anon_ctx), "authz") not in principal_mod._AUTHZ_CACHE

    errors: list[BaseException] = []
    evicted_id: list[int] = []

    def _evict_under_lock() -> None:
        try:
            ctx = SecurityContext(principal=Principal(subject="reentrant", roles=frozenset({"ops"})))
            _ = ctx.effective_authorization
            obj_id = id(ctx)
            evicted_id.append(obj_id)
            with principal_mod._AUTHZ_CACHE._lock:
                del ctx
                gc.collect()
                assert (obj_id, "authz") not in principal_mod._AUTHZ_CACHE
        except (AssertionError, LookupError, RuntimeError, TypeError, ValueError) as exc:
            errors.append(exc)

    thread = threading.Thread(target=_evict_under_lock, daemon=True)
    thread.start()
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    assert errors == []
    assert len(evicted_id) == 1

    live_ctx = SecurityContext(principal=Principal(subject="live", roles=frozenset({"live-role"})))
    other_ctx = SecurityContext(principal=Principal(subject="stale", roles=frozenset({"stale-role"})))
    other_key = (id(other_ctx), "authz")
    live_key = (id(live_ctx), "authz")
    stale_snapshot = AuthorizationSnapshot(roles=frozenset({"stale-role"}))
    principal_mod._AUTHZ_CACHE.set(other_ctx, "authz", stale_snapshot)
    with principal_mod._AUTHZ_CACHE._lock:
        principal_mod._AUTHZ_CACHE._entries[live_key] = (weakref.ref(other_ctx), stale_snapshot)
    assert live_ctx.effective_authorization.roles == frozenset({"live-role"})
    with principal_mod._AUTHZ_CACHE._lock:
        live_entry = principal_mod._AUTHZ_CACHE._entries[live_key]
        principal_mod._AUTHZ_CACHE._entries[other_key] = live_entry
    del other_ctx
    gc.collect()
    assert principal_mod._AUTHZ_CACHE._entries.get(other_key) is live_entry
    with principal_mod._AUTHZ_CACHE._lock:
        principal_mod._AUTHZ_CACHE._entries.pop(other_key, None)
