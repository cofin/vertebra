---
type: Spec
flow_id: refresh-token-rotation
title: Built-In Refresh Endpoints and Cookie-Safe Token Delivery
description: Close the remaining refresh-token gaps by adding secret-free cookie responses, per-session logout, cookieless CSRF exemption, and SecurityPlugin-registered refresh and logout endpoints.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: refresh-token-rotation:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-306
    resource: https://github.com/cofin/vertebra/issues/306
    title: First-party JWT refresh-token rotation and dual cookie/Bearer issuance
  - id: refresh-store-protocol
    resource: repo:src/py/vertebra/framework/security/_refresh_stores.py::RefreshTokenStore
    title: Refresh-token store protocol with atomic rotation and family revocation
  - id: memory-store
    resource: repo:src/py/vertebra/framework/security/_refresh_stores.py::MemoryRefreshTokenStore
    title: Lock-guarded in-memory refresh-token store
  - id: kv-store
    resource: repo:src/py/vertebra/framework/security/_refresh_stores.py::KVRefreshTokenStore
    title: Key-value refresh-token store with set_if_absent single-use claims
  - id: sqlspec-store
    resource: repo:src/py/vertebra/framework/security/_refresh_stores.py::SQLSpecRefreshTokenStore
    title: SQLSpec-backed refresh-token store
  - id: refresh-service
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py::RefreshTokenService
    title: Refresh-token issuance, rotation, replay containment, and revocation
  - id: token-pair-service
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPairService
    title: Access and refresh token pair coordinator with cookie helpers
  - id: token-pair
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPair
    title: Redacted access and refresh token pair DTO
  - id: local-issuer
    resource: repo:src/py/vertebra/framework/auth/local.py::LocalAccessTokenIssuer
    title: HS256 epoch-bound local access-token issuer
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: Security plugin wiring auth mechanisms, CSRF, DI, and CLI
  - id: security-config
    resource: repo:src/py/vertebra/framework/security/_config.py::SecurityConfig
    title: Aggregate security configuration
  - id: token-cookie-config
    resource: repo:src/py/vertebra/framework/security/_config.py::TokenCookieConfig
    title: HttpOnly access and refresh cookie configuration
  - id: runtime-plan
    resource: repo:src/py/vertebra/framework/security/_policy.py::SecurityRuntimePlan
    title: Compiled per-route authentication and CSRF plan
  - id: csrf-middleware
    resource: repo:src/py/vertebra/framework/security/csrf.py::CsrfMiddleware
    title: Signed double-submit CSRF verification
  - id: jwt-guard
    resource: repo:src/py/vertebra/framework/security/jwt.py::JWTAuthGuard
    title: HMAC JWT guard with optional revocation
  - id: revocation-store
    resource: repo:src/py/vertebra/framework/security/revocation.py::AccessTokenRevocationStore
    title: Access-token JTI revocation protocol
  - id: epoch-store
    resource: repo:src/py/vertebra/framework/security/revocation.py::SecurityEpochStore
    title: Per-subject security epoch protocol
  - id: security-cli
    resource: repo:src/py/vertebra/cli/security.py::routes
    title: vtb security routes posture report
  - id: e2e-dual-test
    resource: repo:src/py/tests/unit/framework/security/test_security_platform_e2e.py::test_e2e_dual_cookie_bearer_jwt_csrf_refresh_replay_and_cli_routes
    title: End-to-end dual cookie and Bearer refresh test with app-authored routes
  - id: rotation-tests
    resource: repo:src/py/tests/unit/framework/security/test_refresh_tokens.py::test_single_use_rotation_and_replay_containment
    title: Rotation and replay containment tests across all store backends
  - id: subdomains-chapter
    resource: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
    title: Framework subdomains knowledge chapter
  - id: rfc6749-token-response
    resource: https://www.rfc-editor.org/rfc/rfc6749#section-5.1
    title: OAuth 2.0 successful token response and no-store caching
  - id: rfc9700-refresh-rotation
    resource: https://www.rfc-editor.org/rfc/rfc9700#section-4.14
    title: OAuth 2.0 Security BCP refresh token protection
tags: [feature, security, auth, refresh-tokens, csrf, python]
---

<!-- truth: start -->
- Refresh-token storage, single-use rotation, and family revocation already ship in `vertebra.framework.security` since v0.12.0. This spec does not rebuild them.
- `RefreshTokenStore`, `MemoryRefreshTokenStore`, `KVRefreshTokenStore`, and `SQLSpecRefreshTokenStore` persist only SHA-256 digests and stay unchanged.
- `RefreshTokenService.rotate` and `TokenPairService.issue_pair` / `refresh_pair` keep their current signatures and outcomes.
- New: `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, and `TokenErrorResponse` msgspec DTOs in `refresh_tokens.py`.
- New: `TokenPairService.deliver(pair, delivery, ...)` returns a secret-free `CookieTokenResponse` for cookie delivery and the full `TokenPair` for Bearer delivery.
- New: `TokenPairService.end_session(...)` revokes only the presented refresh token's family plus the caller's access JTI.
- New: `RefreshTokenService.find(raw_token)` returns the stored record or `None`.
- New: `SecurityRuntimePlan.csrf_exempt_cookieless`, set by route opt `csrf_exempt_cookieless=True`, skips CSRF when a request carries no security cookie.
- New: `TokenRouteConfig` in `_config.py` plus `SecurityPlugin(token_pairs=..., token_routes=...)`.
- `SecurityPlugin(token_pairs=...)` registers `TokenPairService`, `RefreshTokenService`, and `RefreshTokenStore` in DI and app state.
- `SecurityPlugin(token_routes=...)` registers `POST /auth/refresh` and `POST /auth/logout` by default, both `public()` with cookieless-exempt CSRF.
- Refresh endpoint picks cookie delivery when the request carries the refresh cookie and Bearer delivery otherwise.
- Refresh failures map to `401 invalid_grant`, `429 rate_limited` with `Retry-After`, `503 temporarily_unavailable`, or `400 invalid_request`.
- Token responses carry `Cache-Control: no-store` and `Pragma: no-cache`.
- Logout returns `204` and stays idempotent; it never revokes other devices' families.
- `vtb security routes` labels cookieless-exempt routes `required (cookieless-exempt)`.
- Plugin startup rejects a cookie config that differs from `SecurityConfig.token_cookies` and cookie routes without `CsrfConfig`.
- Plugin startup also rejects a service revocation store that differs from the store each JWT verifier actually consults, and a service epoch store that differs from `SecurityConfig.epoch_store`.
- In cookie mode, the refresh endpoint clears cookies only for `REPLAY_DETECTED`, `REVOKED`, `EXPIRED`, `EPOCH_MISMATCH`, `InvalidCredentials`, and `VerificationUnavailable`.
- Apps without `token_pairs` or `token_routes` keep today's request path; the CSRF guard adds one boolean check only on CSRF-required routes.
- `plugin.py` and `_config.py` never import `refresh_tokens` at module load.
- Fast Chapter Gate: Ruff + Mypy on touched files and the targeted security test modules, about 5 seconds.
<!-- truth: end -->

# Built-In Refresh Endpoints and Cookie-Safe Token Delivery

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #306[^issue-306] asks for refresh-token stores, single-use rotation with family revocation, and a cookie/Bearer token-pair helper wired into `SecurityPlugin`.
Most of that already ships. Apps still hand-write the refresh and logout endpoints, and the cookie path leaks token material into JSON.

Objectives:

- Give browser clients a secret-free JSON body when tokens travel in HttpOnly cookies.
- Let a native client refresh without a CSRF cookie, while browser requests with cookies stay CSRF-protected.
- Let one device log out without revoking every other device's session.
- Register the token-pair service and opt-in refresh and logout endpoints through `SecurityPlugin`.
- Show the new endpoints and their CSRF posture in `vtb security routes`.

### 1.2 Upstream Execution Baseline

The issue was written against `0.11.0`. Commit `482474df6` (v0.12.0) shipped `refresh_tokens.py` and `_refresh_stores.py`. The code wins where the issue and code disagree.

| Issue acceptance criterion | Status today | Evidence |
| --- | --- | --- |
| `RefreshTokenStore` with Memory, KV, and SQLSpec backends storing digests only | Passes | `RefreshTokenStore`[^refresh-store-protocol], `MemoryRefreshTokenStore`[^memory-store], `KVRefreshTokenStore`[^kv-store], `SQLSpecRefreshTokenStore`[^sqlspec-store]; records hold `token_hash` from `hash_refresh_token`; `test_digest_only_persistence_and_redaction` |
| Atomic rotation invalidates the prior token and revokes the family on replay | Passes | Memory rotation runs under one lock; KV claims `{prefix}:used:{hash}` via `set_if_absent`; `RefreshTokenService.rotate`[^refresh-service] bumps the epoch on replay; `test_single_use_rotation_and_replay_containment`[^rotation-tests] and the Memory, KV, and SQLSpec race tests |
| Dual cookie/Bearer helper integrates with `LocalAccessTokenIssuer` and `SecurityPlugin` | Partial | `TokenPairService`[^token-pair-service] wraps `LocalAccessTokenIssuer`[^local-issuer]; `SecurityPlugin`[^security-plugin] authenticates `jwt_cookie` and `bearer`. Gaps are listed below. |
| Tests cover rotation, expiry, logout, replay, and dual delivery | Passes at service level | `test_refresh_tokens.py` covers rotation, expiry, logout scoping, and replay; the e2e test[^e2e-dual-test] covers dual delivery with app-authored routes |

The issue describes `rotate(raw_token) -> TokenPair`. The code returns `RefreshRotationResult` from `RefreshTokenService.rotate` and `TokenPair | RefreshRotationResult | InvalidCredentials | VerificationUnavailable` from `TokenPairService.refresh_pair`. This spec keeps the code's shape.

Verified gaps:

1. With `set_cookies=True`, routes still return `TokenPair`[^token-pair], so the JSON body exposes both tokens to page scripts and defeats HttpOnly.
2. `SecurityPlugin` never sees a `TokenPairService`; no DI provider, no endpoint, and no consistency check against `SecurityConfig`[^security-config].
3. Every app writes its own refresh and logout handlers, about 60 lines in the e2e test, including outcome-to-status mapping.
4. `TokenPairService.logout` needs a `family_id` or revokes every family of the subject; a raw refresh token cannot scope logout to one device.
5. CSRF planning cannot express "required only when security cookies are present", so a refresh route serving native clients must either skip CSRF or block cookieless clients.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Refresh stores | `_refresh_stores.py::RefreshTokenStore`, `::KVRefreshTokenStore` | In-process; KV and SQLSpec backends are local test doubles via `MemoryStore` | None (unchanged) |
| Token services | `refresh_tokens.py::RefreshTokenService`, `::TokenPairService`, `::TokenPair` | In-process deep module over issuer, store, and revocation store | `docs/reference/auth.md`, `docs/usage/native-webview-identity.md` |
| Access issuer | `auth/local.py::LocalAccessTokenIssuer` | In-process collaborator, unchanged | None |
| Plugin wiring | `plugin.py::SecurityPlugin`, `_config.py::SecurityConfig`, `::TokenCookieConfig`[^token-cookie-config] | In-process; DI providers and route registration | `docs/usage/framework-features.md`, `subdomains.md` |
| CSRF plan | `_policy.py::SecurityRuntimePlan`[^runtime-plan], `csrf.py::CsrfMiddleware`[^csrf-middleware] | In-process guard on the request path | `docs/usage/framework-features.md` |
| JWT verification | `jwt.py::JWTAuthGuard`[^jwt-guard], `revocation.py::AccessTokenRevocationStore`[^revocation-store], `::SecurityEpochStore`[^epoch-store] | In-process; Memory stores as test doubles | None |
| CLI | `cli/security.py::routes`[^security-cli] | Click command reading compiled route plans | `docs/usage/framework-features.md` |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/framework/subdomains.md`[^subdomains-chapter], section "Refresh Tokens and Cookie Delivery".
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` and `serialization-and-utils.md` for msgspec DTOs and `vertebra.utils.serializers`.
- `.agents/skills/python-framework/SKILL.md` for module layout, lazy loading, and frozen value objects.
- External: RFC 6749 section 5.1[^rfc6749-token-response] for token response shape and `no-store`; RFC 9700 section 4.14[^rfc9700-refresh-rotation] for refresh rotation and replay handling.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1**: `TokenPairService.deliver` returns a `CookieTokenResponse` without token values for cookie delivery and attaches both HttpOnly cookies.
- **R2**: `TokenPairService.deliver` returns the full `TokenPair` for Bearer delivery and sets no cookies.
- **R3**: `RefreshTokenService.find` returns the stored record for a raw token, or `None` for malformed or unknown tokens.
- **R4**: `TokenPairService.end_session` revokes only the presented refresh token's family, refuses a token owned by a different principal, revokes the principal's access JTI, and optionally clears cookies.
- **R5**: A route with opt `csrf_exempt_cookieless=True` skips CSRF verification when the request carries no security cookie and enforces it otherwise.
- **R6**: `vtb security routes` labels such routes `required (cookieless-exempt)` in text and JSON output.
- **R7**: `SecurityPlugin(token_pairs=...)` registers `TokenPairService`, `RefreshTokenService`, and `RefreshTokenStore` in DI and app state, and validates consistency with `SecurityConfig`.
- **R8**: `SecurityPlugin(token_routes=TokenRouteConfig(...))` registers a refresh endpoint and an optional logout endpoint with the status mapping in section 2.4.
- **R9**: Apps that configure neither `token_pairs` nor `token_routes` see no new routes, providers, or imports.
- **R10**: Docs, both changelog copies, and the framework subdomains chapter describe the endpoints, DTOs, plugin arguments, CSRF option, and CLI label.

### 2.2 Concrete Public Contracts

New DTOs in `vertebra.framework.security.refresh_tokens`, exported from `vertebra.framework.security`:

```python
class TokenDelivery(StrEnum):
    """Transport used to hand a token pair to the client."""

    COOKIE = "cookie"
    BEARER = "bearer"


class CookieTokenResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Secret-free JSON body returned when both tokens travel in HttpOnly cookies."""

    expires_in: int
    refresh_expires_in: int
    expires_at: datetime | None = None
    refresh_expires_at: datetime | None = None
    delivery: Literal["cookie"] = "cookie"


class RefreshTokenRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Optional JSON body carrying a refresh token from a native client."""

    refresh_token: str | None = None


class TokenErrorResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Error body returned by the built-in refresh and logout endpoints."""

    error: Literal["invalid_request", "invalid_grant", "rate_limited", "temporarily_unavailable"]
    outcome: RefreshRotationOutcome | None = None
```

New service methods and properties:

```python
class RefreshTokenService:
    async def find(self, raw_token: str) -> RefreshTokenRecord | None:
        """Return the stored record for ``raw_token``.

        Args:
            raw_token: Raw refresh token presented by a client.

        Returns:
            The stored record, or ``None`` when the token is malformed or unknown.
        """


class TokenPairService:
    @property
    def refresh_service(self) -> RefreshTokenService:
        """Configured ``RefreshTokenService``."""

    @property
    def revocation_store(self) -> AccessTokenRevocationStore | _AccessTokenRevoker | None:
        """Writable access-token revocation store, or ``None`` when JTI revocation is disabled."""

    def deliver(
        self,
        pair: TokenPair,
        delivery: TokenDelivery,
        *,
        request: Request | None = None,
        response: Response | None = None,
    ) -> TokenPair | CookieTokenResponse:
        """Return the client body for ``pair`` and attach cookies for cookie delivery.

        Args:
            pair: Token pair from ``issue_pair`` or ``refresh_pair``.
            delivery: ``TokenDelivery.COOKIE`` for browsers or ``TokenDelivery.BEARER`` for native clients.
            request: Request whose pending ``Set-Cookie`` list receives the cookies.
            response: Response receiving ``Set-Cookie`` headers directly.

        Returns:
            ``CookieTokenResponse`` for cookie delivery, or ``pair`` for Bearer delivery.

        Raises:
            ImproperConfigurationError: When cookie delivery is requested without ``cookie_config``.
        """

    async def end_session(
        self,
        *,
        refresh_token: str | None = None,
        principal: Principal[Any] | None = None,
        request: Request | None = None,
        response: Response | None = None,
        clear_cookies: bool = False,
        now: datetime | None = None,
    ) -> int:
        """Revoke one session's refresh family and access token.

        Args:
            refresh_token: Raw refresh token identifying the family to revoke.
            principal: Verified caller; its ``jti`` and ``exp`` claims drive access revocation.
            request: Request whose pending ``Set-Cookie`` list receives cleared cookies.
            response: Response receiving cleared ``Set-Cookie`` headers directly.
            clear_cookies: Emit expired access and refresh cookies.
            now: Timezone-aware override for the revocation timestamp.

        Returns:
            Number of refresh tokens newly revoked.

        Raises:
            ImproperConfigurationError: When ``clear_cookies`` is set without ``cookie_config``.
        """
```

New config in `vertebra.framework.security._config`, exported from `vertebra.framework.security`:

```python
class TokenRouteConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Paths and metadata for the built-in refresh and logout endpoints."""

    refresh_path: str = "/auth/refresh"
    logout_path: str | None = "/auth/logout"
    tags: tuple[str, ...] = ("auth",)
    include_in_schema: bool = False
```

`revocation_store` returns the same union the constructor accepts, because `AccessTokenRevocationStore` declares only `is_access_token_revoked` and the stored object must support `revoke`. The plugin uses it only for identity checks.

`TokenRouteConfig.__post_init__` raises `ImproperConfigurationError` for paths that are not absolute, contain whitespace or control characters, or collide.

`SecurityPlugin.__init__` gains two keyword arguments and one property:

```python
class SecurityPlugin:
    def __init__(
        self,
        config: SecurityConfig | None = None,
        *,
        guards: Sequence[Callable[..., Any]] = (),
        jwt_auth: JWTAuthGuard | None = None,
        jwks: JWKSConfig | JWKSVerifier | None = None,
        iap_source: Any | None = None,
        security_context_provider: Callable[..., Any] | None = None,
        state_key: str = "security_config",
        token_pairs: TokenPairService | None = None,
        token_routes: TokenRouteConfig | None = None,
    ) -> None: ...

    @property
    def token_pairs(self) -> TokenPairService | None:
        """Registered ``TokenPairService``, or ``None`` when token-pair wiring is disabled."""
```

`SecurityRuntimePlan` gains `csrf_exempt_cookieless: bool = False`. `receive_route` reads route opt `csrf_exempt_cookieless` (bool, else `ImproperConfigurationError`) and sets the flag only when the derived plan requires CSRF.

The endpoint handlers live in a new private module `vertebra/framework/security/_token_endpoints.py`. `SecurityPlugin.on_app_init` loads it with `ensure_module` only when `token_pairs` is set.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborators |
| --- | --- | --- |
| App login handler | `TokenPairService.issue_pair` then `deliver` | `LocalAccessTokenIssuer`, `RefreshTokenService`, `TokenCookieConfig` |
| Browser or native client | `POST /auth/refresh` handler | `TokenPairService.refresh_pair`, `deliver`, plugin client-IP resolver, `CsrfMiddleware` via plan |
| Browser or native client | `POST /auth/logout` handler | Plugin best-effort JWT verification, `TokenPairService.end_session`, `AccessTokenRevocationStore` |
| `SecurityPlugin.on_app_init` | `_token_endpoints` registration helper | `AppConfig.dependencies`, `AppConfig.route_handlers`, `SecurityConfig` |
| CSRF guard | `SecurityRuntimePlan.csrf_exempt_cookieless` | `_parse_cookie_names`, `_request_has_any_security_cookie` |
| `vtb security routes` | `_csrf_label` | `SecurityRuntimePlan` |

### 2.4 Endpoint Behavior

Refresh endpoint (`POST refresh_path`, `auth=public()`, opts `csrf_required=True` and `csrf_exempt_cookieless=True` when `CsrfConfig` exists):

1. Decode an empty body or a JSON `RefreshTokenRequest` through `vertebra.utils.serializers.decode_json`.
2. Take the body token first, then the refresh cookie, through `TokenPairService.extract_refresh_token`.
3. Pick `TokenDelivery.COOKIE` when the request carries the refresh cookie and `cookie_config` is set; otherwise pick `TokenDelivery.BEARER`.
4. Call `refresh_pair(raw, client_key=<plugin client IP>, request=request, set_cookies=False)`.
5. On success, return `200` with `deliver(...)`. On failure, apply the cookie-clearing rule below and return the mapped error.

**Cookie-clearing rule (the only place this is defined):** in cookie mode, the refresh endpoint emits expired access and refresh cookies for exactly these results: `REPLAY_DETECTED`, `REVOKED`, `EXPIRED`, `EPOCH_MISMATCH`, `InvalidCredentials`, and `VerificationUnavailable`. The first four match `_CLEAR_COOKIE_OUTCOMES`. `refresh_pair` returns `InvalidCredentials` or `VerificationUnavailable` only after a successful rotation, when access issuance failed and the family is already revoked, so the presented token can never succeed again; this matches today's `set_cookies=True` behavior. Every other result keeps cookies: `INVALID` (a bad body token must not wipe a valid cookie), `RATE_LIMITED`, `UNAVAILABLE`, and `400 invalid_request`. Bearer mode never emits cookies.

| Result | Status | Body | Extra headers |
| --- | --- | --- | --- |
| `TokenPair`, Bearer delivery | 200 | `TokenPair` | `Cache-Control: no-store`, `Pragma: no-cache` |
| `TokenPair`, cookie delivery | 200 | `CookieTokenResponse` | Same, plus two `Set-Cookie` |
| Malformed JSON body or no token found | 400 | `TokenErrorResponse(error="invalid_request")` | `Cache-Control: no-store` |
| `INVALID`, `EXPIRED`, `REPLAY_DETECTED`, `REVOKED`, `EPOCH_MISMATCH` | 401 | `TokenErrorResponse(error="invalid_grant", outcome=...)` | `Cache-Control: no-store`; cookies per the cookie-clearing rule |
| `InvalidCredentials` | 401 | `TokenErrorResponse(error="invalid_grant")` | `Cache-Control: no-store`; cookies per the cookie-clearing rule |
| `RATE_LIMITED` | 429 | `TokenErrorResponse(error="rate_limited", outcome=...)` | `Cache-Control: no-store`; `Retry-After` when known |
| `UNAVAILABLE` | 503 | `TokenErrorResponse(error="temporarily_unavailable", outcome=...)` | `Cache-Control: no-store`; `Retry-After` when known; cookies kept |
| `VerificationUnavailable` | 503 | `TokenErrorResponse(error="temporarily_unavailable")` | `Cache-Control: no-store`; cookies per the cookie-clearing rule |

Logout endpoint (`POST logout_path`, `auth=public()`, same CSRF opts):

1. Decode the optional `RefreshTokenRequest` body; malformed JSON returns `400 invalid_request`.
2. Verify the Bearer header or access cookie with the plugin's own JWT paths in excluded mode, so expired or invalid tokens yield no principal instead of `401`.
3. Call `end_session(refresh_token=..., principal=..., request=request, clear_cookies=<any token cookie present>)`.
4. Return `204` with `Cache-Control: no-store`. A store error returns `503 temporarily_unavailable` and leaves cookies in place so the client can retry.

### 2.5 Edge-Case & Failure-Mode Matrix

| Case | Behavior |
| --- | --- |
| `deliver(COOKIE)` without `cookie_config` | `ImproperConfigurationError` |
| `find` with blank, non-ASCII, or control-character token | Returns `None`; never raises |
| `end_session` token owned by another subject | Revokes nothing for that family; still revokes the principal's own JTI |
| `end_session` with neither token nor principal | Returns `0`; clears cookies when asked |
| `end_session` principal without `jti` or without a revocation store | Skips access revocation |
| Cookieless-exempt route, request with any security cookie | CSRF enforced |
| Cookieless-exempt route, request with multiple `Cookie` header lines | CSRF enforced |
| Cookieless-exempt route, request without cookies | CSRF skipped |
| `token_routes` without `token_pairs` | `ImproperConfigurationError` at construction |
| `token_pairs.cookie_config` set but differs from `SecurityConfig.token_cookies`, or `token_cookies` unset | `ImproperConfigurationError` |
| Cookie delivery plus `token_routes` without `CsrfConfig` | `ImproperConfigurationError` |
| `token_pairs.revocation_store` set, and a configured verifier (`jwt_auth` or the JWKS verifier) consults no store or a different object | `ImproperConfigurationError`; the consulted store is `SecurityConfig.revocation_store`, falling back to the verifier's own `revocation` |
| `token_pairs.refresh_service.epoch_store` set, and `SecurityConfig.epoch_store` is unset or a different object | `ImproperConfigurationError`; JWT epoch checks read only `SecurityConfig.epoch_store` |
| `token_pairs.revocation_store` unset while verifiers consult a store | Allowed; logout revokes refresh families and access tokens expire on their own |
| `token_routes` without `jwt_auth`, `jwks`, or a registered mechanism | `ImproperConfigurationError` |
| App already defines a route at `refresh_path` or `logout_path` | `ImproperConfigurationError` naming the path |
| Plugin registered on two apps | Same `TokenPairService`; routes and providers added to each app once |

### 2.6 Acceptance Scenarios

1. A browser logs in through an app handler using `deliver(COOKIE)`; the JSON body has no `access_token` or `refresh_token`, and both HttpOnly cookies are set.
2. The browser calls `POST /auth/refresh` with cookies but no CSRF header and gets `403`; with the header it gets `200`, a `CookieTokenResponse`, and rotated cookies.
3. A native client posts `{"refresh_token": ...}` without cookies or CSRF and gets `200` with a full `TokenPair` and no `Set-Cookie`.
4. Replaying the first refresh token returns `401` with `outcome="replay_detected"`, revokes the family, and clears cookies in cookie mode.
5. `POST /auth/logout` revokes the presented family and the access JTI; the old access token then gets `401` on a protected route, while a second device's family keeps working.
6. `vtb security routes --json` lists both endpoints with `policy="public"` and `csrf="required (cookieless-exempt)"`.
7. Exhausting the `REFRESH_ROTATE` budget returns `429` with `Retry-After`.

### 2.7 Alternatives Considered

- **Endpoint config on `SecurityConfig` instead of plugin kwargs**: `SecurityConfig` holds declarative settings and stores, while `jwt_auth`, `jwks`, and `iap_source` live on the plugin. `TokenPairService` is a runtime service, so plugin kwargs keep that split.
- **Handler-level CSRF checks inside the refresh endpoint**: This works but hides the posture from `vtb security routes` and duplicates guard logic. A plan flag reuses the guard and keeps the CLI accurate.
- **Add `refresh_token=` to the existing `logout` method**: `logout(subject=...)` already revokes every family for the subject, and changing that precedence would break callers. A separate `end_session` keeps `logout` unchanged.
- **Infer login delivery from a request header**: No standard header exists, and native shells differ. Apps pass `TokenDelivery` to `deliver` explicitly; the refresh endpoint infers delivery from where the token arrived.
- **Return `400 invalid_grant` per RFC 6749 section 5.2**: SPA and native refresh clients key session expiry on `401`, and the e2e test already uses `401`.

### 2.8 Non-Goals / Out-of-Scope

- No change to `RefreshTokenStore`, its three backends, `hash_refresh_token`, or `RefreshTokenService.rotate`.
- No built-in login endpoint; credential checks vary by app (password, passkey, OAuth).
- No OAuth 2.0 token endpoint grant types, client authentication, or DPoP binding.
- No typed OpenAPI request body for the built-in endpoints; they default to `include_in_schema=False`.
- No change to `SessionPlugin` or `SessionAuthMechanism`.
- No TypeScript client changes.

### 2.9 Failure Modes / Invariants

- Raw refresh tokens never reach a store, log line, `repr`, or cookie-mode JSON body.
- A refresh token is usable once; reuse revokes its family (unchanged behavior, covered by existing tests).
- Store and epoch-store errors fail closed as `503`, never as success.
- Access-token revocation from logout and epoch bumps from replay reach every configured verifier, because startup refuses stores the verifiers do not consult.
- Cookie-carrying unsafe requests to built-in endpoints always pass CSRF verification.
- `plugin.py` and `_config.py` import no refresh-token module at load; the existing subprocess probe in `test_plugin.py` keeps passing.
- Without `token_pairs`, `on_app_init` adds no routes or providers, and the CSRF guard adds one boolean read on CSRF-required unsafe requests.

## 3. Documentation & OKF Knowledge Plan

[0/6 files documented]

- [ ] `docs/usage/native-webview-identity.md` — New section "Refresh Tokens for Browser and Native Clients": `TokenPairService`, `deliver`, `SecurityPlugin(token_pairs=..., token_routes=...)`, endpoint status table, and a native refresh example.
- [ ] `docs/usage/framework-features.md` — CSRF section: `csrf_exempt_cookieless` route opt. Route Security Posture CLI: `required (cookieless-exempt)` label.
- [ ] `docs/reference/auth.md` — Add `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, `TokenErrorResponse`, and `TokenRouteConfig` under "Refresh Tokens & Cookie JWT Auth".
- [ ] `docs/changelog/index.md` — Extend the existing #306 entry with `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, `TokenErrorResponse`, `TokenRouteConfig`, `SecurityPlugin(token_pairs=, token_routes=)`, the `csrf_exempt_cookieless` route option, and the `required (cookieless-exempt)` CLI label.
- [ ] `CHANGELOG.md` — Same #306 entry extension; this root file is a separate hand-written copy of the docs changelog.
- [ ] `.agents/bundles/knowledge/domains/framework/subdomains.md` — Update "Refresh Tokens and Cookie Delivery" and the `SecurityPlugin` row with endpoints, DTOs, plugin validation, and the CSRF flag.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1, R2, R3, R4 | `refresh-token-rotation:t01` | `test_refresh_tokens.py` |
| R5, R6 | `refresh-token-rotation:t02` | `test_csrf.py`, `test_security_platform_runtime.py` |
| R7, R8, R9 | `refresh-token-rotation:t03` | `test_plugin.py`, `test_config.py`, `test_security_platform_e2e.py` |
| R10 | `refresh-token-rotation:t04` | `flow okf validate .agents/bundles`, review of rendered Markdown and both changelog copies |

## 5. Implementation Plan

- [ ] refresh-token-rotation:t01 — Cookie-safe delivery DTOs, `find`, `deliver`, and `end_session` (tasks/t01-delivery-dtos-and-session-logout.md)
- [ ] refresh-token-rotation:t02 — Cookieless CSRF exemption plan flag and CLI label (tasks/t02-cookieless-csrf-exemption.md)
- [ ] refresh-token-rotation:t03 — SecurityPlugin token-pair wiring and built-in refresh and logout endpoints (tasks/t03-plugin-token-endpoints.md)
- [ ] refresh-token-rotation:t04 — Usage, reference, and knowledge docs for token endpoints (tasks/t04-token-endpoint-docs.md)

`t01` and `t02` touch separate files and run in parallel. `t03` depends on both. `t04` depends on `t03`.

**Chapter / Phase Recovery Checkpoint (Fast Chapter Gate, about 5 seconds):**

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security src/py/vertebra/cli/security.py src/py/tests/unit/framework/security
uv run --no-sync ruff format --check src/py/vertebra/framework/security src/py/vertebra/cli/security.py src/py/tests/unit/framework/security
uv run --no-sync mypy src/py/vertebra/framework/security src/py/vertebra/cli/security.py
GOOGLE_API_USE_CLIENT_CERTIFICATE=false uv run --no-sync pytest src/py/tests/unit/framework/security/test_refresh_tokens.py src/py/tests/unit/framework/security/test_csrf.py src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_config.py src/py/tests/unit/framework/security/test_security_platform_runtime.py src/py/tests/unit/framework/security/test_security_platform_e2e.py src/py/tests/unit/framework/security/test_principal.py -q --tb=short
flow okf validate .agents/bundles
```

No Rust or TypeScript changes; no `make dev` rebuild is needed.

## 6. Current State & Remaining Plan Snapshot

- Stores, rotation, replay containment, `TokenPairService`, cookie helpers, and `jwt_cookie` authentication ship today and stay unchanged.
- All four tasks are pending. Next task: `refresh-token-rotation:t01`.
- The plan's current defaults are `401 invalid_grant` for refresh failures, `CsrfConfig` required for cookie endpoints, `outcome` in error bodies, and `include_in_schema=False`. `planner-notes.md` lists them for approval.

[^issue-306]: https://github.com/cofin/vertebra/issues/306
[^refresh-store-protocol]: repo:src/py/vertebra/framework/security/_refresh_stores.py::RefreshTokenStore
[^memory-store]: repo:src/py/vertebra/framework/security/_refresh_stores.py::MemoryRefreshTokenStore
[^kv-store]: repo:src/py/vertebra/framework/security/_refresh_stores.py::KVRefreshTokenStore
[^sqlspec-store]: repo:src/py/vertebra/framework/security/_refresh_stores.py::SQLSpecRefreshTokenStore
[^refresh-service]: repo:src/py/vertebra/framework/security/refresh_tokens.py::RefreshTokenService
[^token-pair-service]: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPairService
[^token-pair]: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPair
[^local-issuer]: repo:src/py/vertebra/framework/auth/local.py::LocalAccessTokenIssuer
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^security-config]: repo:src/py/vertebra/framework/security/_config.py::SecurityConfig
[^token-cookie-config]: repo:src/py/vertebra/framework/security/_config.py::TokenCookieConfig
[^runtime-plan]: repo:src/py/vertebra/framework/security/_policy.py::SecurityRuntimePlan
[^csrf-middleware]: repo:src/py/vertebra/framework/security/csrf.py::CsrfMiddleware
[^jwt-guard]: repo:src/py/vertebra/framework/security/jwt.py::JWTAuthGuard
[^revocation-store]: repo:src/py/vertebra/framework/security/revocation.py::AccessTokenRevocationStore
[^epoch-store]: repo:src/py/vertebra/framework/security/revocation.py::SecurityEpochStore
[^security-cli]: repo:src/py/vertebra/cli/security.py::routes
[^e2e-dual-test]: repo:src/py/tests/unit/framework/security/test_security_platform_e2e.py::test_e2e_dual_cookie_bearer_jwt_csrf_refresh_replay_and_cli_routes
[^rotation-tests]: repo:src/py/tests/unit/framework/security/test_refresh_tokens.py::test_single_use_rotation_and_replay_containment
[^subdomains-chapter]: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
[^rfc6749-token-response]: https://www.rfc-editor.org/rfc/rfc6749#section-5.1
[^rfc9700-refresh-rotation]: https://www.rfc-editor.org/rfc/rfc9700#section-4.14
