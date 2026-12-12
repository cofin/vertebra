---
type: Task
id: "native-websocket-routes:ch01:t09"
chapter_id: ch01-native-routes
title: Connect tokens and SecurityPlugin handshakes
description: Consume connect tokens under ws_security with the route's policy fingerprint, accept and close with close_codes on failure, seed SecurityContext with a Principal built like Principal.from_jwt plus mapped restrictions, and prove SecurityPlugin enforces required() on handshakes.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch01:t08"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/framework/security/websocket.py
  - src/py/vertebra/framework/security/_principal.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/server/_asgi/_ws_bridge.py
files:
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/framework/security/websocket.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/tests/unit/server/test_websocket_route_security.py
tests:
  - src/py/tests/unit/server/test_websocket_route_security.py
estimated_loc: 300
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 8589acb8c
last_verified_at: "2026-12-11T15:00:00Z"
last_verified_commit: 86f7cd8be
verification_evidence: "test_websocket_route_security.py 26 passed; framework/security plus native WebSocket suites 697 passed; ruff, mypy, pyright clean"
sources:
  - id: ws-security
    resource: repo:src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake
    title: "Origin, connect token, epoch, revocation, and policy fingerprint checks"
  - id: principal
    resource: repo:src/py/vertebra/framework/security/_principal.py::Principal
    title: "Principal.from_jwt, AuthenticatedPrincipal, SecurityContext restrictions"
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: "Runtime plan policy_fingerprint and cached SecurityContext"
  - id: security-close
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "_emit_security_close accept-then-close pattern"
tags: [websocket, security, connect-token]
---

## Objective & Scope Boundary

Meet R5 and the end-to-end half of R6. This task makes no `SecurityPlugin` edit: `receive_route` (t03) stores the plan, and the cached `SecurityContext` feeds its guard. ch01:t19 adds the defensive `_routes_by_app` entry.

## Bounded Read Manifest

- `_websocket_routes.py`: `_admit`, `_deny` (t07, t08).
- `security/websocket.py`: `WebSocketSecurityConfig`, `WebSocketCloseCodes`, `extract_websocket_handshake`, `WebSocketConnectAuthorization` [^ws-security].
- `security/_principal.py`: `Principal.from_jwt`, `AuthenticatedPrincipal`, `SecurityContext`, `CredentialRestrictions` [^principal].
- `security/plugin.py`: `RUNTIME_PLAN_OPT_KEY`, `SecurityRuntimePlan.policy_fingerprint`, `_SECURITY_CONTEXT_STATE_KEY` [^security-plugin].
- `_ws_bridge.py`: `_emit_security_close` [^security-close].

## Symbol & Signature Contracts

- `security/websocket.py` adds a helper that stays out of `__all__`:

```python
def security_context_from_connect_authorization(
    authorization: WebSocketConnectAuthorization,
    *,
    client_ip: str,
    headers: Mapping[str, str],
) -> SecurityContext: ...
```

  - Builds the principal with `Principal.from_jwt(AuthenticatedPrincipal(sub=authorization.subject_id, scopes=<scopes>, claims=dict(authorization.claims)))`. Scopes come from a `scope` claim split on spaces or a `scopes` list claim.
  - Maps `restrictions`: one `CredentialRestrictions` becomes a 1-tuple, a sequence of them stays a tuple, `None` becomes `()`.
- `_admit` under `ws_security`:
  - Calls `extract_websocket_handshake(scope["headers"], scope["query_string"], config, route_name=match.full_path, policy_fingerprint=<plan fingerprint>)`. `full_path` is the mount prefix joined with the route template, so a token binds to exactly one route across the application tree; `route.name` is not used. The fingerprint comes from `WebSocketRouteMatch.security_plan`, which `from_app` reads from the owning app's `SecurityPlugin` through `SecurityPlugin._runtime_plan(app, handler_id)`, so plugin registration order cannot drop it; without a plugin it is `None`.
  - On failure, sends `websocket.accept`, then `websocket.close` with the result's close code, and returns false.
  - On success, stores the authorization in `request.state[WEBSOCKET_AUTHORIZATION_STATE_KEY]`, passes it to `WebSocket.authorization`, and stores the context in `request.state[_SECURITY_CONTEXT_STATE_KEY]`.
- When the owning app has a `SecurityPlugin`, `SecurityPlugin._resolve_connect_token_context(context, request)` runs before the context is cached:
  - With a `security_context_provider`, the provider's context replaces the token context and must authenticate the token's subject; token restrictions still apply.
  - Otherwise `identity_resolver` and then `authorization_resolver` run on the token principal, as they do for HTTP requests.
  - A rejection (`None` from `identity_resolver`, any `HTTPException`, or a provider that does not confirm the subject) sends `websocket.accept`, then `websocket.close` with `close_codes.unauthorized`.
- Without a plugin, the claims-derived principal is the identity.
- `WebSocketRouter.from_app` raises `ImproperConfigurationError` when two routes share a full path, which is also their connect-token route name.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| No token | accept, close `4401` |
| Token for another route or origin | accept, close `4403` |
| Store raises | accept, close `1013` |
| Token minted under another policy fingerprint | accept, close `4403` |
| Valid token, `requires_role("member")` and a `roles` claim with `member` | Handler runs |
| Valid token with restrictions | `effective_authorization` narrowed |
| `SecurityPlugin(require_default=True)`, no token route, no credentials | HTTP 401 from the plugin guard |
| `SecurityPlugin(require_default=True)`, `ws_security` route, valid token | Handler runs |
| Token issued for `/a/chat`, presented at `/b/chat`, or issued by route name or bare path | accept, close `4403` |
| Two `ws_security` routes resolve to the same full path | `ImproperConfigurationError` at router build |
| `identity_resolver` returns `None` or raises `HTTPException` | accept, close `4403` |
| `identity_resolver` or `authorization_resolver` changes roles | Guards and handlers see the resolved roles |
| `security_context_provider` confirms the token subject | Handler runs with the provider context |
| `security_context_provider` resolves another subject or none | accept, close `4403` |
| No `SecurityPlugin` | Claims-derived principal |
| `SecurityPlugin` without an authentication source, token restrictions or `authorization_resolver` narrow away a required capability | HTTP 403 |
| Plugin registered after the routes | Plan and fingerprint stay bound; resolvers still run |
| Route `auth=public()` | Handler runs without credentials |

## Public-Seam Test Blueprint

Use `MemoryWebSocketConnectTokenStore`, `WebSocketConnectTokenIssuer`, and a real `SecurityPlugin` with `JWTAuthGuard`. Drive `WebSocketRouteApp` through queue-backed ASGI callables.

| Test | Asserts |
| --- | --- |
| `test_connect_token_success_injects_authorization_and_principal` | Handler receives the authorization; roles, capabilities, tenant match `from_jwt` |
| `test_connect_token_failures_accept_then_close` | Parametrized 4401, 4403, 1013, with and without the extension |
| `test_policy_fingerprint_mismatch_closes_4403` | Token minted with another fingerprint |
| `test_restrictions_narrow_authorization` | Restricted capability missing from `effective_authorization` |
| `test_plugin_without_auth_source_keeps_the_handshake_context` | Parametrized restrictions and `authorization_resolver`: `requires_capability` refuses with 403 |
| `test_plugin_registered_after_routes_keeps_the_security_plan` | Late plugin: resolver rejection closes `4403`; a token without the fingerprint is refused |
| `test_security_plugin_required_policy_rejects_handshake_401` | 401 with `www-authenticate` |
| `test_security_plugin_accepts_connect_token_principal` | Accepted under `require_default=True` |
| `test_token_for_one_mounted_route_is_refused_on_another` | Token for `/a/chat`, or by name or bare path, closes `4403` at `/b/chat` |
| `test_secured_routes_sharing_a_token_route_name_fail_at_build` | `ImproperConfigurationError` naming the full path |
| `test_identity_resolver_rejecting_a_disabled_user_refuses_handshake` | `4403`, handler not run |
| `test_resolved_roles_are_what_guards_see` | Identity and authorization resolvers both drive guards |
| `test_without_plugin_claims_drive_guards` | Claims roles decide the guard |
| `test_custom_context_provider_must_confirm_token_subject` | Same subject runs, other subject closes `4403` |
| `test_resolver_permission_error_closes_unauthorized` | `PermissionDeniedException` detail is the close reason |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_websocket_routes.py src/py/vertebra/framework/security/websocket.py src/py/tests/unit/server/test_websocket_route_security.py
uv run --no-sync ruff format --check src/py/vertebra/server/_websocket_routes.py src/py/vertebra/framework/security/websocket.py src/py/tests/unit/server/test_websocket_route_security.py
uv run --no-sync mypy src/py/vertebra/server/_websocket_routes.py src/py/vertebra/framework/security/websocket.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_route_security.py src/py/tests/unit/server/test_websocket_route_app.py src/py/tests/unit/framework/security/test_security_platform_e2e.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and the existing security e2e suite passes.
- No HTTP route behaviour changes.

## Notes & Discoveries

- Connect tokens bind to `WebSocketRouteMatch.full_path`, and `SecurityPlugin._resolve_connect_token_context` re-resolves the token principal through `identity_resolver` and `authorization_resolver`, or `security_context_provider`, before the context is cached. The work spans `3fbf39e2b` (connect tokens), `e18072a07` (full-path binding), and `779097d07` (resolver hooks); `e18072a07` calls the plugin method that `779097d07` adds, so the tests pass from `779097d07` on.
- `_refresh_bound_route_metadata` keeps `RUNTIME_PLAN_OPT_KEY` when it rebuilds `opt`, and `from_app` attaches the owner's `SecurityPlugin` and its plan whenever one is installed (`8589acb8c`). `SecurityPlugin._route_for` falls back to the plugin-wide index when the per-app snapshot taken at app build lacks a route registered later.

[^ws-security]: repo:src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake
[^principal]: repo:src/py/vertebra/framework/security/_principal.py::Principal
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^security-close]: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
