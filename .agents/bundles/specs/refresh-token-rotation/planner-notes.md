# Planner Notes: refresh-token-rotation

## Files Written

- `spec.md`
- `tasks/t01-delivery-dtos-and-session-logout.md`
- `tasks/t02-cookieless-csrf-exemption.md`
- `tasks/t03-plugin-token-endpoints.md`
- `tasks/t04-token-endpoint-docs.md`

## Task Summaries

- `refresh-token-rotation:t01` — Add `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, `TokenErrorResponse`, `RefreshTokenService.find`, `TokenPairService.deliver` / `end_session`, and the `refresh_service` and `revocation_store` properties; export them.
- `refresh-token-rotation:t02` — Add `SecurityRuntimePlan.csrf_exempt_cookieless`, compile it from route opt, skip CSRF for cookieless requests, and label it in `vtb security routes`.
- `refresh-token-rotation:t03` — Add `TokenRouteConfig` and `SecurityPlugin(token_pairs=..., token_routes=...)` with DI providers, startup checks against the stores the verifiers actually consult, and a private `_token_endpoints.py` serving refresh and logout.
- `refresh-token-rotation:t04` — Document the endpoints, DTOs, CSRF flag, and CLI label in usage docs, API reference, both changelog copies, and the framework subdomains chapter.

## Root Spec Issues

None. Single-chapter layout: stores and rotation already ship, so the remaining work has no checkpoint that needs its own chapter.

## Open Questions

The plan uses these defaults. The user can override any of them at approval.

1. Refresh failures return `401 invalid_grant`, matching the existing e2e test and common SPA and native client handling. RFC 6749 section 5.2 uses `400`.
2. Cookie-delivery endpoints require `CsrfConfig` at startup, even with `SameSite=Strict` cookies.
3. Refresh error bodies include `outcome` (for example `replay_detected`) so clients can force re-login.
4. Built-in endpoints default to `include_in_schema=False` because their bodies are decoded manually; typed OpenAPI schemas belong in a follow-up spec.
