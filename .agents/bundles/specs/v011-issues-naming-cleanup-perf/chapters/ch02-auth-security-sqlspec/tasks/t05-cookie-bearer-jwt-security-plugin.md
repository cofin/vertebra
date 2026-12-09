---
type: Task
id: "ch02-auth-security-sqlspec:t05"
chapter_id: ch02-auth-security-sqlspec
title: "Dual cookie and Bearer JWT authentication in SecurityConfig and SecurityPlugin"
description: "Add token_cookies to SecurityConfig and wire cookie-capable JWT authentication, CSRF separation, and SET_COOKIES_STATE_KEY flushing in SecurityPlugin (#306)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02-auth-security-sqlspec:t04"
read_set:
  - "src/py/vertebra/framework/security/_config.py:270-372"
  - "src/py/vertebra/framework/security/plugin.py:257-338"
  - "src/py/vertebra/framework/security/plugin.py:484-504"
  - "src/py/vertebra/framework/security/plugin.py:683-734"
  - "src/py/vertebra/framework/security/plugin.py:918-998"
  - "src/py/vertebra/framework/security/plugin.py:1071-1140"
  - "src/py/vertebra/framework/security/plugin.py:1231-1368"
  - "src/py/tests/unit/framework/security/test_plugin.py:843-910"
files:
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/plugin.py
tests:
  - src/py/tests/unit/framework/security/test_plugin.py
estimated_loc: 225
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-security-config
    resource: src/py/vertebra/framework/security/_config.py
    title: "SecurityConfig struct and validation"
  - id: src-security-plugin
    resource: src/py/vertebra/framework/security/plugin.py
    title: "SecurityPlugin authentication, CSRF, and before_send hooks"
  - id: src-test-plugin
    resource: src/py/tests/unit/framework/security/test_plugin.py
    title: "SecurityPlugin unit tests"
tags:
  - security
  - jwt
  - csrf
  - cookies
completed_at: 2026-12-09T21:30:28Z
blocked_reason: null
---

# Task t05 — Dual cookie and Bearer JWT authentication in SecurityConfig and SecurityPlugin

## Objective & Scope Boundary

Add cookie-carried JWT authentication to `SecurityConfig` [^src-security-config] and `SecurityPlugin` [^src-security-plugin] (`#306`, `REQ-03`). Requests presenting an access-token cookie authenticate via the built-in `"jwt_cookie"` mechanism and enforce CSRF on unsafe methods, while pure `Authorization: Bearer` requests with no security cookies stay CSRF-exempt when `csrf_exempt_header_credentials=True`. Always register `before_send` to flush `SET_COOKIES_STATE_KEY` whenever `token_cookies` is configured.

Out of scope: `vtb security routes` CLI changes and E2E multi-route tests (`t06`). Keep zero inline `#` comments and follow boundary-only validation.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/_config.py:270-372` — `SecurityConfig` fields and `__post_init__` (with `TokenCookieConfig` defined in the same module in `t04`).
- `src/py/vertebra/framework/security/plugin.py:257-338` — built-in mechanism registration (`"bearer"`, IAP), `_has_session_capable`, and public plugin properties.
- `src/py/vertebra/framework/security/plugin.py:484-504` — `needs_before_send` condition.
- `src/py/vertebra/framework/security/plugin.py:683-734` — `_derive_csrf_plan` and `security_before_send` flushing `SET_COOKIES_STATE_KEY`.
- `src/py/vertebra/framework/security/plugin.py:918-998` — `_can_exempt_header_csrf` and `_security_cookie_names`.
- `src/py/vertebra/framework/security/plugin.py:1071-1140` — `_resolve_context_sync` and `_resolve_context_async` mechanism dispatch guard.
- `src/py/vertebra/framework/security/plugin.py:1231-1368` — `_run_mechanism_sync`/`_async` and `_authenticate_bearer_sync`/`_async`.
- `src/py/tests/unit/framework/security/test_plugin.py:843-910` — existing `SecurityPlugin` unit test patterns [^src-test-plugin].

## Symbol & Signature Contracts

### `src/py/vertebra/framework/security/_config.py`

- Add optional field to `SecurityConfig`:
  ```python
  token_cookies: TokenCookieConfig | None = None
  ```
- Because `TokenCookieConfig` is defined directly in `_config.py` (added in `t04`), validate `self.token_cookies is None or isinstance(self.token_cookies, TokenCookieConfig)` inside `SecurityConfig.__post_init__` with zero imports from `refresh_tokens.py`, `_refresh_stores.py`, or `stores.py`. Raise `ImproperConfigurationError` when `token_cookies` has any other type.

### `src/py/vertebra/framework/security/plugin.py`

1. Add public typed properties on `SecurityPlugin`:
   - `@property def token_cookies(self) -> TokenCookieConfig | None` returning `self._config.token_cookies`.
   - `@property def mechanisms(self) -> tuple[AuthenticationMechanism, ...]` returning `self._mechanisms` so `cli/security.py` (`t06`) reads a public typed seam without accessing `_mechanisms`.
2. In `SecurityPlugin.__init__`:
   - When `(self._jwt_auth is not None or self._jwks_verifier is not None) and self._config.token_cookies is not None and "jwt_cookie" not in mech_names`:
     append:
     ```python
     AuthenticationMechanism(
         name="jwt_cookie",
         authenticate=self._builtin_cookie_jwt_placeholder,
         session_capable=True,
         header_credential=False,
         participates_by_default=True,
         security_scheme={
             "type": "apiKey",
             "in": "cookie",
             "name": self._config.token_cookies.access_cookie_name,
         },
         security_scheme_name="CookieJWTAuth",
         security_scheme_in="cookie",
     )
     ```
3. In `SecurityPlugin.on_app_init`:
   - Update `needs_before_send`:
     ```python
     needs_before_send = (
         headers_cfg is not None
         or self._csrf_middleware is not None
         or self._has_session_capable
         or self._config.token_cookies is not None
     )
     ```
   - Register `TokenCookieConfig` in `app_config.state["token_cookies"]` and `app_config.dependencies.setdefault(TokenCookieConfig, Provider.value(...))` when configured.
4. In `_security_cookie_names`:
   - When `self._config.token_cookies is not None`, add `self._config.token_cookies.access_cookie_name` and `self._config.token_cookies.refresh_cookie_name` to `names`.
5. In `_resolve_context_sync` (`src/py/vertebra/framework/security/plugin.py:1081`) and `_resolve_context_async` (`src/py/vertebra/framework/security/plugin.py:1116`):
   - Enter `_evaluate_mechanisms_sync` / `_evaluate_mechanisms_async` whenever `self._config.mechanisms or self._config.token_cookies is not None or (plan is not None and plan.alternatives)`. This ensures direct `SecurityContext` or `Principal` DI resolution without a compiled route plan still evaluates `"jwt_cookie"` alongside `"bearer"`.
6. In `_run_mechanism_sync` and `_run_mechanism_async`:
   - Dispatch `mech.authenticate is self._builtin_cookie_jwt_placeholder` to `_authenticate_cookie_jwt_sync(request, excluded)` and `_authenticate_cookie_jwt_async(request, excluded)`.
7. Add `_authenticate_cookie_jwt_sync`, `_authenticate_cookie_jwt_async`, and `@staticmethod def _builtin_cookie_jwt_placeholder(_request: Any) -> NoCredentials`:
   - Extract `raw_token = _find_cookie(request.headers.get_all("cookie"), self._config.token_cookies.access_cookie_name)`.
   - If `not raw_token`: return `NoCredentials()`.
   - Verify via `self._jwks_verifier.verify_token(raw_token, issuer=..., audience=..., revocation=...)` (async) and/or `self._jwt_auth.verify_token(raw_token, ...)` / `verify_token_async(raw_token, ...)` mirroring `_authenticate_bearer_*`.
   - On success, return `Authenticated(principal=Principal.from_jwt(authenticated), evidence=AuthenticationEvidence(mechanism="jwt_cookie", slot="cookie"))`.
   - On `JWKSUnavailableError` or `ServiceUnavailableException`: re-raise so fail-closed `503` propagates.
   - On `(ValueError, NotAuthorizedException)`: return `NoCredentials()` when `excluded` is `True`, else `InvalidCredentials(detail="Invalid authentication credentials")`.

## Edge Cases & Error Semantics

- **CSRF enforcement on cookie auth**: `"jwt_cookie"` sets `session_capable=True` and both cookie names join `_security_cookie_names()`. Any unsafe request (`POST`, `PUT`, `PATCH`, `DELETE`) carrying an access or refresh cookie returns `403` when the CSRF pair is missing or invalid, even alongside `Authorization: Bearer`.
- **Pure Bearer CSRF exemption**: An unsafe request carrying `Authorization: Bearer <valid_jwt>` and zero security cookies satisfies all 5 invariants in `_can_exempt_header_csrf` and succeeds without a CSRF token when `csrf_exempt_header_credentials=True`.
- **Cookie-only vs Bearer-only routes**: `auth=required("jwt_cookie")` rejects pure Bearer tokens; `auth=required("bearer")` rejects cookie-only tokens; default `auth=required()` accepts either.
- **Direct DI resolution without a route plan**: Calling the `SecurityContext` provider directly on a `Request` carrying an access-token cookie authenticates via `"jwt_cookie"` even when `mechanisms=()` and no compiled route plan exists.
- **Standalone cookie flush**: When `SecurityConfig(token_cookies=...)` is configured without CSRF, headers, or sessions, `before_send` still flushes `request.state[SET_COOKIES_STATE_KEY]` onto `Response`.
- **Zero eager runtime imports**: Importing `vertebra.framework.security._config` never imports `refresh_tokens.py`, `_refresh_stores.py`, or `stores.py`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/framework/security/test_plugin.py` [^src-test-plugin]:

- Test `SecurityConfig(token_cookies=...)` rejects non-`TokenCookieConfig` values with `ImproperConfigurationError`, and assert `plugin.mechanisms` exposes `"bearer"` and `"jwt_cookie"` as a public tuple.
- Test sync (`JWTAuthGuard`) and async (`JWTAuthGuard` with revocation + `JWKSVerifier`) authentication via the access cookie on `GET` and `POST` routes using `SyncTestClient` and `AsyncTestClient`.
- Test direct `SecurityContext` resolution (sync and async providers without a compiled route plan) authenticates a request carrying only the access-token cookie when `token_cookies` is set and `mechanisms=()`.
- Test invalid or revoked access cookie returns `401`.
- Test unsafe `POST` with `CsrfConfig` + `csrf_exempt_header_credentials=True`:
  - Cookie JWT without CSRF -> `403`; with valid CSRF -> `200`.
  - Pure Bearer without CSRF and without cookies -> `200`.
  - Bearer plus access or refresh cookie without CSRF -> `403`.
- Test `SET_COOKIES_STATE_KEY` flushing when `token_cookies` is set with `csrf=None`, `headers=None`, and no session mechanism.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_config.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/security/_config.py src/py/vertebra/framework/security/plugin.py src/py/tests/unit/framework/security/test_plugin.py
uv run --no-sync mypy src/py/vertebra/framework/security/_config.py src/py/vertebra/framework/security/plugin.py src/py/tests/unit/framework/security/test_plugin.py
uv run --no-sync pyright src/py/vertebra/framework/security/_config.py src/py/vertebra/framework/security/plugin.py
```

## Acceptance Criteria

- [x] `SecurityConfig.token_cookies` validates `TokenCookieConfig | None` directly in `_config.py` (zero runtime store imports), and `SecurityPlugin` exposes public `token_cookies` and `mechanisms` properties.
- [x] Built-in `"jwt_cookie"` mechanism authenticates access-token cookies for HMAC `JWTAuthGuard`, asymmetric `JWKSVerifier`, and direct `SecurityContext` DI resolution without a compiled route plan.
- [x] Cookie-bearing unsafe mutations enforce CSRF while pure Bearer clients stay exempt under `csrf_exempt_header_credentials=True`.
- [x] `SET_COOKIES_STATE_KEY` flushes whenever `token_cookies` is configured.
- [x] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- `TestClient` is renamed to `SyncTestClient` in `ch01-naming-sweep`; use `SyncTestClient` and `AsyncTestClient` in new tests.
- Running the full `src/py/tests/unit/framework/security/` directory shows all 446 non-export-list tests pass; `src/py/tests/unit/framework/security/test_principal.py::test_security_package_exports_public_surface` fails due to `t04` adding `TokenCookieConfig` and refresh-token symbols to `vertebra.framework.security.__all__` without updating `_EXPECTED_SECURITY_EXPORTS` (left untouched because `test_principal.py` is outside `t05` scope; recommend updating in `t06` or end-of-chapter cleanup).
- `UV_CACHE_DIR=/tmp/uv-cache` was required under the sandbox read-only home cache when invoking `uv run --no-sync`.

[^src-security-config]: `src/py/vertebra/framework/security/_config.py` — SecurityConfig struct and validation.
[^src-security-plugin]: `src/py/vertebra/framework/security/plugin.py` — SecurityPlugin authentication, CSRF, and before_send hooks.
[^src-test-plugin]: `src/py/tests/unit/framework/security/test_plugin.py` — SecurityPlugin unit tests.
