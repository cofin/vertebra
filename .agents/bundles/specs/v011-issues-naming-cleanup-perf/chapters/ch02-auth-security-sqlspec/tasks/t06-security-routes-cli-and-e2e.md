---
type: Task
id: "ch02-auth-security-sqlspec:t06"
chapter_id: ch02-auth-security-sqlspec
title: "Auth modes in vtb security routes and dual-auth E2E coverage"
description: "Expose per-route cookie and Bearer auth modes in vtb security routes and add end-to-end dual-auth refresh rotation tests (#306)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch02-auth-security-sqlspec:t05"
read_set:
  - "src/py/vertebra/cli/security.py:48-222"
  - "src/py/tests/unit/framework/security/test_security_platform_runtime.py:897-971"
  - "src/py/tests/unit/framework/security/test_security_platform_e2e.py:1-125"
files:
  - src/py/vertebra/cli/security.py
tests:
  - src/py/tests/unit/framework/security/test_security_platform_e2e.py
estimated_loc: 185
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-security-cli
    resource: src/py/vertebra/cli/security.py
    title: "vtb security routes CLI implementation"
  - id: src-test-runtime
    resource: src/py/tests/unit/framework/security/test_security_platform_runtime.py
    title: "Existing vtb security routes CLI tests"
  - id: src-test-e2e
    resource: src/py/tests/unit/framework/security/test_security_platform_e2e.py
    title: "Security platform end-to-end test suite"
tags:
  - security
  - cli
  - jwt
  - integration
completed_at: 2026-12-09T21:38:08Z
blocked_reason: null
---

# Task t06 — Auth modes in vtb security routes and dual-auth E2E coverage

## Objective & Scope Boundary

Surface per-route authentication modes and transport kinds (such as `bearer` header and `jwt_cookie` cookie) in `vtb security routes` (`src/py/vertebra/cli/security.py` [^src-security-cli]). Add an end-to-end test in `src/py/tests/unit/framework/security/test_security_platform_e2e.py` [^src-test-e2e] covering login, dual cookie/Bearer JWT auth, CSRF separation, refresh rotation, replay revocation, epoch bump, and CLI inspection (`#306`, `REQ-03`).

Out of scope: modifying existing `vtb security routes` column names or breaking existing JSON fields asserted in `test_security_platform_runtime.py` [^src-test-runtime]. Keep zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/cli/security.py:48-222` — `_SecurityRouteEntry`, `_SecurityRoutesReport`, `_build_security_routes_report`, and `_format_report_text`.
- `src/py/tests/unit/framework/security/test_security_platform_runtime.py:897-971` — existing `vtb security routes` table and JSON assertions.
- `src/py/tests/unit/framework/security/test_security_platform_e2e.py:1-125` — E2E imports, fixtures, and secrets.

## Symbol & Signature Contracts

### `src/py/vertebra/cli/security.py`

1. Extend `_SecurityRouteEntry`:
   ```python
   class _SecurityRouteEntry(msgspec.Struct, frozen=True, gc=False, kw_only=True):
       """Compiled security posture summary for a single HTTP route."""

       path: str
       method: str
       policy: str
       auth: bool
       auth_modes: tuple[str, ...] = ()
       transports: tuple[str, ...] = ()
       csrf: str
       guards: tuple[str, ...] = ()
       excluded_with_guards: bool = False
   ```
2. Add private helpers `_extract_auth_modes` and `_resolve_mechanism_transports`:
   - Read registered `SecurityPlugin` from `app.state.get("security_plugin")` (if present) and inspect its public `plugin.mechanisms` property (`header_credential`, `session_capable`, `security_scheme_in`) added in `t05`, without accessing private `_mechanisms`.
   - Collect ordered unique mechanism names across `plan.alternatives` into `auth_modes` (empty tuple when `plan` is `None`, `public`, or `exclude`).
   - Derive ordered unique `transports` from each mechanism's transport kind: `"cookie"` when `session_capable` or `security_scheme_in == "cookie"`, `"header"` when `header_credential`, else `"custom"`.
3. Update `_format_report_text`:
   - Use headers `("Path", "Method", "Policy", "Auth", "Modes", "CSRF", "Guards")` so all six original column headings remain intact.
   - Format `Modes` as comma-separated `<name> (<transport>)` entries (for example `bearer (header), jwt_cookie (cookie)`) or `"-"` when `auth_modes` is empty.
   - Keep `--json` serialization emitting `auth_modes` and `transports` lists alongside existing keys (`path`, `method`, `policy`, `auth`, `csrf`, `guards`, `excluded_with_guards`).

## Edge Cases & Error Semantics

- **Routes without `SecurityPlugin` or without alternatives**: `auth_modes` and `transports` stay `()` and table `Modes` renders `"-"`.
- **Fallback when `security_plugin` is absent from `app.state`**: Still emit `auth_modes` from `plan.alternatives` with `transports=()` and render bare mechanism names in `Modes`.
- **Backward compatibility with existing CLI tests**: `test_vtb_security_routes_cli_table_json_and_excluded_guards_warning` continues to pass without modification.

## Public-Seam Test Blueprint

In `src/py/tests/unit/framework/security/test_security_platform_e2e.py` [^src-test-e2e]:

- Add an end-to-end async test using `AsyncTestClient` wiring:
  - `LocalAccessTokenIssuer` (`KeyRing`), `MemoryRefreshTokenStore`, `MemorySecurityEpochStore`, `MemoryAccessTokenRevocationStore`, `RefreshTokenService`, `TokenCookieConfig(access_cookie_name="vtb_access", refresh_cookie_name="vtb_refresh", secure=False, allow_insecure=True)`, `TokenPairService`, `JWTAuthGuard`, and `SecurityPlugin(SecurityConfig(csrf=..., csrf_exempt_header_credentials=True, token_cookies=..., revocation_store=..., require_default=True), jwt_auth=...)`.
  - Routes: `GET /auth/csrf` (`public(issue_csrf_cookie=True)`), `POST /auth/login` (`public()` issuing `TokenPair` and cookies), `POST /auth/refresh` (`public()` rotating from cookie or body), `GET /api/me` (`required()`), and `POST /api/orders` (`required()`).
- Assert:
  1. Login returns `TokenPair` JSON and emits both `HttpOnly` `Set-Cookie` headers through `before_send`.
  2. Browser client calling `GET /api/me` with cookies succeeds (`200`).
  3. Browser client calling `POST /api/orders` with cookies and no CSRF token fails (`403`); adding the double-submit CSRF header succeeds (`200`).
  4. Pure API client calling `POST /api/orders` with `Authorization: Bearer <access_token>` and no cookies succeeds (`200`) without CSRF.
  5. Refreshing via `/auth/refresh` returns a rotated pair and updates cookies. Replaying the spent refresh token returns `REPLAY_DETECTED`, revokes the full family, bumps `MemorySecurityEpochStore`, and clears browser cookies. Presenting the newer child refresh token then fails with `REVOKED`.
  6. Invoking `CliRunner().invoke(cli, ["security", "routes", ...])` in text and `--json` modes displays `bearer (header), jwt_cookie (cookie)`, `"auth_modes": ["bearer", "jwt_cookie"]`, and `"transports": ["header", "cookie"]`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/security/test_security_platform_runtime.py src/py/tests/unit/framework/security/test_security_platform_e2e.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/cli/security.py src/py/tests/unit/framework/security/test_security_platform_e2e.py
uv run --no-sync mypy src/py/vertebra/cli/security.py src/py/tests/unit/framework/security/test_security_platform_e2e.py
uv run --no-sync pyright src/py/vertebra/cli/security.py
```

## Acceptance Criteria

- [x] `vtb security routes` emits `Modes` in table output and `auth_modes` plus `transports` in `--json` output while keeping all existing columns and keys intact.
- [x] Existing `test_security_platform_runtime.py` CLI tests pass unchanged.
- [x] End-to-end dual cookie/Bearer JWT, CSRF separation, cookie flush, and refresh replay containment tests pass in `test_security_platform_e2e.py`.
- [x] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- Use post-`ch01` `SyncTestClient` and `AsyncTestClient` imports in `test_security_platform_e2e.py`.
- `_format_report_text` accepts optional `mechanism_transports` so routes sharing a transport kind across multiple mechanisms (for example `api_key` and `bearer`, both `header`) render `<name> (<transport>)` for every mechanism while keeping `transports` ordered and deduplicated in JSON output.
- Full workspace `make lint` was deferred to the end-of-chapter verifier so this job does not mutate uncommitted files outside owned paths; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` all passed with `0` errors.

[^src-security-cli]: `src/py/vertebra/cli/security.py` — vtb security routes CLI implementation.
[^src-test-runtime]: `src/py/tests/unit/framework/security/test_security_platform_runtime.py` — Existing vtb security routes CLI tests.
[^src-test-e2e]: `src/py/tests/unit/framework/security/test_security_platform_e2e.py` — Security platform end-to-end test suite.
