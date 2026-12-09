---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
parent_flow: v011-issues-naming-cleanup-perf
chapter_id: ch02-auth-security-sqlspec
title: "Passkey Signup, JWT Refresh Rotation & Native SQLSpecPlugin"
description: "Deliver passwordless passkey signup (#305), rotating JWT refresh tokens with cookie or Bearer auth (#306), and native SQLSpecPlugin without Litestar (#307)."
status: stable
state: completed
has_chapters: false
planning_status: complete
depends_on_chapters:
  - ch01-naming-sweep
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:27:00Z"
tags:
  - auth
  - security
  - passkeys
  - jwt
  - sqlspec
sources:
  - id: src-root-spec
    resource: .agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md
    title: "Root v0.11 specification"
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 research dossier"
  - id: src-passkeys
    resource: src/py/vertebra/framework/auth/passkeys.py
    title: "PasskeyService, PasskeyStore, and MemoryPasskeyStore"
  - id: src-local-auth
    resource: src/py/vertebra/framework/auth/local.py
    title: "LocalAccessTokenIssuer and LocalBearerIdentityResolver"
  - id: src-revocation
    resource: src/py/vertebra/framework/security/revocation.py
    title: "AccessTokenRevocationStore and SecurityEpochStore"
  - id: src-sessions
    resource: src/py/vertebra/framework/security/sessions.py
    title: "SessionAuthMechanism, SessionBindingConfig, and SET_COOKIES_STATE_KEY"
  - id: src-security-plugin
    resource: src/py/vertebra/framework/security/plugin.py
    title: "SecurityPlugin authentication, CSRF, and before_send wiring"
  - id: src-security-cli
    resource: src/py/vertebra/cli/security.py
    title: "Security routes CLI inspector"
  - id: src-alchemy-native
    resource: src/py/vertebra/extensions/alchemy/native.py
    title: "Native AlchemyPlugin blueprint"
  - id: src-alchemy-cli
    resource: src/py/vertebra/extensions/alchemy/cli.py
    title: "Native vtb db CLI registration blueprint"
  - id: src-sqlspec-plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec proxy configs and plugin factory"
  - id: src-sqlspec-init
    resource: src/py/vertebra/extensions/sqlspec/__init__.py
    title: "SQLSpec extension lazy exports"
---

# Chapter 02 — Passkey Signup, JWT Refresh Rotation & Native SQLSpecPlugin

<!-- truth: start -->
- This chapter delivers GitHub issues `#305`, `#306`, and `#307` on top of the clean-break names landed in `ch01-naming-sweep` (`MemoryPasskeyStore`, `SyncTestClient`, `SyncBrokerTransport`, `AsyncBrokerTransport`) [^src-root-spec].
- Issue `#305` adds `PasskeySignupResult`, `PasskeyService.begin_signup`, `PasskeyService.finish_signup`, and `PasskeyStore.bind_user_handle` so new users sign up with a discoverable passkey without an existing subject [^src-passkeys].
- Issue `#306` adds SHA-256 refresh-token stores (`MemoryRefreshTokenStore`, `KVRefreshTokenStore`, `SQLSpecRefreshTokenStore`), `RefreshTokenService`, `TokenCookieConfig`, `TokenPair`, and `TokenPairService`. It also extends `LocalAccessTokenIssuer` for `Principal` and explicit claims, wires dual cookie/Bearer JWT auth into `SecurityPlugin`, and reports auth modes in `vtb security routes` [^src-local-auth] [^src-security-plugin] [^src-security-cli].
- Issue `#307` implements native `SQLSpecPlugin(InitPlugin, CLIPlugin)` in `src/py/vertebra/extensions/sqlspec/native.py` and CLI registration in `src/py/vertebra/extensions/sqlspec/cli.py` with zero `litestar` imports, while preserving Litestar support through `create_sqlspec_plugin(..., framework="litestar")` [^src-alchemy-native] [^src-sqlspec-plugin].
- Cross-chapter ordering runs `ch02-auth-security-sqlspec` in Step 2 alongside `ch03-testing-static-live-wasm` and `ch04-build-pipeline-and-webmcp` on separate files, before `ch05-dead-code-deslop-and-hygiene` (Step 3) edits shared SQLSpec files.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Application developers gain three capabilities in this chapter. First, users can register an account directly with a passkey without creating a password first (`#305`). Second, browser and API clients can share one JWT stack with single-use rotating refresh tokens, automatic replay containment, `HttpOnly` cookie delivery, CSRF protection for browsers, and pure Bearer auth for API clients (`#306`). Third, Vertebra applications can wire SQLSpec pools, request-scoped sessions, transaction commit or rollback hooks, and migration CLI commands through native `SQLSpecPlugin` without installing Litestar (`#307`).

Every contract in this chapter builds on verified repository seams from commit `13bb251` [^src-root-spec] [^src-research]. Because `ch01-naming-sweep` completes in Step 1, every worksheet targets post-sweep names such as `MemoryPasskeyStore`, `SyncTestClient`, and `KVRateLimitStore`. In the cross-chapter DAG, `ch02-auth-security-sqlspec` executes in Step 2 on separate files from `ch03-testing-static-live-wasm` and `ch04-build-pipeline-and-webmcp`, completing before `ch05-dead-code-deslop-and-hygiene` (Step 3) touches `extensions/sqlspec/plugin.py` and `test_driver.py`.

## 2. Requirements, Concrete Contracts & Architecture

### Issue `#305` (`REQ-02`) — Passwordless Passkey Signup

- Extend `_Operation` in `src/py/vertebra/framework/auth/passkeys.py` [^src-passkeys] to `Literal["registration", "authentication", "signup"]`.
- Add `PasskeySignupResult(msgspec.Struct, frozen=True, kw_only=True)` carrying `principal: Principal` and `credential: PasskeyCredential`, exported from `vertebra.framework.auth.passkeys` and lazily from `vertebra.framework.auth`. Omit `gc=False` because `Principal` holds mutable `claims` and arbitrary `user` objects.
- Add `async def bind_user_handle(self, rp_id: str, tenant_id: str | None, subject: str, user_handle: bytes) -> None` to `PasskeyStore` and `MemoryPasskeyStore`. The method stays idempotent for matching `(rp_id, tenant_id, subject, user_handle)` tuples and raises `PasskeyError` on subject or handle conflicts.
- Add `PasskeyService.begin_signup` and `PasskeyService.finish_signup` decorated with `_record_ceremony("signup_options")` and `_record_ceremony("signup_verify")`.
- `finish_signup` consumes the single-use challenge before verifying attestation, verifies attestation and rejects duplicate `credential_id` values before invoking `create_account`, binds the user handle, and inserts the credential atomically.

### Issue `#306` (`REQ-03`) — Refresh-Token Rotation & Dual Cookie/Bearer JWT Auth

- Add `src/py/vertebra/framework/security/_refresh_stores.py` holding `RefreshRotationOutcome`, `RefreshTokenConfig`, `RefreshTokenRecord`, `RefreshRotationResult`, `RefreshTokenStore`, `MemoryRefreshTokenStore`, `KVRefreshTokenStore`, and `SQLSpecRefreshTokenStore`.
- Store only 64-character lowercase SHA-256 hex digests (`token_hash`) and never raw refresh tokens. Track `token_id`, `token_hash`, `family_id`, `subject`, `tenant_id`, `security_epoch`, `scopes`, `amr`, `issued_at`, `expires_at`, `rotated_at`, `revoked_at`, and `replaced_by_id`.
- Atomic single-use rotation keeps rotated records until expiry so re-presenting a rotated token returns `REPLAY_DETECTED` and revokes the entire `family_id`. Presenting an explicitly revoked unrotated token or a token in a revoked family returns `REVOKED` without bumping the subject-wide security epoch. `KVRefreshTokenStore` persists a per-family revocation marker checked on every rotation.
- Extend `LocalAccessTokenIssuer` [^src-local-auth] with `Principal` support on `issue(...)` and an explicit `issue_claims(...)` method while preserving `LocalAccountState` behavior. Protect all security-enforced claims (`scope`, `tenant_id`, `auth_time`, `amr`, `security_traits`, plus JWT core claims) against `extra_claims` overrides, and propagate `tenant_id` in `LocalBearerIdentityResolver`.
- Define `TokenCookieConfig` in `src/py/vertebra/framework/security/_config.py` (avoiding eager runtime store imports) and add `src/py/vertebra/framework/security/refresh_tokens.py` implementing `TokenPair`, `RefreshTokenService` (using `REFRESH_ROTATE`, `SecurityEventSink`, and optional `SecurityEpochStore.bump_epoch` on replay), and `TokenPairService`. Re-export all 12 symbols from `refresh_tokens.py` and `vertebra.framework.security`.
- Enforce RFC 6265bis `__Host-` and `__Secure-` rules in `TokenCookieConfig` and redact raw access tokens, refresh tokens, and hashes in `__repr__`.
- Add `token_cookies: TokenCookieConfig | None = None` to `SecurityConfig`, expose public `mechanisms` and `token_cookies` properties on `SecurityPlugin` [^src-security-plugin], and wire built-in `"jwt_cookie"` (`session_capable=True`, `header_credential=False`) authentication alongside `"bearer"` (`header_credential=True`). Enter mechanism evaluation in `_resolve_context_sync` and `_resolve_context_async` whenever `token_cookies` is set. Register both cookie names in `_security_cookie_names()` so browser mutations enforce CSRF while pure Bearer clients stay exempt under `csrf_exempt_header_credentials=True`. Flush `SET_COOKIES_STATE_KEY` in `before_send` whenever `token_cookies` is configured.
- Update `vtb security routes` [^src-security-cli] to inspect `SecurityPlugin.mechanisms` and emit per-route `auth_modes` and `transports` in JSON output and a `Modes` column in table output while keeping existing columns and JSON keys unchanged.

### Issue `#307` (`REQ-04`) — Native `SQLSpecPlugin` Without Litestar

- Implement `SQLSpecPlugin(InitPlugin, CLIPlugin)` in `src/py/vertebra/extensions/sqlspec/native.py`, mirroring `AlchemyPlugin` [^src-alchemy-native]. Accept one config, a sequence of configs (`SyncDatabaseConfig`, `AsyncDatabaseConfig`, `NoPoolSyncConfig`, `NoPoolAsyncConfig`, Vertebra adapter configs, or proxy configs), or a `SQLSpec` container.
- Resolve per-config options from `extension_config.get("vertebra")` with per-key fallback to `extension_config.get("litestar")`: `session_key`, `connection_key`, `pool_key`, `commit_mode`, `extra_commit_statuses`, `extra_rollback_statuses`, `disable_di`, and `manage_lifespan`.
- Register `SQLSpec` under `app.state["sqlspec"]` and non-`None` managed pools under `app.state[pool_key]`, awaiting `create_pool()` and `close_pool()` only when awaitable. Register DI v3 providers for `SQLSpec`, pools, request-scoped sessions (`session_key` and default `driver_type`), and request-scoped connections (`connection_key` and default `connection_type` reading `session.connection`).
- Finalize HTTP request transactions in `before_send`, `before_send.on_direct_submit`, and `after_exception`, while finalizing non-HTTP `DIContext("request")` sessions in generator teardown. Roll back lingering sessions and close managed pools in `on_shutdown`.
- Implement `src/py/vertebra/extensions/sqlspec/cli.py` mirroring `extensions/alchemy/cli.py` [^src-alchemy-cli], using a `VertebraGroup` subclass that handles `aliases` passed by `sqlspec.cli.add_migration_commands`. Import `resolve_config_sync` and `discover_config_from_pyproject` from `sqlspec.utils.config_tools` and feed discovered paths through `resolve_config_sync`. Register `vtb sqlspec` always and `vtb db` when `"db"` is unclaimed.
- Export native `SQLSpecPlugin` from `vertebra.extensions.sqlspec` [^src-sqlspec-init] and `vertebra.extensions.sqlspec.plugin` [^src-sqlspec-plugin] without importing `litestar`, and add `framework: Literal["vertebra", "litestar"] = "litestar"` to `create_sqlspec_plugin`.

### Non-Goals / Out-of-Scope

- Do not add compatibility aliases for any renamed symbol from `ch01-naming-sweep`.
- Do not remove Litestar support from `create_sqlspec_plugin(..., framework="litestar")`.
- Do not import `litestar`, `sqlspec.extensions.litestar`, or private `sqlspec.*` modules in `extensions/sqlspec/native.py` or `extensions/sqlspec/cli.py`.
- Do not add `vertebra.framework` imports anywhere under `vertebra.db`.
- Do not implement OpenAPI schema plugin hooks on `SQLSpecPlugin` or alter `AlchemyPlugin`.
- Do not introduce new third-party runtime dependencies.

### Failure Modes / Invariants

- **Challenge and attestation ordering (`#305`)**: `finish_signup` must consume the challenge once before WebAuthn verification and reject bad proofs or duplicate `credential_id` values before invoking `create_account`.
- **Fail-closed refresh rotation (`#306`)**: Raw refresh tokens never persist to storage or appear in `__repr__`. Re-presenting a rotated token returns `REPLAY_DETECTED`, revokes the full `family_id`, and optionally bumps `SecurityEpochStore`. Presenting an explicitly revoked unrotated token or revoked family returns `REVOKED` without bumping the subject-wide epoch. Store or epoch-store outages return `RefreshRotationOutcome.UNAVAILABLE`.
- **Cookie/Bearer CSRF separation (`#306`)**: Any request carrying an access, refresh, CSRF, or session cookie cannot qualify for `csrf_exempt_header_credentials`. Pure `Authorization: Bearer` requests without security cookies remain CSRF-exempt.
- **HTTP request finalization ordering (`#307`)**: Because Vertebra exits request `DIContext` before running `before_send` and `on_direct_submit`, HTTP session generators keep the entered session context open until `before_send`, `on_direct_submit`, `after_exception`, or `_shutdown` finalizes and exits it.
- **Import boundaries (`#307`)**: Importing `SQLSpecPlugin` or calling `create_sqlspec_plugin(..., framework="vertebra")` must succeed in a subprocess with `sys.modules["litestar"] = None`.
- **Code style invariants**: Follow PEP 585/604/695 typing, zero inline `#` comments in Python files, JSON via `vertebra.utils.serializers`, and boundary-only validation. Use `msgspec.Struct(frozen=True, gc=False)` only for acyclic scalar or tuple value objects, omitting `gc=False` when fields hold mutable containers or arbitrary objects.

## 3. Documentation & OKF Knowledge Plan

- Update `docs/reference/auth.md` with `PasskeySignupResult`, `PasskeyService.begin_signup`, `PasskeyService.finish_signup`, and refresh-token service reference directives (`t10`).
- Update `docs/reference/extensions.md` to add native `SQLSpecPlugin` (`vertebra.extensions.sqlspec.native.SQLSpecPlugin`) and `create_sqlspec_plugin` under `## SQLSpec Integration` (`t10`).
- Update `docs/usage/databases.md` and `docs/usage/extensions.md` to show native `SQLSpecPlugin` usage on `Vertebra` without Litestar, `create_sqlspec_plugin(..., framework="litestar")` for Litestar apps, and `vtb sqlspec` migration commands (`t10`).
- Defer `.agents/bundles/knowledge/**` updates to closeout after implementation verification, keeping user docs free of contributor `make` commands.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task ID | Deliverable Scope | Primary Seam(s) | Verification Strategy |
| :--- | :--- | :--- | :--- | :--- |
| `REQ-02` | `ch02-auth-security-sqlspec:t01` | Passkey signup result, service ceremonies, and handle binding | `framework/auth/passkeys.py`, `framework/auth/__init__.py` | `behavior_tdd` |
| `REQ-03` | `ch02-auth-security-sqlspec:t02` | Refresh-token models and Memory, KV, and SQLSpec stores | `framework/security/_refresh_stores.py` | `behavior_tdd` |
| `REQ-03` | `ch02-auth-security-sqlspec:t03` | `LocalAccessTokenIssuer` Principal and explicit claims issuance | `framework/auth/local.py` | `behavior_tdd` |
| `REQ-03` | `ch02-auth-security-sqlspec:t04` | `TokenCookieConfig`, `RefreshTokenService`, `TokenPair`, `TokenPairService`, exports | `framework/security/_config.py`, `framework/security/refresh_tokens.py`, `framework/security/__init__.py` | `behavior_tdd` |
| `REQ-03` | `ch02-auth-security-sqlspec:t05` | Cookie/Bearer JWT auth, CSRF separation, and `before_send` cookie flush | `framework/security/_config.py`, `framework/security/plugin.py` | `behavior_tdd` |
| `REQ-03` | `ch02-auth-security-sqlspec:t06` | `vtb security routes` auth modes and full dual-auth E2E flow | `cli/security.py`, `tests/.../test_security_platform_e2e.py` | `integration_acceptance` |
| `REQ-04` | `ch02-auth-security-sqlspec:t07` | Native `SQLSpecPlugin` lifecycle, DI providers, and transaction hooks | `extensions/sqlspec/native.py` | `behavior_tdd` |
| `REQ-04` | `ch02-auth-security-sqlspec:t08` | Native `vtb sqlspec` CLI group and AST import-boundary checks | `extensions/sqlspec/cli.py`, `tests/.../test_import_boundaries.py` | `behavior_tdd` |
| `REQ-04` | `ch02-auth-security-sqlspec:t09` | Native `SQLSpecPlugin` exports and `create_sqlspec_plugin` framework switch | `extensions/sqlspec/plugin.py`, `extensions/sqlspec/__init__.py` | `integration_acceptance` |
| `REQ-02`, `REQ-03`, `REQ-04` | `ch02-auth-security-sqlspec:t10` | User and API reference docs for passkey signup, refresh tokens, and SQLSpecPlugin | `docs/reference/{auth,extensions}.md`, `docs/usage/{databases,extensions}.md` | `documentation_validation` |

## 5. Implementation Plan

### Execution Steps & Parallelism

1. **Step 1 (4 parallel tasks — separate files and tests)**: Run `t01`, `t02`, `t03`, and `t07` concurrently.
2. **Step 2 (3 parallel tasks after Step 1)**: Run `t04` (after `t02` and `t03`), `t08` (after `t07`), and `t09` (after `t07`) concurrently.
3. **Step 3 (1 task after `t04`)**: Run `t05` to wire cookie/Bearer JWT auth into `SecurityConfig` and `SecurityPlugin`.
4. **Step 4 (1 task after `t05`)**: Run `t06` to add `vtb security routes` auth modes and end-to-end dual-auth tests.
5. **Step 5 (1 task after `t01`, `t06`, `t08`, `t09`)**: Run `t10` to update API and user documentation and run `make docs`.

### Task Checklist

- [x] ch02-auth-security-sqlspec:t01 — Passwordless first-time passkey signup and user-handle binding (tasks/t01-passkey-signup.md)
- [x] ch02-auth-security-sqlspec:t02 — Refresh-token models and Memory, KV, and SQLSpec stores (tasks/t02-refresh-token-stores.md)
- [x] ch02-auth-security-sqlspec:t03 — LocalAccessTokenIssuer Principal and explicit claims issuance (tasks/t03-local-token-issuer-principal-claims.md)
- [x] ch02-auth-security-sqlspec:t04 — RefreshTokenService, TokenCookieConfig, TokenPair, and TokenPairService (tasks/t04-refresh-and-token-pair-services.md)
- [x] ch02-auth-security-sqlspec:t05 — Dual cookie and Bearer JWT authentication in SecurityConfig and SecurityPlugin (tasks/t05-cookie-bearer-jwt-security-plugin.md)
- [x] ch02-auth-security-sqlspec:t06 — Auth modes in vtb security routes and dual-auth E2E coverage (tasks/t06-security-routes-cli-and-e2e.md)
- [x] ch02-auth-security-sqlspec:t07 — Native SQLSpecPlugin lifecycle, DI v3 providers, and transaction hooks (tasks/t07-native-sqlspec-plugin.md)
- [x] ch02-auth-security-sqlspec:t08 — Native SQLSpec CLI registration and import-boundary checks (tasks/t08-sqlspec-cli-and-import-boundaries.md)
- [x] ch02-auth-security-sqlspec:t09 — Native SQLSpecPlugin exports and create_sqlspec_plugin framework switch (tasks/t09-sqlspec-exports-and-plugin-factory.md)
- [x] ch02-auth-security-sqlspec:t10 — Reference and usage documentation for passkey signup, refresh tokens, and SQLSpecPlugin (tasks/t10-auth-security-sqlspec-docs.md)

### Chapter Verification Commands

Run targeted unit suites for all touched areas:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_passkeys.py src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py src/py/tests/unit/framework/security/test_refresh_tokens.py src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_security_platform_runtime.py src/py/tests/unit/framework/security/test_security_platform_e2e.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/db/test_import_boundaries.py -q --tb=short
```

Run static checks and docs validation:

```bash
make lint-py && make review-check && make docs
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state**: `status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: 13bb251`.
- **Completed tasks**: `0` of `10`.
- **Remaining tasks**: `t01`, `t02`, `t03`, `t04`, `t05`, `t06`, `t07`, `t08`, `t09`, and `t10`.
- **Blocked on**: `ch01-naming-sweep` completion before Step 2 execution starts.
- **Unblocks**: `ch05-dead-code-deslop-and-hygiene` (Step 3) and `ch06-performance-optimizations` (Step 4), ensuring `t09` edits to `extensions/sqlspec/plugin.py` and `test_driver.py` finish before `ch05:t07` runs.

[^src-root-spec]: `.agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md` — Root v0.11 specification.
[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 research dossier.
[^src-passkeys]: `src/py/vertebra/framework/auth/passkeys.py` — PasskeyService, PasskeyStore, and MemoryPasskeyStore.
[^src-local-auth]: `src/py/vertebra/framework/auth/local.py` — LocalAccessTokenIssuer and LocalBearerIdentityResolver.
[^src-revocation]: `src/py/vertebra/framework/security/revocation.py` — AccessTokenRevocationStore and SecurityEpochStore.
[^src-sessions]: `src/py/vertebra/framework/security/sessions.py` — SessionAuthMechanism, SessionBindingConfig, and SET_COOKIES_STATE_KEY.
[^src-security-plugin]: `src/py/vertebra/framework/security/plugin.py` — SecurityPlugin authentication, CSRF, and before_send wiring.
[^src-security-cli]: `src/py/vertebra/cli/security.py` — Security routes CLI inspector.
[^src-alchemy-native]: `src/py/vertebra/extensions/alchemy/native.py` — Native AlchemyPlugin blueprint.
[^src-alchemy-cli]: `src/py/vertebra/extensions/alchemy/cli.py` — Native vtb db CLI registration blueprint.
[^src-sqlspec-plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec proxy configs and plugin factory.
[^src-sqlspec-init]: `src/py/vertebra/extensions/sqlspec/__init__.py` — SQLSpec extension lazy exports.
