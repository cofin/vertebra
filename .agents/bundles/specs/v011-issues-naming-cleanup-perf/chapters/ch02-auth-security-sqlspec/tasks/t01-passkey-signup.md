---
type: Task
id: "ch02-auth-security-sqlspec:t01"
chapter_id: ch02-auth-security-sqlspec
title: "Passwordless first-time passkey signup and user-handle binding"
description: "Add PasskeySignupResult, PasskeyService.begin_signup and finish_signup, and PasskeyStore.bind_user_handle for passwordless signup (#305)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/auth/passkeys.py:31-46"
  - "src/py/vertebra/framework/auth/passkeys.py:133-270"
  - "src/py/vertebra/framework/auth/passkeys.py:336-462"
  - "src/py/vertebra/framework/auth/passkeys.py:531-662"
  - "src/py/vertebra/framework/auth/__init__.py:150-166"
  - "src/py/vertebra/framework/auth/__init__.py:240-255"
  - "src/py/vertebra/framework/auth/__init__.py:394-409"
  - "src/py/tests/unit/framework/test_passkeys.py:1-140"
files:
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/auth/__init__.py
tests:
  - src/py/tests/unit/framework/test_passkeys.py
estimated_loc: 185
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-passkeys
    resource: src/py/vertebra/framework/auth/passkeys.py
    title: "PasskeyService, PasskeyStore, and MemoryPasskeyStore"
  - id: src-auth-init
    resource: src/py/vertebra/framework/auth/__init__.py
    title: "Auth package lazy export table"
  - id: src-test-passkeys
    resource: src/py/tests/unit/framework/test_passkeys.py
    title: "WebAuthn passkey ceremony tests"
tags:
  - auth
  - passkeys
  - webauthn
completed_at: 2026-12-09T21:10:58Z
blocked_reason: null
---

# Task t01 — Passwordless first-time passkey signup and user-handle binding

## Objective & Scope Boundary

Enable unauthenticated users to create a new account directly with a discoverable WebAuthn passkey (`#305`, `REQ-02`). Add `PasskeySignupResult`, `PasskeyService.begin_signup`, `PasskeyService.finish_signup`, and `PasskeyStore.bind_user_handle` in `src/py/vertebra/framework/auth/passkeys.py` [^src-passkeys], and lazily re-export `PasskeySignupResult` from `src/py/vertebra/framework/auth/__init__.py` [^src-auth-init].

Out of scope: HTTP route controllers, local password account stores, and refresh-token issuance. Keep post-`ch01` `MemoryPasskeyStore` naming with zero aliases and zero inline `#` comments in Python.

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/passkeys.py:31-46` — `__all__` export tuple.
- `src/py/vertebra/framework/auth/passkeys.py:133-270` — `PasskeyChallenge`, `PasskeyCredential`, `PasskeyStore`, and `MemoryPasskeyStore`.
- `src/py/vertebra/framework/auth/passkeys.py:336-462` — `_record_ceremony`, `begin_registration`, and `finish_registration`.
- `src/py/vertebra/framework/auth/passkeys.py:531-662` — `_challenge`, `_consume`, `_creation_options`, and `_Operation`.
- `src/py/vertebra/framework/auth/__init__.py:150-166`, `240-255`, `394-409` — lazy export wiring for `passkeys`.
- `src/py/tests/unit/framework/test_passkeys.py:1-140` — real ECDSA/CBOR WebAuthn fixtures and assertions [^src-test-passkeys].

## Symbol & Signature Contracts

### `src/py/vertebra/framework/auth/passkeys.py`

1. Extend `_Operation`:
   ```python
   type _Operation = Literal["registration", "authentication", "signup"]
   ```
2. Add frozen value object exported in `__all__` (omitting `gc=False` because `Principal` holds mutable `claims` and arbitrary `user` objects):
   ```python
   class PasskeySignupResult(msgspec.Struct, frozen=True, kw_only=True):
       """Verified account principal and persisted passkey credential produced by signup."""

       principal: Principal
       credential: PasskeyCredential
   ```
3. Extend `PasskeyStore` protocol and `MemoryPasskeyStore`:
   ```python
   async def bind_user_handle(
       self,
       rp_id: str,
       tenant_id: str | None,
       subject: str,
       user_handle: bytes,
   ) -> None:
       """Bind a subject to the opaque user handle issued during passkey signup."""
   ```
   - `MemoryPasskeyStore.bind_user_handle` validates that `subject` is non-empty and `1 <= len(user_handle) <= 64`, raising `PasskeyError("Passkey user handle is invalid")` otherwise.
   - Under `self._lock`, if `(rp_id, tenant_id, subject)` already maps to `user_handle` (constant-time `hmac.compare_digest`), return without error.
   - Raise `PasskeyError("Passkey user handle conflict")` if `(rp_id, tenant_id, subject)` maps to a different handle or if any other subject under `(rp_id, tenant_id)` already holds `user_handle`.
   - Persist `self._user_handles[(rp_id, tenant_id, subject)] = user_handle` so later `begin_registration` calls reuse the signup handle.
4. Add `PasskeyService` signup methods and extract `_verify_registration_proof`:
   ```python
   @_record_ceremony("signup_options")
   async def begin_signup(
       self,
       origin: str,
       *,
       binding: str,
       user_name: str,
       display_name: str | None = None,
       tenant_id: str | None = None,
   ) -> PasskeyRegistrationStart:
   ```
   ```python
   @_record_ceremony("signup_verify")
   async def finish_signup(
       self,
       challenge_id: str,
       credential: PasskeyRegistrationCredential,
       *,
       binding: str,
       create_account: Callable[[bytes, PasskeyCredential], Awaitable[Principal] | Principal],
       tenant_id: str | None = None,
   ) -> PasskeySignupResult:
   ```
   - `begin_signup` rejects blank `user_name` with `PasskeyError`, creates a `"signup"` challenge with `subject=None` and a fresh 32-byte `user_handle`, builds discoverable user-verified creation options via `generate_registration_options`, stores the grant, and returns `PasskeyRegistrationStart`.
   - `finish_signup` executes in exact order:
     1. Consume the `"signup"` grant once via `self._consume(challenge_id, "signup", binding, tenant_id, None)`; reject if `grant.user_handle is None`.
     2. Verify client data, raw credential ID, and WebAuthn registration response via shared private helper `_verify_registration_proof(grant, credential)` (also reused by `finish_registration`).
     3. Reject duplicate credentials before account creation: if `await self._store.get_credential(grant.rp_id, verified.credential_id) is not None`, raise `PasskeyError("Passkey registration proof is invalid")`.
     4. Build provisional `PasskeyCredential` with `subject=""` and invoke `create_account(grant.user_handle, provisional)` (awaiting when `inspect.isawaitable`). Validate returned `Principal` has truthy `principal.subject` and `principal.tenant_id == grant.tenant_id`; raise `PasskeyError("Passkey signup account creation failed")` otherwise.
     5. Replace `subject` and `tenant_id` on the credential, call `await self._store.bind_user_handle(grant.rp_id, principal.tenant_id, principal.subject, grant.user_handle)`, then insert via `await self._store.add_credential(saved)` (raising `PasskeyError` if `False`).
     6. Return `PasskeySignupResult(principal=principal, credential=saved)`.

### `src/py/vertebra/framework/auth/__init__.py`

- Add `PasskeySignupResult` to `TYPE_CHECKING`, `__all__` (sorted per Ruff `RUF022`), and `_EXPORT_MAP`.

## Edge Cases & Error Semantics

- **Cross-operation confusion**: Passing a `"registration"` challenge to `finish_signup` or a `"signup"` challenge to `finish_registration` fails in `_consume` without consuming the other ceremony's challenge.
- **Invalid attestation or wrong origin/binding/tenant**: `create_account` is never invoked, the challenge is consumed once binding/tenant match, and `PasskeyError` is raised with `"rejected"` ceremony telemetry.
- **Duplicate `credential_id`**: Checked before `create_account` to prevent orphan accounts, and enforced atomically again by `add_credential` under concurrent races.
- **Callback failure or mismatched principal**: Exceptions from `create_account` propagate (recording `"error"` telemetry) without binding the handle or persisting the credential. Returning an anonymous `Principal` or a mismatched `tenant_id` raises `PasskeyError` without persisting.
- **Handle conflicts**: Binding a different handle to an existing `(rp_id, tenant_id, subject)` or binding an existing handle to a different subject raises `PasskeyError`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/framework/test_passkeys.py` [^src-test-passkeys]:

- **Full signup lifecycle**: Run `begin_signup` -> `finish_signup` (both async and sync `create_account` callbacks) -> `begin_authentication` -> `finish_authentication` -> second-device `begin_registration` confirming the exact signup `user_handle` is reused.
- **No orphan accounts**: Assert `create_account` call count stays `0` when attestation is invalid, cross-origin, expired, or uses an already-registered `credential_id`.
- **Single-use & concurrency**: Run two concurrent `finish_signup` coroutines via `anyio.create_task_group()` on one challenge and assert exactly one succeeds and one raises `PasskeyError`.
- **Cross-operation & tenant guards**: Verify `"registration"` challenges fail `finish_signup`, `"signup"` challenges fail `finish_registration`, wrong `binding` or `tenant_id` fails without consuming the real owner's challenge, and mismatched `principal.tenant_id` or empty `subject` raises `PasskeyError`.
- **Handle binding invariants**: Test `MemoryPasskeyStore.bind_user_handle` idempotency, same-subject conflict, different-subject handle collision, and empty/oversized handle rejection.
- **Telemetry & lazy export**: Construct an `opentelemetry.sdk.metrics.MeterProvider` backed by `InMemoryMetricReader` and monkeypatch `opentelemetry.metrics.get_meter` to `provider.get_meter` before creating `PasskeyService` (shutting down `provider` in `finally`). Assert `reader.get_metrics_data()` records `"vertebra.auth.passkeys.ceremonies"` counts for `"signup_options"` and `"signup_verify"` across `"success"` and `"rejected"` without touching `service._counter`. Verify `from vertebra.framework.auth import PasskeySignupResult` resolves cleanly.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_passkeys.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/auth/passkeys.py src/py/vertebra/framework/auth/__init__.py src/py/tests/unit/framework/test_passkeys.py
uv run --no-sync mypy src/py/vertebra/framework/auth/passkeys.py src/py/vertebra/framework/auth/__init__.py src/py/tests/unit/framework/test_passkeys.py
uv run --no-sync pyright src/py/vertebra/framework/auth/passkeys.py src/py/vertebra/framework/auth/__init__.py
```

## Acceptance Criteria

- [ ] `_Operation` includes `"signup"` and `PasskeySignupResult` is exported from both `vertebra.framework.auth.passkeys` and `vertebra.framework.auth`.
- [ ] `PasskeyStore` and `MemoryPasskeyStore` implement idempotent, conflict-checked `bind_user_handle`.
- [ ] `PasskeyService.begin_signup` and `finish_signup` consume challenges once before attestation, verify proof and duplicate `credential_id` before `create_account`, reuse signup handles on later registrations, and record `"signup_options"` / `"signup_verify"` telemetry.
- [ ] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- `PasskeyMemoryStore` is renamed to `MemoryPasskeyStore` by `ch01-naming-sweep`; verify imports in `test_passkeys.py` match the post-`ch01` name.

[^src-passkeys]: `src/py/vertebra/framework/auth/passkeys.py` — PasskeyService, PasskeyStore, and MemoryPasskeyStore.
[^src-auth-init]: `src/py/vertebra/framework/auth/__init__.py` — Auth package lazy export table.
[^src-test-passkeys]: `src/py/tests/unit/framework/test_passkeys.py` — WebAuthn passkey ceremony tests.
