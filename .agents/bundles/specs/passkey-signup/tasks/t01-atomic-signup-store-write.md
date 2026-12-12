---
type: Task
id: passkey-signup:t01
chapter_id: null
title: Atomic signup credential write and cancellation-safe compensation
description: Replace bind_user_handle plus add_credential with one atomic PasskeyStore.add_signup_credential call, index handle owners in MemoryPasskeyStore, and run persistence and discard_account to completion when the finish_signup caller is cancelled.
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/tests/unit/framework/test_passkeys.py
  - .agents/bundles/specs/passkey-signup/spec.md
files:
  - src/py/vertebra/framework/auth/passkeys.py
tests:
  - src/py/tests/unit/framework/test_passkeys.py
estimated_loc: 230
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: passkey-service
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyService
    title: "PasskeyService signup ceremony"
  - id: passkey-store
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyStore
    title: "PasskeyStore protocol"
  - id: memory-store
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::MemoryPasskeyStore
    title: "Process-local passkey store"
  - id: race-test
    resource: repo:src/py/tests/unit/framework/test_passkeys.py::test_signup_rejects_concurrent_duplicate_credential_race
    title: "Duplicate-credential race test"
tags: [auth, passkeys, signup, regression]
---

# t01 — Atomic signup credential write and cancellation-safe compensation

## Objective & Scope Boundary

Make the post-`create_account` step of `finish_signup` a single atomic store write. That write and its compensation must run to completion when the calling task is cancelled [^passkey-service].
In scope: `PasskeyStore`, `MemoryPasskeyStore`, and the `finish_signup` internals in `passkeys.py`, plus the matching tests.
Out of scope: `begin_signup`, registration and authentication ceremonies, `framework/auth/__init__.py` exports (no new public names), docs (`t02`).

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/passkeys.py` — `PasskeyStore`, `MemoryPasskeyStore`, `PasskeyService.finish_signup`, `_finalize_signup_credential`.
- `src/py/tests/unit/framework/test_passkeys.py` — signup tests and the `_registration` / `_assertion` fixtures.
- Root `spec.md` section 2 — signatures, edge-case matrix, invariants.

## Symbol & Signature Contracts

Use the `PasskeyStore.add_signup_credential` and `MemoryPasskeyStore` signatures from root `spec.md` section 2 [^passkey-store].

- Delete `bind_user_handle` from `PasskeyStore` and `MemoryPasskeyStore`. Add no alias.
- `MemoryPasskeyStore.__init__` adds `self._handle_owners: dict[tuple[str, str | None, bytes], str] = {}`, keyed by `(rp_id, tenant_id, user_handle)` [^memory-store].
- `get_or_create_user_handle` writes the new handle into `_handle_owners` when it creates one.
- `MemoryPasskeyStore.add_signup_credential(credential)`, under `self._lock`:
  1. Return `False` if `(credential.rp_id, credential.id)` is in `_credentials`.
  2. Raise `PasskeyError("Passkey user handle conflict")` if the subject's handle exists and differs (`hmac.compare_digest`), or if `_handle_owners` maps the handle to another subject.
  3. Otherwise write `_user_handles`, `_handle_owners`, and `_credentials`, then return `True`.
  It adds no subject or handle-length validation. `PasskeyService` validates the principal and generates the handle.
- `PasskeyService._finalize_signup_credential(provisional, principal)` drops the `grant` parameter and its redundant `grant.user_handle is None` check. It:
  1. Raises `PasskeyError("Passkey signup account creation failed")` when `principal.subject` is blank or `principal.tenant_id != provisional.tenant_id`.
  2. Builds `saved` with the principal's subject and tenant.
  3. Raises `PasskeyError("Passkey registration proof is invalid")` when `add_signup_credential(saved)` returns `False`, and otherwise returns `saved`.
- `PasskeyService._discard_signup_account(discard_account, principal)` is a new private async method. It holds the existing logic: return if `None`, call, await if awaitable, and log `"Passkey signup account discard failed for subject %r"` at WARNING with `exc_info=True` on `Exception`.
- `PasskeyService._persist_signup(provisional, principal, discard_account)` is a new private method. It calls `_finalize_signup_credential`, and on any `BaseException` it awaits `_discard_signup_account` and re-raises.
- `PasskeyService._persist_signup_to_completion(provisional, principal, discard_account)` and the static `_running_on_asyncio()` are copied from the root `spec.md` section 2 snippet:
  - On asyncio, wrap `_persist_signup` in `asyncio.ensure_future`. Inside `anyio.CancelScope(shield=True)`, loop on `await asyncio.wait((task,))` until the task is done, recording any `CancelledError`.
  - If a cancellation was recorded, read `task.exception()` when the task was not cancelled, then re-raise the recorded `CancelledError`. Otherwise return `task.result()`.
  - Off asyncio, await `_persist_signup` directly inside the shield.
- `finish_signup` calls `_persist_signup_to_completion` right after `create_account` returns. `create_account` stays outside it and cancellable.
- Imports: `import asyncio` (stdlib), and `CancelScope` next to `to_thread` from `anyio`.
- Do not use `asyncio.shield(task)` in the loop. It raises the task's own exception from the loop, which conflicts with a recorded cancellation. `asyncio.wait` gives the same no-forwarding guarantee, and `task.result()` reports the outcome once.
- Update the `finish_signup` docstring:
  - name `add_signup_credential`;
  - say persistence and compensation finish when the calling task is cancelled, and the cancellation is then re-raised;
  - say a loop-wide cancellation of every task falls back to the store's atomicity;
  - keep the single-transaction advice for SQL stores.
- Members stay ordered: public methods, then private methods. Python files get no inline `#` comments.

## Edge Cases & Error Semantics

Follow the root `spec.md` Edge-Case & Failure-Mode Matrix. The cases this task changes:

| Case | Required result |
| --- | --- |
| Duplicate credential ID inserted during `create_account` | `PasskeyError("...proof is invalid")`, `discard_account` called once, and no `_user_handles` entry for the new subject |
| Subject already has a different handle | `PasskeyError("...conflict")`, `discard_account` called, and the existing handle unchanged |
| Handle owned by another subject, same RP and tenant | `PasskeyError("...conflict")` with nothing written |
| Same handle in a different tenant | Accepted |
| Same subject and handle, new credential ID | Accepted, so the call is idempotent for the binding |
| Calling task gets `Task.cancel()` during an awaiting store write | Write completes, the credential is retrievable, and `finish_signup` raises `CancelledError` |
| anyio scope cancelled during an awaiting store write | Write completes and the credential is retrievable |
| Calling task gets `Task.cancel()` during an awaiting `discard_account` | Discard completes, and `finish_signup` raises `CancelledError` |
| anyio scope cancelled during an awaiting `discard_account` | Discard completes, then the original `PasskeyError("Passkey signup account creation failed")` propagates |
| Persistence task itself fails while a cancellation was recorded | The recorded `CancelledError` wins, and the task's exception is read so asyncio logs no "never retrieved" warning |

## Public-Seam Test Blueprint

All tests live in `src/py/tests/unit/framework/test_passkeys.py`. They drive `PasskeyService` with real attestation fixtures and `MemoryPasskeyStore`. A store subclass that gates its own write on an `anyio.Event` is allowed as a collaborator double. Never patch `PasskeyService`.

- **Extend `test_signup_rejects_concurrent_duplicate_credential_race`** [^race-test]: after the failed signup, run a fresh `begin_signup` / `finish_signup` with a new key and `credential_id=b"retry-cred"`. Its `create_account` returns `Principal(subject="bob-racer", tenant_id="company")`. Assert it succeeds and `result.credential.user_handle` equals the new start's handle.
- **Update `test_signup_discard_account_compensation_and_error_isolation`**: for `handle_conflict`, pre-create the conflict with `await store.get_or_create_user_handle(RP_ID, "company", "carol-1")`.
- **Update `test_signup_callback_errors_and_invalid_principals_do_not_persist`**: replace the trailing `bind_user_handle` probe with `assert await store.add_signup_credential(...)`. The probe uses a `PasskeyCredential` for `subject="unrelated-subject"` that carries `signup_handle`.
- **Rename `test_memory_passkey_store_bind_user_handle_invariants` to `test_memory_passkey_store_add_signup_credential_invariants`.** Cover:
  - accept, then an idempotent repeat with a new credential ID;
  - duplicate credential ID returns `False` with no binding;
  - a different handle for the same subject raises a conflict;
  - the same handle for another subject in the same tenant raises a conflict;
  - the same handle in another tenant is accepted;
  - `get_or_create_user_handle` returns the bound handle.
- **Delete `test_memory_passkey_store_bind_user_handle_rejects_invalid_values`.** The store no longer re-validates.
- **New `test_signup_persistence_and_discard_survive_cancellation`.** Parametrize over stage (`persist`, `discard`) × cancel style (`task_cancel`, `scope_cancel`), four cases. The suite runs on the asyncio backend only, per `src/py/tests/conftest.py::anyio_backend`.
  - **`persist` stage:** a `MemoryPasskeyStore` subclass whose `add_signup_credential` sets `entered`, awaits `release`, then calls `super()`.
  - **`discard` stage:** `create_account` returns a principal for another tenant. An async `discard_account` sets `entered`, awaits `release`, then appends the principal.
  - **`task_cancel` style:**
    1. Start `finish_signup` with `asyncio.ensure_future(...)` and await `entered`.
    2. Call `task.cancel()`, then set `release`.
    3. Assert `await task` raises `asyncio.CancelledError`.
  - **`scope_cancel` style:**
    1. In an anyio task group, start `finish_signup` and await `entered`.
    2. Call `tg.cancel_scope.cancel()`, then set `release`.
    3. Start the child through a wrapper that runs `finish_signup` inside `contextlib.suppress(PasskeyError)`. In the `discard` stage, `finish_signup` raises the original `PasskeyError` after the discard finishes, because scope cancellation never reaches it as `CancelledError` while the shield is held. Without the wrapper the group would exit with `ExceptionGroup(PasskeyError)`.
    4. The stage assertions below still apply. In the `discard` stage they prove the discard completed.
  - **`persist` assertions:** `store.get_credential(RP_ID, CREDENTIAL)` has the created subject, and `finish_authentication` with the same key returns the principal.
  - **`discard` assertions:** the discard list holds one principal and no credential is stored.
- Existing signup tests otherwise stay as they are and must pass.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/passkeys.py src/py/tests/unit/framework/test_passkeys.py
uv run --no-sync ruff format --check src/py/vertebra/framework/auth/passkeys.py src/py/tests/unit/framework/test_passkeys.py
uv run --no-sync mypy src/py/vertebra/framework/auth/passkeys.py
uv run --no-sync pytest src/py/tests/unit/framework/test_passkeys.py -q --tb=short
! grep -rn "bind_user_handle" src/py
```

## Acceptance Criteria

- `bind_user_handle` no longer appears under `src/py/`.
- `finish_signup` calls the store exactly once after `create_account`, through `_persist_signup_to_completion`.
- Cancelling the calling task with `Task.cancel()` or an anyio scope does not interrupt that write or `discard_account`.
- A `Task.cancel()` still surfaces as `CancelledError` from `finish_signup`.
- The retry-after-race, store-invariant, and all four cancellation cases pass, along with every pre-existing test in `test_passkeys.py`.
- Ruff, ruff format, and mypy report nothing on the touched files.

## Notes & Discoveries

None yet.

[^passkey-service]: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyService
[^passkey-store]: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyStore
[^memory-store]: repo:src/py/vertebra/framework/auth/passkeys.py::MemoryPasskeyStore
[^race-test]: repo:src/py/tests/unit/framework/test_passkeys.py::test_signup_rejects_concurrent_duplicate_credential_race
