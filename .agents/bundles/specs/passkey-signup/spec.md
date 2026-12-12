---
type: Spec
flow_id: passkey-signup
title: Atomic Passwordless Passkey Signup Persistence
description: Close the remaining gaps in PasskeyService passwordless signup so a failed or cancelled finish_signup never leaves a handle binding, credential, or account behind, and document the signup ceremony.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: passkey-signup:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-305
    resource: https://github.com/cofin/vertebra/issues/305
    title: "Passwordless first-time passkey signup without an existing Principal"
  - id: passkey-service
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyService
    title: "PasskeyService registration, signup, and authentication ceremonies"
  - id: passkey-store
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyStore
    title: "PasskeyStore persistence protocol"
  - id: memory-store
    resource: repo:src/py/vertebra/framework/auth/passkeys.py::MemoryPasskeyStore
    title: "Process-local passkey store"
  - id: signup-tests
    resource: repo:src/py/tests/unit/framework/test_passkeys.py::test_signup_rejects_concurrent_duplicate_credential_race
    title: "Passkey signup unit tests"
  - id: rate-limit-ops
    resource: repo:src/py/vertebra/framework/security/operations.py::DEFAULT_RATE_LIMIT_POLICIES
    title: "Canonical local-account rate-limit operations"
  - id: usage-guide
    resource: repo:docs/usage/native-webview-identity.md
    title: "Identity, local accounts, passkeys, and OAuth usage guide"
  - id: subdomains
    resource: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
    title: "Framework subdomains knowledge chapter"
tags: [auth, passkeys, webauthn, signup, framework]
---

# Atomic Passwordless Passkey Signup Persistence

<!-- truth: start -->
- `PasskeyService.begin_signup` and `finish_signup` already ship on this branch for 0.12.0; this spec closes the gaps they leave.
- `PasskeyStore.add_signup_credential(credential) -> bool` replaces `bind_user_handle`. It binds the user handle and inserts the credential in one atomic step.
- `add_signup_credential` returns `False` and writes nothing when the credential ID exists in the relying party.
- `add_signup_credential` raises `PasskeyError("Passkey user handle conflict")` and writes nothing when the subject holds a different handle or another subject owns the handle.
- `bind_user_handle` never shipped in a tagged release, so it is removed without an alias.
- `MemoryPasskeyStore` keeps a reverse handle-owner index, so the ownership check is a dict lookup instead of a scan over every account.
- Once `create_account` returns, `finish_signup` runs persistence and `discard_account` to completion when its own task is cancelled. Cancellation sources include `Task.cancel()`, `asyncio.timeout`, `wait_for`, and anyio scope cancellation. It then re-raises the cancellation.
- On asyncio this work runs in its own task, awaited until done. `anyio.CancelScope(shield=True)` alone does not stop a native `Task.cancel()`.
- A loop-wide drain that cancels every task also cancels the persistence task. Then the store's own atomicity decides the outcome.
- A failed signup leaves no handle binding, so a retry that reuses the same subject succeeds.
- No new rate-limit constants: `RATE_LIMITED_OPERATIONS` matches litestar-security exactly. Signup routes use `REGISTRATION` and `PASSKEY_REGISTER_VERIFY`.
- The usage guide gains a passwordless signup section. The auth reference lists `PasskeyStore`. Both 0.12.0 changelog copies name `add_signup_credential`.
- Files: `framework/auth/passkeys.py`, `tests/unit/framework/test_passkeys.py`, two docs pages, `docs/changelog/index.md`, root `CHANGELOG.md`, and one knowledge chapter. No Rust or TypeScript changes.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #305 asks for passwordless first-time signup in `PasskeyService` without a pre-existing `Principal` [^issue-305].
The branch already implements it [^passkey-service]: `begin_signup` issues a random 32-byte user handle on a `"signup"` challenge, and `finish_signup` verifies attestation before calling the application's `create_account(user_handle, credential)` callback.
Two gaps remain:

- **Dangling handle binding.** `finish_signup` calls `bind_user_handle` and then `add_credential` as two separate store writes. If `add_credential` loses a duplicate-credential race, the binding stays for a subject the application has just discarded. A retry that yields the same subject then fails with "Passkey user handle conflict" for good. Reused row IDs and username-derived subjects hit this.
- **Cancellation splits state.** If the request task is cancelled after `create_account` returns, the pending store write or an async `discard_account` can be interrupted. The account is then left without a credential, or a credential points at a discarded account.

Objectives:

- Make the signup handle binding and the credential insert one atomic store operation.
- Run persistence and compensation to completion once the account exists.
- Document the signup ceremony and which rate-limit operations protect it.

### 1.2 Upstream Execution Baseline

The issue was written against 0.11.0. The code differs from it in these ways:

- The issue cites `begin_registration` rejecting principals without a subject. That check is unchanged, and the separate `begin_signup` / `finish_signup` methods plus `PasskeySignupResult` now exist [^passkey-service].
- The issue names `PasskeyMemoryStore`. The class is `MemoryPasskeyStore` after the 0.12.0 rename [^memory-store].
- The issue's proposed `create_account(user_handle, credential) -> Principal` callback is the shipped design. It accepts sync or async callables, and an optional `discard_account(principal)` compensates for later failures.
- The 0.12.0 changelog already lists #305 with `PasskeyStore.bind_user_handle()`. `pyproject.toml` reads `0.12.0` and the newest tag is `v0.11.0`, so `bind_user_handle` is unreleased.
- `MemoryPasskeyStore` is the only `PasskeyStore` implementation. No KV or SQLSpec passkey store exists.
- No built-in passkey HTTP controller exists. `framework/security/controllers.py` holds only the `SecureController` and `PublicController` policy bases, and `vtb security routes` reports posture for application routes.
- The issue's acceptance criteria for happy path, cancelled or expired challenges, replay, and duplicate credentials are already covered in `test_passkeys.py` [^signup-tests]. This spec adds the retry-after-race and cancellation cases.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Signup ceremony | `src/py/vertebra/framework/auth/passkeys.py::PasskeyService` | `begin_signup`, `finish_signup`; in-process, with the `webauthn` verifier as an external boundary | `docs/usage/native-webview-identity.md`, `docs/reference/auth.md` |
| Store contract | `src/py/vertebra/framework/auth/passkeys.py::PasskeyStore` | Protocol that applications implement; remote-owned port | `docs/reference/auth.md`, `subdomains.md` |
| Memory store | `src/py/vertebra/framework/auth/passkeys.py::MemoryPasskeyStore` | In-process adapter used by tests and single-process apps | `subdomains.md` |
| Rate limits | `src/py/vertebra/framework/security/operations.py::DEFAULT_RATE_LIMIT_POLICIES` | Constants mirrored exactly from litestar-security; unchanged | `docs/usage/native-webview-identity.md` |
| Tests | `src/py/tests/unit/framework/test_passkeys.py` | Real WebAuthn attestation fixtures through `PasskeyService` | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Framework Subdomains](../../knowledge/domains/framework/subdomains.md) — the "Passkeys and native OAuth" section describes the current signup flow [^subdomains].
- [Module and Class Layout](../../knowledge/patterns/python/module-and-class-layout.md) — member ordering and docstring rules.
- `.agents/skills/python-framework/SKILL.md` — no inline comments, msgspec value objects, Google docstrings.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R1** — `PasskeyStore.add_signup_credential` binds the credential's user handle to its subject and inserts the credential atomically. It writes nothing when either check fails [^passkey-store].
- **R2** — `PasskeyStore.bind_user_handle` and `MemoryPasskeyStore.bind_user_handle` are removed. `finish_signup` makes one store write after `create_account`.
- **R3** — `MemoryPasskeyStore` tracks handle owners per relying party and tenant, so ownership checks run in constant time under its lock [^memory-store].
- **R4** — Once `create_account` returns a principal, `finish_signup` finishes the store write and any `discard_account` call when the calling task is cancelled. Cancellation sources include asyncio `Task.cancel()`, `asyncio.timeout`, `asyncio.wait_for`, and anyio cancel scopes. `finish_signup` then re-raises the cancellation instead of returning. `create_account` stays cancellable.
- **R5** — After any `finish_signup` failure, no handle binding or credential exists for the returned subject. A later signup that returns the same subject succeeds.
- **R6** — Origin, RP ID, binding, single-use consumption, tenant, and `user_verification` checks stay identical to the shipped behavior.
- **R7** — The usage guide documents passwordless signup routes and the transactional pattern. It names `REGISTRATION` for `begin_signup` and `PASSKEY_REGISTER_VERIFY` for `finish_signup` [^rate-limit-ops] [^usage-guide].
- **R8** — The auth reference lists the `PasskeyStore` protocol members. Both changelog copies and the subdomains knowledge chapter name `add_signup_credential` instead of `bind_user_handle`. The copies are `docs/changelog/index.md` and root `CHANGELOG.md`.

### Public Signatures

`PasskeyStore` after this spec (other members unchanged):

```python
class PasskeyStore(Protocol):
    """Persistence contract for shareable challenge and credential storage."""

    async def get_or_create_user_handle(self, rp_id: str, tenant_id: str | None, subject: str) -> bytes:
        """Atomically return the stable random handle for an account in this relying party."""
        ...

    async def put_challenge(self, challenge: PasskeyChallenge, *, now: float) -> None:
        """Store a grant without replacing an existing challenge ID."""

    async def consume_challenge(
        self,
        challenge_id: str,
        *,
        operation: _Operation,
        rp_id: str,
        binding_digest: bytes,
        tenant_id: str | None,
        subject: str | None,
        now: float,
    ) -> PasskeyChallenge | None:
        """Atomically return and remove an unexpired grant matching every supplied field."""

    async def add_credential(self, credential: PasskeyCredential) -> bool:
        """Insert a credential only if its relying party and ID are unused."""
        ...

    async def add_signup_credential(self, credential: PasskeyCredential) -> bool:
        """Bind a new account's user handle and insert its first credential in one atomic step.

        Args:
            credential: Verified credential whose subject, tenant, and user handle name the new account.

        Returns:
            ``True`` when the binding and credential are stored, or ``False`` without writing anything
            when the relying party already stores the credential ID.

        Raises:
            PasskeyError: Without writing anything, when the subject already holds a different user
                handle or another subject in the same relying party and tenant owns this handle.
        """
        ...

    async def get_credential(self, rp_id: str, credential_id: bytes) -> PasskeyCredential | None:
        """Look up a credential by relying party and ID."""

    async def update_credential(self, previous: PasskeyCredential, credential: PasskeyCredential) -> bool:
        """Atomically replace the credential if its current revision matches the previous record."""
        ...
```

`MemoryPasskeyStore` gains one private field and the new method:

```python
class MemoryPasskeyStore:
    def __init__(self, *, max_pending: int = 4096) -> None:
        """Limit the number of outstanding challenges."""
        ...
        self._user_handles: dict[tuple[str, str | None, str], bytes] = {}
        self._handle_owners: dict[tuple[str, str | None, bytes], str] = {}

    async def add_signup_credential(self, credential: PasskeyCredential) -> bool:
        """Check the credential ID and both handle maps, then write all three under one lock."""
```

`get_or_create_user_handle` records each new handle in `_handle_owners` too.
`PasskeyService.finish_signup` keeps its signature. Its body after `create_account` becomes:

```python
created = create_account(grant.user_handle, provisional)
principal = await created if inspect.isawaitable(created) else created
saved = await self._persist_signup_to_completion(provisional, principal, discard_account)
return PasskeySignupResult(principal=principal, credential=saved)
```

The private helpers, in member order after the public methods:

```python
async def _persist_signup_to_completion(
    self,
    provisional: PasskeyCredential,
    principal: Principal,
    discard_account: Callable[[Principal], Awaitable[None] | None] | None,
) -> PasskeyCredential:
    """Run signup persistence and compensation to completion, then re-raise any caller cancellation."""
    work = self._persist_signup(provisional, principal, discard_account)
    with CancelScope(shield=True):
        if not self._running_on_asyncio():
            return await work
        task = asyncio.ensure_future(work)
        cancelled: asyncio.CancelledError | None = None
        while not task.done():
            try:
                await asyncio.wait((task,))
            except asyncio.CancelledError as error:
                cancelled = error
        if cancelled is not None:
            if not task.cancelled():
                task.exception()
            raise cancelled
        return task.result()

async def _persist_signup(
    self,
    provisional: PasskeyCredential,
    principal: Principal,
    discard_account: Callable[[Principal], Awaitable[None] | None] | None,
) -> PasskeyCredential:
    """Store the signup credential, or discard the new account when storing fails."""
    try:
        return await self._finalize_signup_credential(provisional, principal)
    except BaseException:
        await self._discard_signup_account(discard_account, principal)
        raise

@staticmethod
def _running_on_asyncio() -> bool:
    """Report whether the current coroutine runs inside an asyncio task."""
    try:
        return asyncio.current_task() is not None
    except RuntimeError:
        return False
```

How the two cancellation paths behave:

- **asyncio `Task.cancel()`, `asyncio.timeout`, `wait_for`.** The `CancelledError` lands in `asyncio.wait`. Like `asyncio.shield`, `wait` never forwards cancellation to the persistence task. The loop records the error and waits again until the task is done, then re-raises it. That keeps `Task.cancelling()` and `asyncio.timeout` bookkeeping intact. Using `asyncio.wait` instead of `asyncio.shield` means the task's own exception is read once, through `task.result()`, and never mixed up with the caller's cancellation.
- **anyio cancel scope on asyncio.** The `CancelScope(shield=True)` stops anyio from delivering scope cancellation while the loop waits. anyio delivers it at the next checkpoint after the scope exits, as before.
- **Trio.** `_running_on_asyncio()` returns `False`, and the anyio shield is the native protection.

`_finalize_signup_credential(provisional, principal)` validates the principal, then calls `add_signup_credential` once. It raises `PasskeyError("Passkey registration proof is invalid")` on `False`.
`_discard_signup_account` is a private method holding the existing call-await-log-on-failure logic.
`CancelScope` comes from `anyio`, which the module already imports for `to_thread`. `asyncio` is a new stdlib import.

### Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Application signup route | `PasskeyService.begin_signup` | `PasskeyStore.put_challenge`, `webauthn.generate_registration_options` |
| Application signup route | `PasskeyService.finish_signup` | `PasskeyStore.consume_challenge`, `webauthn.verify_registration_response`, `PasskeyStore.get_credential` |
| `PasskeyService.finish_signup` | application `create_account(user_handle, credential)` | Application account table |
| `PasskeyService._persist_signup_to_completion` | `PasskeyService._persist_signup` in its own asyncio task | `asyncio.wait`, `anyio.CancelScope` |
| `PasskeyService._finalize_signup_credential` | `PasskeyStore.add_signup_credential` | `MemoryPasskeyStore` or an application store |
| `PasskeyService._discard_signup_account` | application `discard_account(principal)` | Application account table |
| Application route | `OperationRateLimitGuard.check(REGISTRATION / PASSKEY_REGISTER_VERIFY)` | `OperationRateLimiter` |

### Edge-Case & Failure-Mode Matrix

| Case | Behavior | Persisted state afterwards |
| --- | --- | --- |
| Challenge expired, replayed, wrong binding, wrong tenant, or wrong operation | `PasskeyError("Passkey challenge is invalid or expired")` before `create_account` | Nothing |
| Bad attestation, origin, cross-origin frame, or missing user verification | `PasskeyError("Passkey registration proof is invalid")` before `create_account` | Challenge consumed, nothing else |
| Credential ID already stored before `create_account` | `PasskeyError` before `create_account` | Nothing new |
| `create_account` raises or is cancelled | Exception propagates, and `discard_account` is not called | Whatever the application's callback committed |
| `create_account` returns a blank subject or another tenant | `PasskeyError("Passkey signup account creation failed")`, then `discard_account` | No binding, no credential |
| Credential ID inserted concurrently during `create_account` | `add_signup_credential` returns `False`, `PasskeyError`, then `discard_account` | No binding for the new subject; the earlier credential is untouched |
| Subject already holds a different handle, or the handle is owned elsewhere | `PasskeyError("Passkey user handle conflict")`, then `discard_account` | No binding change, no credential |
| Calling task gets `Task.cancel()`, `asyncio.timeout`, or `wait_for` while `add_signup_credential` awaits | The write finishes in its own task, then `finish_signup` raises `CancelledError` | Binding and credential stored, account kept |
| anyio scope cancelled while `add_signup_credential` awaits | The write finishes under the shield, then anyio delivers the cancellation at the next checkpoint | Binding and credential stored, account kept |
| Calling task gets `Task.cancel()` while an async `discard_account` awaits | The discard finishes, then `finish_signup` raises `CancelledError` | No binding, no credential, account removed |
| anyio scope cancelled while an async `discard_account` awaits | The discard finishes under the shield, then the original `PasskeyError` propagates. The scope cancellation never reaches the caller as `CancelledError` while the shield is held | No binding, no credential, account removed |
| Loop drain cancels every task, the persistence task included | The store write is interrupted. `_persist_signup` then runs `discard_account`, because the drain cancels each task once | Decided by the store's atomicity and the application's transaction |
| `discard_account` raises | Logged at WARNING with `exc_info`, and the original error propagates | Depends on the application |

### Acceptance Scenarios

1. Two signups present the same credential ID, and the first one wins the race during the second's `create_account`. The second fails and calls `discard_account`. A fresh signup with a new credential then returns the same subject and succeeds.
2. A signup task is cancelled while `add_signup_credential` is still awaiting, either with `Task.cancel()` or by cancelling an anyio scope. The credential and binding are stored. `finish_authentication` with the new key returns the created principal. The `Task.cancel()` case ends in `CancelledError`.
3. A signup fails after `create_account`, and the task is cancelled while an async `discard_account` awaits. The discard callback still finishes.
4. `MemoryPasskeyStore.add_signup_credential` rejects a handle owned by another subject in the same tenant and accepts it in another tenant. Repeating a call with the same subject and handle but a new credential ID succeeds.
5. Every existing signup test passes unchanged, apart from replacing `bind_user_handle` calls.

### Alternatives Considered

- **Return the verified credential and user handle, and let the app persist both.** This drops the callback and moves the transaction into the application. It doubles the work at every call site and lets apps skip the handle binding that `finish_authentication` relies on. Rejected. The shipped callback design from the issue stays.
- **Keep `bind_user_handle` and add `release_user_handle` for compensation.** Two writes plus a compensating delete leave the same window open whenever the release fails or is cancelled. A SQL store would still want one transaction. Rejected.
- **Insert the credential first, then bind the handle.** A binding failure would leave a credential that authenticates as a discarded subject, and the protocol has no delete. Rejected.
- **Add `PASSKEY_SIGNUP_OPTIONS` / `PASSKEY_SIGNUP_VERIFY` operation constants.** The parity test requires `RATE_LIMITED_OPERATIONS` to equal litestar-security's set, and litestar-security 0.10.2 has no signup operations. `REGISTRATION` already carries account-creation limits of 5 per hour. Rejected in favor of documenting the existing constants.
- **Use `anyio.CancelScope(shield=True)` alone.** On anyio 4.16 it stops only anyio scope cancellation, not a native asyncio `Task.cancel()`. Vertebra's shutdown drain, `asyncio.timeout`, and `wait_for` all cancel that way. Rejected in favor of a separate task that is waited on until done.
- **Shield `create_account` as well.** That would make application callbacks uncancellable during request timeouts. The awaited return of `create_account` is not a cancellation checkpoint, so shielding from that point on covers the commit-then-cancel gap. Rejected.

### Non-Goals / Out-of-Scope

- KV, SQLSpec, Redis, or Valkey `PasskeyStore` implementations.
- Built-in passkey HTTP controllers or routes, and new `vtb security routes` output.
- New rate-limit operation constants.
- A browser virtual-authenticator signup case in `src/py/tests/integration/framework/test_passkey_browser.py`.
- Changes to `begin_registration`, `finish_registration`, or authentication ceremonies.

### Failure Modes / Invariants

- **No orphan binding.** A handle binding exists only together with at least one credential that carries it, or from `get_or_create_user_handle` for an authenticated account.
- **Single store write after account creation.** `finish_signup` touches the store exactly once after `create_account`.
- **Completion boundary.** Cancellation of the calling task is never suppressed. It is held until the persistence task finishes, then re-raised. On asyncio, `finish_signup` re-raises the caught `CancelledError`, and under anyio scopes anyio redelivers it. The guarantee covers the calling task only. A loop-wide drain that cancels the persistence task too falls back to the store's atomicity and the application's transaction.
- **Unchanged checks.** `_challenge`, `_consume`, and `_verify_registration_proof` stay as they are, so origin, RP ID, binding, operation, tenant, and user-verification checks are byte-for-byte the same.
- **No hot-path impact.** Passkey ceremonies are per-request application code outside the server dispatch path, and unused stores pay nothing.

## 3. Documentation & OKF Knowledge Plan

[0/5 files documented]

- [ ] `docs/usage/native-webview-identity.md` — add a "Passwordless passkey signup" subsection after the registration and sign-in example. Cover `begin_signup` / `finish_signup` routes, a pre-account signup transaction as the binding, `create_account` inside one transaction, `discard_account` for split backends, rate-limit operations, and `add_signup_credential` in the store guidance paragraph.
- [ ] `docs/reference/auth.md` — add a `PasskeyStore` entry listing its members, including `add_signup_credential`.
- [ ] `docs/changelog/index.md` — in the 0.12.0 #305 entry, replace `PasskeyStore.bind_user_handle()` with `PasskeyStore.add_signup_credential()`.
- [ ] `CHANGELOG.md` — make the same edit in the hand-maintained root copy of the 0.12.0 #305 entry.
- [ ] `.agents/bundles/knowledge/domains/framework/subdomains.md` — rewrite the passwordless signup bullet in "Passkeys and native OAuth" for the atomic store write. Also describe the completion guarantee for the calling task and its limit under a loop-wide drain.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Evidence |
| --- | --- | --- |
| R1 | `passkey-signup:t01` | `test_memory_passkey_store_add_signup_credential_invariants` |
| R2 | `passkey-signup:t01` | `bind_user_handle` absent from `passkeys.py` and tests |
| R3 | `passkey-signup:t01` | Invariants test covering cross-tenant and same-tenant ownership |
| R4 | `passkey-signup:t01` | `test_signup_persistence_and_discard_survive_cancellation` |
| R5 | `passkey-signup:t01` | Extended `test_signup_rejects_concurrent_duplicate_credential_race` |
| R6 | `passkey-signup:t01` | Existing signup tests pass unchanged |
| R7 | `passkey-signup:t02` | Usage guide signup subsection |
| R8 | `passkey-signup:t02` | Reference entry, both changelog lines, knowledge bullet |

## 5. Implementation Plan

- [ ] passkey-signup:t01 — Atomic signup credential write and cancellation-safe compensation (tasks/t01-atomic-signup-store-write.md)
- [ ] passkey-signup:t02 — Signup usage guide, store reference, changelog, and knowledge sync (tasks/t02-signup-docs-and-knowledge.md)

`t02` depends on `t01` because the reference page renders `PasskeyStore.add_signup_credential` from source.
No Rust edits, so neither task needs `make dev`.

### Chapter / Phase Recovery Checkpoint (< 60s)

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/passkeys.py src/py/tests/unit/framework/test_passkeys.py
uv run --no-sync ruff format --check src/py/vertebra/framework/auth/passkeys.py src/py/tests/unit/framework/test_passkeys.py
uv run --no-sync mypy src/py/vertebra/framework/auth/passkeys.py
uv run --no-sync pytest src/py/tests/unit/framework/test_passkeys.py -q --tb=short
flow okf validate .agents/bundles
```

## 6. Current State & Remaining Plan Snapshot

- `begin_signup`, `finish_signup`, `PasskeySignupResult`, and `bind_user_handle` exist on this branch, with unit tests for the happy path, expiry, replay, duplicates, and compensation.
- Remaining work: `t01` replaces the two-step store write with `add_signup_credential` and runs persistence to completion when the calling task is cancelled. `t02` documents the ceremony and syncs the reference, changelog, and knowledge chapter.
- Next command: `/flow:implement passkey-signup`.

[^issue-305]: https://github.com/cofin/vertebra/issues/305
[^passkey-service]: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyService
[^passkey-store]: repo:src/py/vertebra/framework/auth/passkeys.py::PasskeyStore
[^memory-store]: repo:src/py/vertebra/framework/auth/passkeys.py::MemoryPasskeyStore
[^signup-tests]: repo:src/py/tests/unit/framework/test_passkeys.py::test_signup_rejects_concurrent_duplicate_credential_race
[^rate-limit-ops]: repo:src/py/vertebra/framework/security/operations.py::DEFAULT_RATE_LIMIT_POLICIES
[^usage-guide]: repo:docs/usage/native-webview-identity.md
[^subdomains]: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
