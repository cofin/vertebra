---
type: Task
id: passkey-signup:t02
chapter_id: null
title: Signup usage guide, store reference, changelog, and knowledge sync
description: Document the passwordless passkey signup ceremony and its rate-limit operations, list the PasskeyStore protocol in the auth reference, and replace bind_user_handle with add_signup_credential in both changelog copies and the knowledge chapter.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [passkey-signup:t01]
read_set:
  - docs/usage/native-webview-identity.md
  - docs/reference/auth.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/security/operations.py
  - .agents/bundles/specs/passkey-signup/spec.md
files:
  - docs/usage/native-webview-identity.md
  - docs/reference/auth.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
tests: []
estimated_loc: 120
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: usage-guide
    resource: repo:docs/usage/native-webview-identity.md
    title: "Identity, local accounts, passkeys, and OAuth usage guide"
  - id: auth-reference
    resource: repo:docs/reference/auth.md
    title: "Security, identity, passkeys, and OAuth API reference"
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "Vertebra changelog"
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: "Hand-maintained root changelog"
  - id: subdomains
    resource: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
    title: "Framework subdomains knowledge chapter"
  - id: rate-limit-guard
    resource: repo:src/py/vertebra/framework/security/operations.py::OperationRateLimitGuard
    title: "Operation rate-limit guard"
tags: [auth, passkeys, docs, knowledge]
---

# t02 — Signup usage guide, store reference, changelog, and knowledge sync

## Objective & Scope Boundary

Give application authors a working passwordless signup example and an accurate store contract [^usage-guide].
In scope: the five files in `files:`.
Out of scope: Python source, tests, new docs pages, and `docs/usage/framework-features.md`, whose 19-operation summary stays accurate.

## Bounded Read Manifest

- `docs/usage/native-webview-identity.md` — "Passkey registration and sign-in" section and its store guidance paragraph.
- `docs/reference/auth.md` — "Passkeys (WebAuthn)" section [^auth-reference].
- `docs/changelog/index.md` — 0.12.0 "Added" entry for #305 [^changelog].
- `CHANGELOG.md` — the hand-maintained root copy of the same entry [^root-changelog].
- `.agents/bundles/knowledge/domains/framework/subdomains.md` — "Passkeys and native OAuth" section [^subdomains].
- `src/py/vertebra/framework/auth/passkeys.py` after `t01`, for exact names and messages.
- `src/py/vertebra/framework/security/operations.py` — `OperationRateLimitGuard.check`, `REGISTRATION`, `PASSKEY_REGISTER_VERIFY` [^rate-limit-guard].

## Contracts & Edge Cases

- **Usage guide.** Add `### Passwordless passkey signup` after the registration and sign-in bullets and before the store paragraph. Include one Python example in the existing style: `TypeDependency`, `FromHeader`, `JSONBody`, and a `msgspec.Struct` body with `rename="camel"`. It shows:
  - `@post("/auth/passkeys/signup/begin")` calling `begin_signup(origin, binding=signup_tx, user_name=..., display_name=...)`.
  - `@post("/auth/passkeys/signup/finish")` calling `finish_signup(..., create_account=..., discard_account=...)` and returning the new subject.
  - An async `create_account(user_handle, credential)` that inserts the account row and returns `Principal(subject=...)`.
- **Prose after the example** says:
  - the binding is an application-issued signup transaction, because no session exists yet;
  - no account or credential exists until `finish_signup` succeeds, so a cancelled browser prompt leaves nothing behind;
  - when account and passkey rows share a database, run `create_account` and the store write in one transaction;
  - `discard_account` removes the account when they do not share a database;
  - once `create_account` returns, persistence and `discard_account` finish when the request task is cancelled, for example by a timeout or a client disconnect, and the cancellation is then re-raised;
  - a server shutdown that cancels every task can still interrupt the store write, so a single transaction for the account and passkey rows is the reliable pattern;
  - check `REGISTRATION` before `begin_signup` and `PASSKEY_REGISTER_VERIFY` before `finish_signup` with `OperationRateLimitGuard.check`.
- **Store paragraph.** Add one sentence: implement `add_signup_credential` as a single transaction or atomic operation that binds the handle and inserts the credential, writing nothing when either check fails.
- **Reference.** Add `::: vertebra.framework.auth.passkeys.PasskeyStore` with `heading_level: 4` and `members:` listing all seven protocol methods, placed before `PasskeyService`.
- **Changelog.** In the existing #305 bullet of both `docs/changelog/index.md` and `CHANGELOG.md`, replace ``PasskeyStore.bind_user_handle()`` with ``PasskeyStore.add_signup_credential()``. It binds the user handle and stores the first credential in one atomic step. Add no new bullet.
- **Knowledge.** Rewrite the passwordless signup bullet in present tense:
  - `finish_signup` calls `PasskeyStore.add_signup_credential` once;
  - once `create_account` returns, the write and `discard_account` run to completion when the calling task is cancelled, and the cancellation is then re-raised;
  - a loop-wide drain that cancels every task can interrupt the write, so the store's atomicity decides the outcome;
  - a failed signup leaves no handle binding.
  Do not claim the write is immune to all cancellation.
  Keep the existing `[^passkeys]` footnote, and add no `sources:` entries unless a new file is cited.
- Public docs never mention planning ids, chapters, or internal tooling. Code examples have no inline `#` comments.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `grep -rn "bind_user_handle" docs CHANGELOG.md .agents/bundles/knowledge` | No matches |
| `flow okf validate .agents/bundles` | No findings in `subdomains.md` |
| Usage-guide example | Imports resolve from `vertebra`, `vertebra.framework.auth`, and `vertebra.framework.security` |

## Verification

```bash
! grep -rn "bind_user_handle" docs CHANGELOG.md .agents/bundles/knowledge
uv run --no-sync python -c "from vertebra import FromHeader, JSONBody, TypeDependency, post"
uv run --no-sync python -c "from vertebra.framework.auth import PasskeyService, PasskeySignupResult, PasskeyStore; from vertebra.framework.security import REGISTRATION, PASSKEY_REGISTER_VERIFY, OperationRateLimitGuard"
flow okf validate .agents/bundles
```

The full `make docs` build runs at finish, not in the fast check.

## Acceptance Criteria

- The usage guide has a passwordless signup subsection with begin and finish routes, transaction guidance, and rate-limit operations.
- The auth reference renders `PasskeyStore` with `add_signup_credential`.
- Both changelog copies and the knowledge chapter name `add_signup_credential`. Nothing under `docs/`, in `CHANGELOG.md`, or in the knowledge tree names `bind_user_handle`.
- `flow okf validate` passes for `subdomains.md`.

[^usage-guide]: repo:docs/usage/native-webview-identity.md
[^auth-reference]: repo:docs/reference/auth.md
[^changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
[^subdomains]: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
[^rate-limit-guard]: repo:src/py/vertebra/framework/security/operations.py::OperationRateLimitGuard
