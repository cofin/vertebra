---
type: Task
id: "ch02-framework:t12"
chapter_id: ch02-framework
title: "Audit and cut auth and realtime modules"
description: "Audit auth/oauth.py, auth/passkeys.py, and realtime_auth.py, which the scout counted but never opened, and apply equivalent R1-R4 cuts within the chapter keep list."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/auth/oauth.py"
  - "src/py/vertebra/framework/auth/passkeys.py"
  - "src/py/vertebra/framework/realtime_auth.py"
files:
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/realtime_auth.py
tests:
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/framework/test_passkeys.py
  - src/py/tests/unit/framework/test_realtime_auth.py
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
tags:
  - framework
  - auth
  - audit
---

# Audit and cut auth and realtime modules

## Objective & Scope Boundary

Class `equivalent` only. The scout counted these files but did not open them; `realtime_auth.py` has 14 and `auth/oauth.py` 12 single-class module helpers [^scout-framework].

Look for:

- R1: `isinstance`, `hasattr`, `getattr` with default, and `callable` on values our code or our stubs type; `Any` on our own types.
- R2: `except Exception` and `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- R3: sync and async twins and near-verbatim copies; share only members that perform no I/O.
- R4: private symbols with no caller (prove with `git grep -n -F` plus `__all__`, docs, and dynamic dispatch).
- Single-class module helpers that should become private methods.

Apply only equivalent cuts. List every public-change candidate in the commit message for a new register row; do not apply it.

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/oauth.py`
- `src/py/vertebra/framework/auth/passkeys.py`
- `src/py/vertebra/framework/realtime_auth.py`

## Contracts & Edge Cases

- Fail-closed auth paths stay: OAuth state and PKCE verification, WebAuthn attestation and assertion checks, realtime token checks.
- Decoding of provider JSON, WebAuthn CBOR, and client-supplied tokens is untrusted input; its checks stay.
- Layout reorder waits for `t18`; move helpers onto classes here only when the cut itself needs it.

## Test Matrix

| Case | Test |
| --- | --- |
| OAuth PKCE flow and state rejection | `test_oauth_pkce.py` |
| Passkey registration and assertion | `test_passkeys.py` |
| Realtime auth accept and reject | `test_realtime_auth.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_oauth_pkce.py src/py/tests/unit/framework/test_passkeys.py src/py/tests/unit/framework/test_realtime_auth.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- Each file has been read in full and every R1-R4 hit is either cut or kept with a reason in the commit message.
- No public signature changes.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
