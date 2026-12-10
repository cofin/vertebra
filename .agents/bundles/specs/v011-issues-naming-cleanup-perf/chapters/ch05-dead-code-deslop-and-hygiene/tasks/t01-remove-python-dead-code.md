---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t01"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Remove verified Python dead code in sessions and onefile packaging"
description: "Delete unused ServerSideSessionMiddleware._verify_cookie and the ONEFILE_TRAILER_STRUCT module alias while preserving server/_webtransport.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/sessions.py:400-428"
  - "src/py/vertebra/build/packaging/onefile.py:18-40"
  - "src/py/vertebra/build/packaging/onefile.py:79-98"
  - "src/py/tests/unit/framework/test_server_side_sessions.py:1-80"
  - "src/py/tests/unit/build/packaging/test_onefile.py:1-120"
files:
  - src/py/vertebra/framework/sessions.py
  - src/py/vertebra/build/packaging/onefile.py
tests: []
estimated_loc: 25
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-sessions
    resource: src/py/vertebra/framework/sessions.py
    title: "ServerSideSessionMiddleware signed cookie verification"
  - id: src-onefile
    resource: src/py/vertebra/build/packaging/onefile.py
    title: "OnefileBuilder VTB1FILE trailer constants"
  - id: src-webtransport
    resource: src/py/vertebra/server/_webtransport.py
    title: "Preserved HTTP/3 WebTransport handler"
tags:
  - dead-code
  - python
  - sessions
  - packaging
completed_at: 2026-12-09T23:33:44Z
blocked_reason: null
---

# Task t01: Remove Verified Python Dead Code

## Objective & Scope Boundary

Remove two verified unused Python symbols from `REQ-13`: `ServerSideSessionMiddleware._verify_cookie` [^src-sessions] and the `ONEFILE_TRAILER_STRUCT` alias in `onefile.py` [^src-onefile]. Leave `src/py/vertebra/server/_webtransport.py` [^src-webtransport] completely untouched.

## Bounded Read Manifest

- `src/py/vertebra/framework/sessions.py:400-428` — `_sign_session_id`, unused `_verify_cookie`, and active `_verify_cookie_with_rotation`.
- `src/py/vertebra/build/packaging/onefile.py:18-40` — `TRAILER_STRUCT` import, `__all__`, and unused `ONEFILE_TRAILER_STRUCT` alias.
- `src/py/vertebra/build/packaging/onefile.py:79-98` — `OnefileBuilder.build` trailer serialization call site.
- `src/py/tests/unit/framework/test_server_side_sessions.py:1-80` — session cookie signing and rotation baseline tests.
- `src/py/tests/unit/build/packaging/test_onefile.py:1-120` — onefile trailer build and inspection tests.

## Contracts & Edge Cases

- Delete `ServerSideSessionMiddleware._verify_cookie` (`src/py/vertebra/framework/sessions.py:405-408`). Keep `_verify_cookie_with_rotation` unchanged because all live verification paths call it directly.
- Delete `ONEFILE_TRAILER_STRUCT = TRAILER_STRUCT` (`src/py/vertebra/build/packaging/onefile.py:37`). Call `TRAILER_STRUCT.pack(ONEFILE_MAGIC, length, digest)` directly inside `OnefileBuilder.build` (`src/py/vertebra/build/packaging/onefile.py:91`).
- Keep `ONEFILE_MAGIC` and `ONEFILE_TRAILER_SIZE` exported in `__all__` (`src/py/vertebra/build/packaging/onefile.py:30-34`).
- Verify symbol deletion via static search and existing behavioral tests; do not add permanent negative `hasattr(...) is False` tombstone tests.
- Keep zero inline `#` comments in edited Python files.
- Verify `src/py/vertebra/server/_webtransport.py` remains present and unmodified.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| Cookie verification and key rotation | `src/py/tests/unit/framework/test_server_side_sessions.py` | Existing behavioral tests confirm signed primary and fallback cookies verify and re-sign through `_verify_cookie_with_rotation`. |
| Onefile trailer serialization | `src/py/tests/unit/build/packaging/test_onefile.py` | Existing behavioral tests confirm `OnefileBuilder.build` produces a valid 48-byte footer inspected by `OnefileBuilder.inspect_trailer`. |
| Dead symbol removal verified statically | `sessions.py`, `onefile.py` | Static `rg` search returns zero matches for `def _verify_cookie` or `ONEFILE_TRAILER_STRUCT`. |

## Verification

Run the focused Python tests, static symbol search, and static checks:

```bash
! rg -n "def _verify_cookie\b|ONEFILE_TRAILER_STRUCT" src/py/vertebra/framework/sessions.py src/py/vertebra/build/packaging/onefile.py
uv run --no-sync pytest src/py/tests/unit/framework/test_server_side_sessions.py src/py/tests/unit/build/packaging/test_onefile.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/sessions.py src/py/vertebra/build/packaging/onefile.py
uv run --no-sync mypy src/py/vertebra/framework/sessions.py src/py/vertebra/build/packaging/onefile.py
uv run --no-sync pyright src/py/vertebra/framework/sessions.py src/py/vertebra/build/packaging/onefile.py
```

## Acceptance Criteria

- [ ] `ServerSideSessionMiddleware._verify_cookie` is deleted and `_verify_cookie_with_rotation` passes all existing session tests.
- [ ] `ONEFILE_TRAILER_STRUCT` is deleted and `OnefileBuilder.build` uses `TRAILER_STRUCT` directly.
- [ ] Zero negative `hasattr(...) is False` tombstone assertions are added to test suites.
- [ ] `src/py/vertebra/server/_webtransport.py` is unchanged.
- [ ] Static search, `pytest`, `ruff`, `mypy`, and `pyright` commands exit `0`.

[^src-sessions]: `src/py/vertebra/framework/sessions.py` — ServerSideSessionMiddleware signed cookie verification.
[^src-onefile]: `src/py/vertebra/build/packaging/onefile.py` — OnefileBuilder VTB1FILE trailer constants.
[^src-webtransport]: `src/py/vertebra/server/_webtransport.py` — Preserved HTTP/3 WebTransport handler.
