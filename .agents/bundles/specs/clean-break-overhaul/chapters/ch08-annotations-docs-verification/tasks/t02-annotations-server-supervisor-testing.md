---
type: Task
id: "ch08:t02"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in vertebra/server, supervisor, and testing"
description: "Remove from __future__ import annotations across src/py/vertebra/server, src/py/vertebra/supervisor, and src/py/vertebra/testing (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/server/platform.py:1-50"
  - "src/py/vertebra/supervisor/__init__.py:1-48"
  - "src/py/vertebra/testing/_mounts.py:1-50"
files:
  - src/py/vertebra/server
  - src/py/vertebra/supervisor
  - src/py/vertebra/testing
tests:
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/testing/test_client.py
estimated_loc: 135
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: server-platform
    resource: "repo:src/py/vertebra/server/platform.py"
    title: "Server platform diagnostics and lifecycle module"
  - id: supervisor
    resource: "repo:src/py/vertebra/supervisor/__init__.py"
    title: "Process supervisor package facade"
  - id: testing-mounts
    resource: "repo:src/py/vertebra/testing/_mounts.py"
    title: "In-process test client mount dispatch helpers"
tags:
  - annotations
  - server
  - supervisor
  - testing
---

# ch08:t02 — Remove Future Annotations in `vertebra/server`, `supervisor`, and `testing`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/server/`, `src/py/vertebra/supervisor/`, and `src/py/vertebra/testing/` (including split packages `server/worker/`, `server/responses/`, and `testing/{_base,_sync,_async,_capture}.py` created in `ch06`) (`#355`)[^server-platform][^supervisor][^testing-mounts].

Out of scope: `src/py/tests/` (owned by `ch08:t28`–`ch08:t30`).

## Bounded Read Manifest

- `src/py/vertebra/server/platform.py:1-50` — future import, `TYPE_CHECKING` guard, and annotations.
- `src/py/vertebra/supervisor/__init__.py:1-48` — future import and supervisor package re-exports.
- `src/py/vertebra/testing/_mounts.py:1-50` — future import and mounted-app test helpers.
- Discover all `.py` files carrying `from __future__ import annotations` inside the three owned directories at execution time via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` from every `.py` file inside `src/py/vertebra/server`, `src/py/vertebra/supervisor`, and `src/py/vertebra/testing`.
- Quote only `TYPE_CHECKING`-only names, class self-references, and genuine forward references. Never quote annotations already bound at runtime (`UP037`).
- Never hoist optional dependencies or cyclic `framework` imports out of `if TYPE_CHECKING:` blocks.
- Keep zero inline `#` comments (`PY-02`) and verify every module imports cleanly without `NameError`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/{server,supervisor,testing}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/{server,supervisor,testing}` | All exit `0` |
| Unit suites | `test_dispatch.py`, `test_client.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/server src/py/vertebra/supervisor src/py/vertebra/testing && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/server src/py/vertebra/supervisor src/py/vertebra/testing
uv run --no-sync mypy src/py/vertebra/server src/py/vertebra/supervisor src/py/vertebra/testing
uv run --no-sync pyright src/py/vertebra/server src/py/vertebra/supervisor src/py/vertebra/testing
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/testing/test_client.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/vertebra/server`, `src/py/vertebra/supervisor`, and `src/py/vertebra/testing`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical server/testing unit tests exit `0`.
