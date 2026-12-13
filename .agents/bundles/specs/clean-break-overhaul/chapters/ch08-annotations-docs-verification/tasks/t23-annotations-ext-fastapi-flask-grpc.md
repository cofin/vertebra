---
type: Task
id: "ch08:t23"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in extensions/fastapi, flask, and grpc"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/{fastapi,flask,grpc} (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/fastapi/plugin.py:1-50"
  - "src/py/vertebra/extensions/flask/plugin.py:1-50"
  - "src/py/vertebra/extensions/grpc/plugin.py:1-50"
files:
  - src/py/vertebra/extensions/fastapi
  - src/py/vertebra/extensions/flask
  - src/py/vertebra/extensions/grpc
tests:
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
  - src/py/tests/unit/extensions/grpc/test_routes.py
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: ext-fastapi
    resource: "repo:src/py/vertebra/extensions/fastapi/plugin.py"
    title: "FastAPI extension plugin"
  - id: ext-flask
    resource: "repo:src/py/vertebra/extensions/flask/plugin.py"
    title: "Flask extension plugin"
  - id: ext-grpc
    resource: "repo:src/py/vertebra/extensions/grpc/plugin.py"
    title: "gRPC extension plugin"
tags:
  - annotations
  - extensions
  - fastapi
  - flask
  - grpc
---

# ch08:t23 — Remove Future Annotations in `extensions/fastapi`, `flask`, and `grpc`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/fastapi/`, `src/py/vertebra/extensions/flask/`, and `src/py/vertebra/extensions/grpc/` (`#355`)[^ext-fastapi][^ext-flask][^ext-grpc].

Out of scope: other extension packages (`ch08:t17`–`ch08:t22`, `ch08:t24`–`ch08:t25`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/fastapi/plugin.py:1-50` — future import and FastAPI/Pydantic types.
- `src/py/vertebra/extensions/flask/plugin.py:1-50` — future import and Flask types.
- `src/py/vertebra/extensions/grpc/plugin.py:1-50` — future import and Protobuf/gRPC types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `fastapi/`, `flask/`, and `grpc/`.
- Keep optional `fastapi`, `pydantic`, `flask`, `grpc`, and `google.protobuf` imports inside `if TYPE_CHECKING:` blocks, quoting annotations referencing them; preserve strict cross-extension isolation (`test_import_boundaries.py`).
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `extensions/{fastapi,flask,grpc}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `extensions/{fastapi,flask,grpc}` | All exit `0` |
| Unit suites | `fastapi/test_plugin.py`, `flask/test_plugin.py`, `grpc/test_routes.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/flask src/py/vertebra/extensions/grpc && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/flask src/py/vertebra/extensions/grpc
uv run --no-sync mypy src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/flask src/py/vertebra/extensions/grpc
uv run --no-sync pyright src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/flask src/py/vertebra/extensions/grpc
uv run --no-sync pytest src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/flask/test_plugin.py src/py/tests/unit/extensions/grpc/test_routes.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `extensions/{fastapi,flask,grpc}`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical FastAPI/Flask/gRPC tests exit `0`.
