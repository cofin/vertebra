---
type: Task
id: "ch08:t08"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in agent/mcp/_core and agent/mcp/transports"
description: "Remove from __future__ import annotations across src/py/vertebra/agent/mcp/_core and src/py/vertebra/agent/mcp/transports (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/_core/__init__.py:1-5"
  - "src/py/vertebra/agent/mcp/transports/__init__.py:1-35"
files:
  - src/py/vertebra/agent/mcp/_core
  - src/py/vertebra/agent/mcp/transports
tests:
  - src/py/tests/unit/agent/mcp/core/test_http.py
estimated_loc: 165
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: mcp-core
    resource: "repo:src/py/vertebra/agent/mcp/_core/__init__.py"
    title: "MCP core harness package"
  - id: mcp-transports
    resource: "repo:src/py/vertebra/agent/mcp/transports/__init__.py"
    title: "MCP transport adapters package"
tags:
  - annotations
  - agent
  - mcp
---

# ch08:t08 — Remove Future Annotations in `agent/mcp/_core` and `agent/mcp/transports`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/agent/mcp/_core/` and `src/py/vertebra/agent/mcp/transports/` (`#355`)[^mcp-core][^mcp-transports].

Out of scope: root `agent/mcp/*.py` and `ch06` split packages (`ch08:t09`), and non-MCP `agent/` packages (`ch08:t10`).

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/_core/__init__.py:1-5` — future import and MCP core exports.
- `src/py/vertebra/agent/mcp/transports/__init__.py:1-35` — future import and transport typing.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/agent/mcp/_core src/py/vertebra/agent/mcp/transports`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `agent/mcp/_core` and `agent/mcp/transports`.
- Quote only `TYPE_CHECKING`-only names and genuine forward/self references; keep optional framework/transport types inside `if TYPE_CHECKING:`.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `agent/mcp/_core`, `agent/mcp/transports` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `agent/mcp/_core`, `agent/mcp/transports` | All exit `0` |
| Unit suite | `src/py/tests/unit/agent/mcp/core/test_http.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/agent/mcp/_core src/py/vertebra/agent/mcp/transports && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/agent/mcp/_core src/py/vertebra/agent/mcp/transports
uv run --no-sync mypy src/py/vertebra/agent/mcp/_core src/py/vertebra/agent/mcp/transports
uv run --no-sync pyright src/py/vertebra/agent/mcp/_core src/py/vertebra/agent/mcp/transports
uv run --no-sync pytest src/py/tests/unit/agent/mcp/core/test_http.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `agent/mcp/_core` and `agent/mcp/transports`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_http.py` exit `0`.
