---
type: Task
id: "ch08:t09"
chapter_id: ch08-annotations-docs-verification
title: "Remove remaining future annotations across vertebra/agent/mcp"
description: "Remove from __future__ import annotations from all remaining modules under src/py/vertebra/agent/mcp including ch06 split packages (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t08"
read_set:
  - "src/py/vertebra/agent/mcp/auth.py:1-55"
  - "src/py/vertebra/agent/mcp/routes.py:1-55"
files:
  - src/py/vertebra/agent/mcp
tests:
  - src/py/tests/unit/agent/mcp/test_client.py
estimated_loc: 195
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: mcp-auth
    resource: "repo:src/py/vertebra/agent/mcp/auth.py"
    title: "MCP authentication helpers module"
  - id: mcp-routes
    resource: "repo:src/py/vertebra/agent/mcp/routes.py"
    title: "MCP HTTP routes module"
tags:
  - annotations
  - agent
  - mcp
---

# ch08:t09 — Remove Remaining Future Annotations Across `vertebra/agent/mcp`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from all remaining `.py` modules under `src/py/vertebra/agent/mcp/` (including `oauth_proxy/`, `client/`, and `registry/` packages created in `ch06`) (`#355`)[^mcp-auth][^mcp-routes].

Runs after `ch08:t08` so the entire `agent/mcp/` package reaches zero occurrences.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/auth.py:1-55` — future import and MCP auth types.
- `src/py/vertebra/agent/mcp/routes.py:1-55` — future import and MCP route handler types.
- Discover every remaining file via `rg -l "from __future__ import annotations" src/py/vertebra/agent/mcp`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` from every remaining `.py` file under `src/py/vertebra/agent/mcp/`.
- Quote only `TYPE_CHECKING`-only names and genuine forward/self references; preserve optional `websockets` / `httpx` / `cryptography` `TYPE_CHECKING` isolation.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/agent/mcp` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/agent/mcp` | All exit `0` |
| Unit suite | `src/py/tests/unit/agent/mcp/test_client.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/agent/mcp && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/agent/mcp
uv run --no-sync mypy src/py/vertebra/agent/mcp
uv run --no-sync pyright src/py/vertebra/agent/mcp
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_client.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain anywhere under `src/py/vertebra/agent/mcp/`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_client.py` exit `0`.
