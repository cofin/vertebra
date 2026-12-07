---
type: Task
id: "ch11-tests-core:t12"
chapter_id: ch11-tests-core
title: "Split the two MCP catch-all test files"
description: "Move test_mcp_core_and_plugin.py and test_mcp_protocol_sessions_and_sse.py into unit/agent/mcp/ files that mirror agent/mcp modules."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t08"
  - "ch11-tests-core:t11"
read_set:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/vertebra/agent/mcp/
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
files:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/mcp/__init__.py
  - src/py/tests/unit/agent/mcp/test_service.py
  - src/py/tests/unit/agent/mcp/test_sessions.py
  - src/py/tests/unit/agent/mcp/test_registry.py
  - src/py/tests/unit/agent/mcp/test_stdio.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/agent/mcp/test_protocol.py
  - src/py/tests/unit/agent/test_plugin.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/agent/mcp/
estimated_loc: 5800
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 82b80d42
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 82b80d42
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Polyglot test matrix and test file references"
tags:
  - tests
  - layout
  - mcp
---

# Split the two MCP catch-all test files

## Objective & Scope Boundary

Split `unit/agent/test_mcp_core_and_plugin.py` (2,977 lines) and `test_mcp_protocol_sessions_and_sse.py` (2,807 lines) into `unit/agent/mcp/` files that mirror `src/py/vertebra/agent/mcp/` [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- Both source test files
- `ls -R src/py/vertebra/agent/mcp/` after chapter 7, which moves `MCPCore` into an `agent/mcp/core/` package

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- `MCPCore` behavior tests go to `unit/agent/mcp/core/test_<submodule>.py` when chapter 7 created `agent/mcp/core/`; otherwise to `unit/agent/mcp/test_service.py`.
- Cache-slot and session tests (scout: lines 1647-2415 of the protocol file) go to `unit/agent/mcp/test_sessions.py`.
- Tool registry tests go to `test_registry.py`, stdio transport to `test_stdio.py`, HTTP route tests to `test_routes.py`, protocol frame and version negotiation tests to `test_protocol.py`.
- `AgentPlugin` tests go to `unit/agent/test_plugin.py` (created by `t11`).
- Shared doubles move to `unit/agent/mcp/_doubles.py`; keep `unit/agent/_sse.py` and `unit/agent/_cache_doubles.py` where they are.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| `pytest src/py/tests/unit/agent/mcp` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent && uv run --no-sync ruff format --check src/py/tests/unit/agent
uv run --no-sync mypy src/py/tests/unit/agent/mcp src/py/tests/unit/agent/test_plugin.py
uv run --no-sync pytest src/py/tests/unit/agent/mcp src/py/tests/unit/agent/test_plugin.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- Both catch-all files no longer exist, and `git grep -n "test_mcp_core_and_plugin\|test_mcp_protocol_sessions_and_sse"` returns nothing.
- No new file exceeds 1,200 lines without a keep reason in the commit body.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test matrix and test file references.
