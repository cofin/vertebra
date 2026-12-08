---
type: Task
id: "ch11-tests-core:t13"
chapter_id: ch11-tests-core
title: "Move remaining MCP and A2A tests into mirrored packages"
description: "Rename the remaining unit/agent/test_mcp_* and test_a2a_* files into unit/agent/mcp/ and unit/agent/a2a/ with module-mirroring names."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t12"
read_set:
  - src/py/tests/unit/agent/
  - src/py/vertebra/agent/mcp/
  - src/py/vertebra/agent/a2a/
  - src/py/vertebra/agent/bridges/
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
files:
  - src/py/tests/unit/agent/test_mcp_auth_extensions.py
  - src/py/tests/unit/agent/test_mcp_client_wire.py
  - src/py/tests/unit/agent/test_mcp_enterprise_tools.py
  - src/py/tests/unit/agent/test_mcp_event_binding.py
  - src/py/tests/unit/agent/test_mcp_experimental_bindings.py
  - src/py/tests/unit/agent/test_mcp_extension_registration.py
  - src/py/tests/unit/agent/test_mcp_mrtr.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
  - src/py/tests/unit/agent/test_mcp_skills_wire.py
  - src/py/tests/unit/agent/test_mcp_tasks_wire.py
  - src/py/tests/unit/agent/test_a2a_bridge_wire.py
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/unit/agent/test_a2a_sdk.py
  - src/py/tests/unit/agent/test_a2a_task_store.py
  - src/py/tests/unit/agent/test_a2a_wire.py
  - src/py/tests/unit/agent/fixtures/a2a_protojson.json
  - src/py/tests/unit/agent/a2a/__init__.py
  - src/py/tests/unit/agent/mcp/
  - src/py/tests/unit/agent/a2a/
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/agent/mcp/
  - src/py/tests/unit/agent/a2a/
estimated_loc: 11400
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: d31521a2
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: d31521a2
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
  - agent
---

# Move remaining MCP and A2A tests into mirrored packages

## Objective & Scope Boundary

Move the remaining 19 `test_mcp_*` and `test_a2a_*` files under `unit/agent/mcp/` and `unit/agent/a2a/` with names that mirror the source module under test [^scout-tests-other].

Class: `equivalent` (pure move, `git mv` where the file moves whole).

## Bounded Read Manifest

- Each file in `files:`
- `ls src/py/vertebra/agent/mcp src/py/vertebra/agent/a2a src/py/vertebra/agent/bridges` after chapter 7 (it adds `a2a/config.py` and `a2a/push.py`)

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
| Current file | Target |
| --- | --- |
| `test_mcp_auth_extensions.py` | `mcp/test_auth.py` |
| `test_mcp_client_wire.py` | `mcp/test_client.py` |
| `test_mcp_enterprise_tools.py` | `mcp/test_controllers.py` |
| `test_mcp_event_binding.py` | `mcp/test_events.py` |
| `test_mcp_experimental_bindings.py` | `mcp/experimental/test_bindings.py` |
| `test_mcp_extension_registration.py` | `mcp/test_extensions.py` |
| `test_mcp_mrtr.py` | `mcp/test_mrtr.py` |
| `test_mcp_native_mount.py` | `mcp/test_routes.py` (merge) or `mcp/test_native_mount.py` if merging passes 1,200 lines |
| `test_mcp_skills_and_ui_extensions.py` | `mcp/test_skills.py` |
| `test_mcp_skills_wire.py` | `mcp/test_skills_binding.py` |
| `test_mcp_tasks_wire.py` | `mcp/test_tasks.py` |
| `test_a2a_bridge_wire.py` | `unit/agent/bridges/test_a2a.py` |
| `test_a2a_grpc_binding.py` | `a2a/test_grpc.py` |
| `test_a2a_http_bindings.py` | `a2a/test_routes.py` |
| `test_a2a_lifecycle.py`, `test_a2a_protocol.py` | `a2a/test_service.py`; push-notification tests go to `a2a/test_push.py` when chapter 7 created `a2a/push.py` |
| `test_a2a_sdk.py` | `a2a/test_sdk.py` |
| `test_a2a_task_store.py` | `a2a/test_tasks.py` |
| `test_a2a_wire.py` | `a2a/test_wire.py` |

- Confirm each target by the module the file imports most; adjust the name when chapter 7 renamed the module, and say so in the commit body.
- Move `unit/agent/fixtures/a2a_protojson.json` to `unit/agent/a2a/fixtures/` so `Path(__file__).parent / "fixtures"` keeps working.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count under `unit/agent` before and after | equal |
| `pytest src/py/tests/unit/agent/mcp src/py/tests/unit/agent/a2a src/py/tests/unit/agent/bridges` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent && uv run --no-sync ruff format --check src/py/tests/unit/agent
uv run --no-sync mypy src/py/tests/unit/agent
uv run --no-sync pytest src/py/tests/unit/agent/mcp src/py/tests/unit/agent/a2a src/py/tests/unit/agent/bridges -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `ls src/py/tests/unit/agent/test_mcp_* src/py/tests/unit/agent/test_a2a_*` matches nothing.
- `git grep -n -E "unit/agent/test_(mcp|a2a)_"` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test matrix and test file references.
