---
type: Task
id: "ch11-tests-core:t10"
chapter_id: ch11-tests-core
title: "Split the agent core catch-all test file"
description: "Move test_core_and_observability.py into unit/agent/core/ files that mirror agent/core modules, and merge telemetry tests into unit/agent/test_telemetry.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_agent_telemetry.py
  - src/py/vertebra/agent/core/
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
files:
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_agent_telemetry.py
  - src/py/tests/unit/agent/test_telemetry.py
  - src/py/tests/unit/agent/core/__init__.py
  - src/py/tests/unit/agent/core/test_jsonrpc.py
  - src/py/tests/unit/agent/core/test_sse.py
  - src/py/tests/unit/agent/core/test_sse_hub.py
  - src/py/tests/unit/agent/core/test_identity.py
  - src/py/tests/unit/agent/core/test_schema.py
  - src/py/tests/unit/agent/core/test_context.py
  - src/py/tests/unit/agent/core/test_cursor.py
  - src/py/tests/unit/agent/core/test_guards.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/agent/core/
  - src/py/tests/unit/agent/test_telemetry.py
estimated_loc: 3900
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 295f4f31
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 295f4f31
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Polyglot test matrix and test file references"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
tags:
  - tests
  - layout
  - agent
---

# Split the agent core catch-all test file

## Objective & Scope Boundary

Split `unit/agent/test_core_and_observability.py` (3,805 lines, 142 tests) so each test lives beside the `vertebra.agent.core` module it exercises [^scout-tests-other] [^test-strength]. Merge its telemetry tests with `test_agent_telemetry.py` into `unit/agent/test_telemetry.py`, mirroring `agent/telemetry.py`.

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/agent/test_core_and_observability.py`
- `src/py/tests/unit/agent/test_agent_telemetry.py`
- `ls src/py/vertebra/agent/core/` after chapter 7 (it adds `sse_cache.py` and may add `sse_readers.py`)
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` references to the old file

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- Assign each test to the file for the module whose public names it imports and calls: `core/jsonrpc.py` -> `test_jsonrpc.py`; `core/sse.py` (and `sse_cache.py` or `sse_readers.py` if chapter 7 created them) -> `test_sse.py` or `test_sse_cache.py`; `core/sse_hub.py` -> `test_sse_hub.py`; `core/identity.py` (IAP, JWKS, SPIFFE) -> `test_identity.py`; `core/schema.py` -> `test_schema.py`; `core/context.py` -> `test_context.py`; `core/cursor.py` -> `test_cursor.py`; `core/guards.py` -> `test_guards.py`.
- Seed ranges from the scout: SSE runs near lines 349-1429 and 2884-3400, identity near 2313-2689. Confirm by imports, not by line.
- Telemetry tests (`observability_harness`, `model_telemetry`, `agent_telemetry`, `turn_telemetry`) go to `unit/agent/test_telemetry.py` with the body of `test_agent_telemetry.py`. Delete `test_agent_telemetry.py`.
- Tests that span modules (provider tools, tool registration, `execute_tool`) go to the file of the outermost public entry they call; tests of `agent/mcp` names wait in place for `t12`. Name them in the commit body if any remain in a leftover file, and keep that file as `unit/agent/test_tools.py` mirroring `agent/tools/`.
- `test_core_and_observability.py` no longer exists at the end.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| `pytest src/py/tests/unit/agent/core src/py/tests/unit/agent/test_telemetry.py` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent && uv run --no-sync ruff format --check src/py/tests/unit/agent
uv run --no-sync mypy src/py/tests/unit/agent/core src/py/tests/unit/agent/test_telemetry.py
uv run --no-sync pytest src/py/tests/unit/agent/core src/py/tests/unit/agent/test_telemetry.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- No file in `unit/agent/core/` exceeds 1,200 lines; a larger one splits further by module or records its keep reason in the commit body.
- `git grep -n "test_core_and_observability\|test_agent_telemetry"` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test matrix and test file references.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
