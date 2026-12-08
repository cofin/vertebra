---
type: Task
id: "ch11-tests-core:t11"
chapter_id: ch11-tests-core
title: "Split agent runtime tests and move provider tests"
description: "Split test_runtime_and_workflows.py by module and move provider and workflow tests into files that mirror agent/providers and agent modules."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t10"
read_set:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/py/tests/unit/agent/test_provider_bedrock.py
  - src/py/tests/unit/agent/test_provider_chat.py
  - src/py/tests/unit/agent/test_provider_live.py
  - src/py/tests/unit/agent/test_provider_responses.py
  - src/py/tests/unit/agent/test_provider_transport.py
  - src/py/tests/unit/agent/test_workflow_planning.py
  - src/py/vertebra/agent/providers/
  - docs/usage/a2a-and-workflows.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
files:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/py/tests/unit/agent/test_runtime.py
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/agent/test_controller.py
  - src/py/tests/unit/agent/test_sessions.py
  - src/py/tests/unit/agent/test_workflow.py
  - src/py/tests/unit/agent/test_plugin.py
  - src/py/tests/unit/agent/test_planning.py
  - src/py/tests/unit/agent/test_workflow_planning.py
  - src/py/tests/unit/agent/providers/__init__.py
  - src/py/tests/unit/agent/providers/test_google.py
  - src/py/tests/unit/agent/providers/test_bedrock.py
  - src/py/tests/unit/agent/providers/test_chat.py
  - src/py/tests/unit/agent/providers/test_responses.py
  - src/py/tests/unit/agent/providers/test_http.py
  - src/py/tests/unit/agent/providers/test_live.py
  - src/py/tests/unit/agent/test_provider_bedrock.py
  - src/py/tests/unit/agent/test_provider_chat.py
  - src/py/tests/unit/agent/test_provider_live.py
  - src/py/tests/unit/agent/test_provider_responses.py
  - src/py/tests/unit/agent/test_provider_transport.py
  - docs/usage/a2a-and-workflows.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/agent/providers/
  - src/py/tests/unit/agent/test_runtime.py
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/agent/test_controller.py
  - src/py/tests/unit/agent/test_sessions.py
estimated_loc: 3300
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: b93a97f6
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: b93a97f6
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Polyglot test matrix and test file references"
  - id: a2a-docs
    resource: docs/usage/a2a-and-workflows.md
    title: "Agent workflow usage guide that names the live provider test"
tags:
  - tests
  - layout
  - agent
---

# Split agent runtime tests and move provider tests

## Objective & Scope Boundary

Split `unit/agent/test_runtime_and_workflows.py` (2,990 lines) by the module under test, and move the five `test_provider_*.py` files into `unit/agent/providers/` [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/agent/test_runtime_and_workflows.py`
- `src/py/tests/unit/agent/test_provider_{bedrock,chat,live,responses,transport}.py`, `test_workflow_planning.py`
- `ls src/py/vertebra/agent/ src/py/vertebra/agent/providers/` after chapter 7 (it moves `GoogleGenAIProvider` and `ConfirmationGate` into new modules under PA-18)
- `docs/usage/a2a-and-workflows.md` (names `test_provider_live.py`)

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
| Tests | Target |
| --- | --- |
| `google_*` runs (scout: lines 122-592) | `unit/agent/providers/test_google.py`, or the file named after the module chapter 7 creates for `GoogleGenAIProvider` |
| `confirmation_gate`, `provider_confirmation` runs (scout: 2448-2710) | `unit/agent/test_confirmation.py` |
| `agent_runtime`, `run_turn`, `stream_turn`, `expired_turn` and related | `unit/agent/test_runtime.py` |
| `agent_chat`, `chat_*`, `chat_controller`, `controller_saves` | `unit/agent/test_controller.py` |
| `sqlspec_session`, `session_store` | `unit/agent/test_sessions.py` |
| `workflow_engine`, `dynamic_workflow`, `plantree_decomposition` | `unit/agent/test_workflow.py` and `unit/agent/test_planning.py` (merge `test_workflow_planning.py` into `test_planning.py`) |
| `agent_plugin` | `unit/agent/test_plugin.py` |
| `test_provider_bedrock.py`, `test_provider_chat.py`, `test_provider_responses.py` | `providers/test_bedrock.py`, `providers/test_chat.py`, `providers/test_responses.py` |
| `test_provider_transport.py` | `providers/test_http.py` (mirrors `providers/_http.py`) |
| `test_provider_live.py` | `providers/test_live.py` |

- Keep `@pytest.mark.usefixtures("forced_thread_switches")` and every marker on moved tests.
- Update the `docs/usage/a2a-and-workflows.md` path to `providers/test_live.py`.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| new files | pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent && uv run --no-sync ruff format --check src/py/tests/unit/agent
uv run --no-sync mypy src/py/tests/unit/agent/providers src/py/tests/unit/agent/test_runtime.py src/py/tests/unit/agent/test_confirmation.py src/py/tests/unit/agent/test_controller.py src/py/tests/unit/agent/test_sessions.py
uv run --no-sync pytest src/py/tests/unit/agent/providers src/py/tests/unit/agent/test_runtime.py src/py/tests/unit/agent/test_confirmation.py src/py/tests/unit/agent/test_controller.py src/py/tests/unit/agent/test_sessions.py src/py/tests/unit/agent/test_workflow.py src/py/tests/unit/agent/test_planning.py src/py/tests/unit/agent/test_plugin.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `git grep -n "test_runtime_and_workflows\|test_provider_\|test_workflow_planning"` returns nothing.
- `unit/agent/providers/` mirrors `src/py/vertebra/agent/providers/` for every module that has tests.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test matrix and test file references.
[^a2a-docs]: `docs/usage/a2a-and-workflows.md` — Agent workflow usage guide that names the live provider test.
