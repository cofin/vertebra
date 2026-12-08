---
type: Task
id: "ch11-tests-core:t15"
chapter_id: ch11-tests-core
title: "Split the framework subdomains catch-all test file"
description: "Move test_framework_subdomains.py tests into framework files that mirror security, htmx, channels, stores, storage, and the other framework modules."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/vertebra/framework/
files:
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/security/
  - src/py/tests/unit/framework/test_htmx.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/framework/test_stores.py
  - src/py/tests/unit/framework/test_storage.py
  - src/py/tests/unit/framework/test_autowire.py
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/wasm/__init__.py
  - src/py/tests/unit/wasm/test_wasm.py
tests:
  - src/py/tests/unit/framework/
  - src/py/tests/unit/wasm/
estimated_loc: 2100
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 8118424e
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 8118424e
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
tags:
  - tests
  - layout
  - framework
---

# Split the framework subdomains catch-all test file

## Objective & Scope Boundary

Split `unit/framework/test_framework_subdomains.py` (2,064 lines) so each test lives with the framework module it exercises [^scout-tests-other] [^test-strength].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/framework/test_framework_subdomains.py`
- `ls src/py/vertebra/framework/` after chapter 2, which turns `security.py` and `params.py` into packages

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- Security, JWT, CSRF, rate-limit, and guard tests (about 30, scout: lines 759-1765) go to `unit/framework/security/test_<submodule>.py`, one file per submodule chapter 2 created. Move the existing `test_security.py` into that package by the same rule.
- `htmx` tests -> `test_htmx.py`; `stores` and `key` -> `test_stores.py`; `storage` -> `test_storage.py`; `autowire` -> `test_autowire.py`.
- `channels`, `di`, `queues`/`queue`, and `openapi`/`asyncapi` tests append to the existing `test_channels.py`, `test_di_provider.py`, `test_queue_plugin.py`, and `test_openapi_asyncapi_plugins.py`. `test_channels.py` exists from `ch10-tests-data:t34`, which moved the channel bus tests there; append to it and keep its tests, and include its tests in the before-and-after count.
- `wasm` tests go to a new `unit/wasm/test_wasm.py` with an empty `unit/wasm/__init__.py`; `t20` appends to it.
- The old file no longer exists at the end.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected count under `unit/framework` plus `unit/wasm`, before and after | equal |
| `pytest src/py/tests/unit/framework` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/framework && uv run --no-sync ruff format --check src/py/tests/unit/framework
uv run --no-sync mypy src/py/tests/unit/framework
uv run --no-sync pytest src/py/tests/unit/framework -n auto -q --tb=short
```

## Acceptance Criteria

- `git grep -n "test_framework_subdomains"` returns nothing.
- `unit/framework/security/` mirrors `src/py/vertebra/framework/security/`.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
