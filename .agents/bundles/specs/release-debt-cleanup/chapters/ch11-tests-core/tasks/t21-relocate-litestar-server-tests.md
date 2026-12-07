---
type: Task
id: "ch11-tests-core:t21"
chapter_id: ch11-tests-core
title: "Move Litestar fast-path tests out of unit/server"
description: "Move the three test_litestar_* files from unit/server into the Litestar extension test directory."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_litestar_routing_acceleration.py
  - src/py/tests/unit/server/test_litestar_rust_offload.py
  - src/py/tests/unit/extensions/
files:
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_litestar_routing_acceleration.py
  - src/py/tests/unit/server/test_litestar_rust_offload.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
  - src/py/tests/unit/extensions/litestar/test_router.py
  - src/py/tests/unit/extensions/litestar/test_offload.py
tests:
  - src/py/tests/unit/extensions/litestar/
estimated_loc: 2300
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 292bf21c
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 292bf21c
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
tags:
  - tests
  - layout
  - litestar
---

# Move Litestar fast-path tests out of unit/server

## Objective & Scope Boundary

`unit/server/test_litestar_direct_fastpath.py`, `test_litestar_routing_acceleration.py`, and `test_litestar_rust_offload.py` test `vertebra.extensions.litestar.{fastpath,router,offload}`. Move them to the Litestar extension test directory [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- The three files
- `ls src/py/tests/unit/extensions/` at execution time

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- Targets: `extensions/litestar/test_fastpath.py`, `extensions/litestar/test_router.py`, `extensions/litestar/test_offload.py`. If chapter 10 already created files with these names, append to them.
- `unit/extensions/` belongs to chapter 10. Chapter 10 (`ch10-tests-data:t37`) creates `extensions/litestar/` with its `__init__.py`; this task adds files to that directory and does not recreate `__init__.py`.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| `pytest src/py/tests/unit/extensions/litestar` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/litestar && uv run --no-sync ruff format --check src/py/tests/unit/extensions/litestar
uv run --no-sync mypy src/py/tests/unit/extensions/litestar
uv run --no-sync pytest src/py/tests/unit/extensions/litestar -n auto -q --tb=short
```

## Acceptance Criteria

- `ls src/py/tests/unit/server/test_litestar_*` matches nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
