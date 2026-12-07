---
type: Task
id: "ch11-tests-core:t14"
chapter_id: ch11-tests-core
title: "Split the telemetry and platform catch-all test file"
description: "Move test_telemetry_and_platform.py into unit/telemetry files mirroring telemetry modules, with z-page and health tests in unit/server/test_platform.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/vertebra/telemetry/
  - src/py/vertebra/server/platform.py
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
files:
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/telemetry/__init__.py
  - src/py/tests/unit/telemetry/test_logger.py
  - src/py/tests/unit/telemetry/test_otel.py
  - src/py/tests/unit/telemetry/test_genai.py
  - src/py/tests/unit/telemetry/test_plugin.py
  - src/py/tests/unit/telemetry/test_db_propagation.py
  - src/py/tests/unit/server/test_platform.py
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
tests:
  - src/py/tests/unit/telemetry/
  - src/py/tests/unit/server/test_platform.py
estimated_loc: 2900
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: e465c561
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: e465c561
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: telemetry-chapter
    resource: .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
    title: "Telemetry domain chapter that cites the old test file"
tags:
  - tests
  - layout
  - telemetry
---

# Split the telemetry and platform catch-all test file

## Objective & Scope Boundary

Split `unit/telemetry/test_telemetry_and_platform.py` (2,892 lines, the only file in its directory) into files mirroring `src/py/vertebra/telemetry/`. Z-page, health probe, lame-duck, and worker-loop platform tests move to `unit/server/test_platform.py`, mirroring `server/platform.py` [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/telemetry/test_telemetry_and_platform.py`
- `ls src/py/vertebra/telemetry/`: `db_propagation.py`, `genai.py`, `logger.py`, `otel.py`, `plugin.py`
- `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` (five references)

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- `w3c`, `log`, `logging`, `structlog` tests -> `test_logger.py`; `span`, `traceparent`, `open*` OTel tests -> `test_otel.py`; `genai` tests -> `test_genai.py`; `telemetry` plugin tests (scout: lines 2528-2819) and route/handler naming tests -> `test_plugin.py`; DB propagation tests -> `test_db_propagation.py` only if any exist.
- `zpages`, `worker`, `live`, `platform`, `run` tests that exercise `vertebra.server.platform` or `Worker` loop telemetry -> `unit/server/test_platform.py`. Keep `unit/server/test_platform_metrics.py` as is.
- `test_genai_module_places_tuple_dunder_all_at_module_top` moves to `test_genai.py` unchanged; `t22` deletes it.
- Add `src/py/tests/unit/telemetry/__init__.py`.
- The old file no longer exists at the end.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| `pytest src/py/tests/unit/telemetry src/py/tests/unit/server/test_platform.py` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/telemetry src/py/tests/unit/server/test_platform.py && uv run --no-sync ruff format --check src/py/tests/unit/telemetry src/py/tests/unit/server/test_platform.py
uv run --no-sync mypy src/py/tests/unit/telemetry src/py/tests/unit/server/test_platform.py
uv run --no-sync pytest src/py/tests/unit/telemetry src/py/tests/unit/server/test_platform.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `git grep -n "test_telemetry_and_platform"` returns nothing.
- No new file exceeds 1,200 lines without a keep reason in the commit body.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^telemetry-chapter]: `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` — Telemetry domain chapter that cites the old test file.
