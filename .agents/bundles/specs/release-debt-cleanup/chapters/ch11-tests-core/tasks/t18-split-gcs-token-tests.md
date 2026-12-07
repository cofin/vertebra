---
type: Task
id: "ch11-tests-core:t18"
chapter_id: ch11-tests-core
title: "Move DuckDB and embedder tests out of GCS token tests"
description: "Move the DuckDB driver and Google embedder tests out of storage/test_gcs_token_refresh.py into unit/db/adapters/duckdb and unit/embeddings."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t01"
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/db/adapters/duckdb/
files:
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
tests:
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: e46aba4d
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: e46aba4d
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: embeddings-chapter
    resource: .agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md
    title: "Embeddings domain chapter citing test_google_embedders.py"
tags:
  - tests
  - layout
  - storage
---

# Move DuckDB and embedder tests out of GCS token tests

## Objective & Scope Boundary

`unit/storage/test_gcs_token_refresh.py` (1,959 lines) also holds DuckDB driver tests and Google embedder tests. Move them to the directories of the modules they exercise [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/storage/test_gcs_token_refresh.py` (`duckdb` runs, `google_embedder` test, `vertebra_*` embedder tests)
- `src/py/tests/unit/embeddings/test_google_embedders.py`
- `src/py/tests/unit/db/adapters/duckdb/` (created by `ch10-tests-data:t33`; `make duckdb-test` runs this directory)

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- DuckDB tests (`test_duckdb_*`) -> new file `src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py`. A fixture that already exists in that directory's `conftest.py` is reused, not copied.
- Google embedder tests -> append to `unit/embeddings/test_google_embedders.py`.
- GCP token tests stay in `test_gcs_token_refresh.py`.
- This task writes one new file under `unit/db/`, which chapter 10 owns; chapter 11 runs after chapter 10, so the engine directory already exists.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count across the three files, before and after | equal |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py && uv run --no-sync ruff format --check src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
uv run --no-sync mypy src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
uv run --no-sync pytest src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n -E "def test_(duckdb|google_embedder)" -- src/py/tests/unit/storage` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^embeddings-chapter]: `.agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md` — Embeddings domain chapter citing test_google_embedders.py.
