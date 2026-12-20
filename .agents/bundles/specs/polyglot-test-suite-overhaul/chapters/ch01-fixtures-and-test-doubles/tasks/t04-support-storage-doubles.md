---
type: Task
id: "ch01:t04"
chapter_id: ch01-fixtures-and-test-doubles
title: "Build tests/_support/storage.py and migrate storage and GCS auth suites"
description: "Consolidate unit/storage/_doubles.py and duplicated inline upload, native store, and IAM handler fakes across storage unit tests into src/py/tests/_support/storage.py, deleting unit/storage/_doubles.py."
status: stable
state: completed
priority: medium
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/tests/unit/storage/_doubles.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/storage/test_signing.py
  - src/py/tests/unit/storage/test_multicloud_storage.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
files:
  - src/py/tests/_support/storage.py
  - src/py/tests/unit/storage/_doubles.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/storage/test_multicloud_storage.py
  - src/py/tests/unit/storage/test_signing.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: 6061fbe0
last_verified_at: "2026-12-20T00:37:00Z"
last_verified_commit: 6061fbe0
verification_evidence: "ruff check/format, mypy _support/storage.py, pytest 936 passed"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: storage-doubles
    resource: repo:src/py/tests/unit/storage/_doubles.py
    title: "MockTokenServer and token_server fixture (374 LOC)"
  - id: storage-arrow-test
    resource: repo:src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
    title: "Storage streaming tests with inline RecordingUpload and FailingUpload doubles"
  - id: storage-signing-test
    resource: repo:src/py/tests/unit/storage/test_signing.py
    title: "Storage URL signing tests with inline IAM handlers"
  - id: duckdb-gcs-test
    resource: repo:src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
    title: "DuckDB GCS auth caller importing unit/storage/_doubles.py"
tags:
  - testing
  - storage
  - gcs
  - test-doubles
---

# ch01:t04 — Build tests/_support/storage.py and migrate storage and GCS auth suites

## Objective & Scope Boundary

Move `MockTokenServer`, `b64url_encode`, `make_mock_jwt`, and the `token_server` pytest fixture from `src/py/tests/unit/storage/_doubles.py`[^storage-doubles] into `src/py/tests/_support/storage.py`, add reusable upload, native store, and IAM handler doubles deduplicated from storage unit tests[^storage-arrow-test][^storage-signing-test], delete `src/py/tests/unit/storage/_doubles.py`, and migrate all 7 caller files including `unit/db/adapters/duckdb/test_gcs_auth.py`[^duckdb-gcs-test].

Keep test assertions identical and do not touch any non-storage test files.

## Bounded Read Manifest

- `src/py/tests/unit/storage/_doubles.py`[^storage-doubles]
- `src/py/tests/unit/storage/test_gcs_token_refresh.py` and `src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py`[^duckdb-gcs-test]
- `src/py/tests/unit/storage/test_storage_arrow_and_streaming.py`[^storage-arrow-test]
- `src/py/tests/unit/storage/test_signing.py`[^storage-signing-test]
- `src/py/tests/unit/storage/test_multicloud_storage.py`, `test_storage_core_and_ranges.py`, and `test_storage_bulk_checksums_and_backends.py`

## Contracts & Edge Cases

- **`MockTokenServer` and `token_server` fixture**: Preserve every HTTP endpoint (`/computeMetadata/v1/instance/service-accounts/*`, `/oidc-token`, `/sts/token`, `/token`, `:generateIdToken`, `:generateAccessToken`, `:signBlob`, `/storage/v1/b/`, `/upload/storage/v1/b/`), lock-guarded counters, `fail_next_sign_blob_401` one-shot fault injection, and thread shutdown timeout (`join(timeout=2.0)`)[^storage-doubles].
- **Opt-in fixture re-export**: Callers `test_gcs_token_refresh.py` and `duckdb/test_gcs_auth.py`[^duckdb-gcs-test] import `from tests._support.storage import MockTokenServer, token_server as token_server`.
- **Shared upload and IAM doubles**: Extract `RecordingUpload`, `FailingUpload`, `RecordingNativeStore`, `FailingNativeStore`, and configurable `MockIamHandler` into `src/py/tests/_support/storage.py`, replacing repeated inline classes across `test_storage_arrow_and_streaming.py`[^storage-arrow-test], `test_signing.py`[^storage-signing-test], `test_multicloud_storage.py`, `test_storage_core_and_ranges.py`, and `test_storage_bulk_checksums_and_backends.py`. Leave genuinely single-use protocol test stubs local only if parameterization would obscure failure assertions.

## Test Matrix

| Suite | Observable Assertion |
|---|---|
| `test_gcs_token_refresh.py` & `duckdb/test_gcs_auth.py` | OAuth2, STS, OIDC, metadata, impersonation, and signBlob 401 retry flows pass against `MockTokenServer` |
| `test_storage_arrow_and_streaming.py`, `test_signing.py`, `test_multicloud_storage.py`, `test_storage_core_and_ranges.py`, `test_storage_bulk_checksums_and_backends.py` | Streaming uploads, multipart abort/failure handling, IAM signing, and range/bulk storage tests pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/_support/storage.py src/py/tests/unit/storage src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
uv run --no-sync pytest src/py/tests/unit/storage src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/_support/storage.py` exports `MockTokenServer`, `b64url_encode`, `make_mock_jwt`, `token_server`, and shared upload/native/IAM doubles.
- [ ] `src/py/tests/unit/storage/_doubles.py` is deleted with zero remaining references.
- [ ] All 7 migrated test modules pass under `pytest -n auto`.

[^storage-doubles]: `src/py/tests/unit/storage/_doubles.py`
[^storage-arrow-test]: `src/py/tests/unit/storage/test_storage_arrow_and_streaming.py`
[^storage-signing-test]: `src/py/tests/unit/storage/test_signing.py`
[^duckdb-gcs-test]: `src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py`
