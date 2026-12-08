---
type: Task
id: "ch03-data-plane:t09"
chapter_id: ch03-data-plane
title: "Dedupe object store put results and native typing"
description: "Compute the fallback etag inside _native_to_put_result, read ObjectMeta.etag directly, and type _native with the vertebra._storage stub classes."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/storage/_store.py::_BaseObjectStore"
  - "src/py/vertebra/storage/_files.py"
  - "src/py/vertebra/_storage.pyi::ObjectMeta"
  - "src/py/vertebra/_storage.pyi::SyncObjectStore"
files:
  - src/py/vertebra/storage/_store.py
  - src/py/vertebra/storage/_files.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
estimated_loc: 60
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 75ec31d0
last_reviewed_commit: null
verification_evidence: "PutResult fallback etag unified + typed _native handles, 0 fallback_etag hits, 392 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 75ec31d0
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: store
    resource: src/py/vertebra/storage/_store.py
    title: "Object store"
  - id: storage-stub
    resource: src/py/vertebra/_storage.pyi
    title: "Native storage stub"
tags:
  - storage
  - duplication
  - typing
---

# Dedupe object store put results and native typing

## Objective & Scope Boundary

Remove the repeated fallback etag expression from all 11 callers in `_store.py` and `_files.py` and type the native handle (scout findings 8 and 10)[^scout][^store]. Class: `equivalent`. Keep the `type(data) is bytes` fast paths in `SyncObjectStore.put` and `get`.

## Bounded Read Manifest

- `_BaseObjectStore._native_to_put_result` and its callers in `SyncObjectStore`, `AsyncObjectStore`, and `storage/_files.py`.
- `_BaseObjectStore.__init__`: `self._native: Any = None`.
- `_storage.pyi::ObjectMeta.etag` returns `str | None`[^storage-stub].

## Contracts & Edge Cases

- `_native_to_put_result(native_meta: ObjectMeta) -> PutResult` derives `f"{native_meta.size:016x}"` when `native_meta.etag` is empty. Delete the `fallback_etag` parameter and the etag argument at all 11 callers: 10 in `_store.py` and 1 in `_files.py`. Each passes either a local `fallback_etag` or an inline `f"{int(meta.size):016x}"`.
- Replace `getattr(native_meta, "etag", None)` with `native_meta.etag`.
- Annotate `self._native` as `SyncObjectStore | AsyncObjectStore | None` from `vertebra._storage`, imported under `TYPE_CHECKING`. `vertebra._storage` stays optional; keep `_ensure_native_module`.
- Keep the `target is None` check in `_BaseObjectStore.__init__`. It validates a public argument, so the scout's finding on it does not apply.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Put with backend etag | Native meta with etag | `PutResult.etag` is the backend etag. |
| Put without etag | Native meta, empty etag, size 10 | `PutResult.etag == "000000000000000a"`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -rc fallback_etag src/py/vertebra/storage` reports `0` for every file.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^store]: `src/py/vertebra/storage/_store.py` — Object store.
[^storage-stub]: `src/py/vertebra/_storage.pyi` — Native storage stub.
