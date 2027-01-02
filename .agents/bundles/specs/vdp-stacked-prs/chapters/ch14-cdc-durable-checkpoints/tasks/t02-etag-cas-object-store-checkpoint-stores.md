---
type: Task
id: "ch14:t02"
chapter_id: ch14-cdc-durable-checkpoints
title: "Add ETag-CAS SyncObjectStoreCheckpointStore and AsyncObjectStoreCheckpointStore"
description: "Implement SyncObjectStoreCheckpointStore and AsyncObjectStoreCheckpointStore in vertebra.db.driver.change_stream using SyncObjectStore and AsyncObjectStore conditional if_not_exists and if_match puts."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch14:t01"
read_set:
  - python/vertebra/db/driver/change_stream.py
  - python/vertebra/db/driver/__init__.py
  - python/vertebra/db/__init__.py
  - python/vertebra/storage/_sync.py
  - python/vertebra/storage/_async.py
  - python/vertebra/storage/config.py
  - crates/vertebra-storage/src/lib.rs
  - tests/unit/db/test_cdc.py
files:
  - python/vertebra/db/driver/change_stream.py
  - python/vertebra/db/driver/__init__.py
  - python/vertebra/db/__init__.py
tests:
  - tests/unit/db/test_cdc.py
estimated_loc: 280
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "b6340af54"
sources:
  - id: py-cdc-stream
    resource: repo:python/vertebra/db/driver/change_stream.py::_validate_cas_save
    title: "Shared CAS checkpoint validation helpers"
  - id: py-storage-sync
    resource: repo:python/vertebra/storage/_sync.py::SyncObjectStore
    title: "SyncObjectStore put(if_not_exists, if_match), head(), and get() methods"
  - id: py-storage-async
    resource: repo:python/vertebra/storage/_async.py::AsyncObjectStore
    title: "AsyncObjectStore put(if_not_exists, if_match), head(), and get() methods"
  - id: py-storage-config
    resource: repo:python/vertebra/storage/config.py::PutResult
    title: "PutResult and ObjectMeta etag fields returned from conditional puts and head"
  - id: rs-storage-errors
    resource: repo:crates/vertebra-storage/src/lib.rs::to_py_err
    title: "Native mapping of AlreadyExists to FileExistsError and Precondition to PreconditionError"
tags:
  - cdc
  - object-storage
  - cas
  - etag
  - checkpoints
---

# `ch14:t02` — ETag-CAS `SyncObjectStoreCheckpointStore` & `AsyncObjectStoreCheckpointStore`

## Objective & Scope Boundary

Add `SyncObjectStoreCheckpointStore` and `AsyncObjectStoreCheckpointStore` to [`python/vertebra/db/driver/change_stream.py`](../../../../../../../python/vertebra/db/driver/change_stream.py)[^py-cdc-stream] backed by `SyncObjectStore`[^py-storage-sync] and `AsyncObjectStore`[^py-storage-async] using conditional `if_not_exists=True` (`PutMode::Create`) and `if_match=etag` (`PutMode::Update`) writes, raising `CheckpointConflictError` (or custom `conflict_error_factory`) on concurrent writer races.

In scope:
- `SyncObjectStoreCheckpointStore[CheckpointT]` and `AsyncObjectStoreCheckpointStore[CheckpointT]` reusing the canonical deterministic JSON codec and `CheckpointConflictError` from `ch14:t01`.
- Lazy re-exports in `python/vertebra/db/driver/__init__.py` and `python/vertebra/db/__init__.py`.
- Unit tests in `tests/unit/db/test_cdc.py` against real `SyncObjectStore` and `AsyncObjectStore` (`memory://` and `LocalConfig`).

Out of scope:
- Changes to Rust `vertebra-storage` or `OracleChangeStream` wiring (`ch14:t03`).

## Bounded Read Manifest

- `python/vertebra/db/driver/change_stream.py` — `CheckpointConflictError`, `DurableCheckpoint`, and JSON payload codec from `ch14:t01`.
- `python/vertebra/storage/{_sync.py,_async.py,config.py}` — `put(..., if_not_exists, if_match)`, `head()`, `get()`, `PutResult.etag`, `ObjectMeta.etag`.
- `crates/vertebra-storage/src/lib.rs` — Exact Python exceptions (`FileExistsError` for `AlreadyExists`, `vertebra.typing.PreconditionError` for `Precondition`)[^rs-storage-errors].
- `tests/unit/db/test_cdc.py` — Existing CDC test fixtures.

## Contracts & Edge Cases

Reference shared contracts in [`spec.md`](../spec.md):

- **Store Constructors**:
  - `SyncObjectStoreCheckpointStore(store, *, prefix="cdc/checkpoints", checkpoint_type=None, key_extractor=None, check_monotonic=None, conflict_error_factory=None)`
  - `AsyncObjectStoreCheckpointStore(store, *, prefix="cdc/checkpoints", checkpoint_type=None, key_extractor=None, check_monotonic=None, conflict_error_factory=None)`
  - Import `SyncObjectStore` / `AsyncObjectStore` only under `TYPE_CHECKING` (use duck-typed structural protocols at runtime so `vertebra-core` never imports optional `vertebra.storage._native` eagerly).
- **Object Key Sanitization**:
  - Validate `stream_key` and `prefix`: reject empty keys, `\x00`, leading `/`, or `..` path segments with `ImproperConfigurationError` / `ValueError`.
  - Normalize key as `f"{prefix.strip('/')}/{stream_key}.json"` (or `f"{stream_key}.json"` when `prefix` is empty).
- **ETag Tracking & Conditional Writes**:
  - Maintain `_etags: dict[str, tuple[int, str]]` guarded by `threading.Lock`, storing `(version, etag)` per `stream_key`.
  - `load(self, stream_key: str, /) -> CheckpointT | None` (positional-only `stream_key` for protocol structural compatibility under `mypy --strict` and `pyright`): execute a bounded 3-retry `head(key) -> get(key) -> head(key)` ETag consistency verification loop (catching `FileNotFoundError` at any step -> return `None`):
    1. Call `meta_before = head(key)`, `payload = get(key)`, and `meta_after = head(key)`.
    2. When both `meta_before.etag` and `meta_after.etag` are non-empty and equal, decode canonical JSON `payload` into `checkpoint_type`, record `(loaded.version, meta_after.etag)`, and return `loaded`.
    3. When ETags differ across `head -> get -> head` (concurrent write in flight), retry up to 3 attempts total; if ETags keep mutating across all retries, fail closed with `CheckpointConflictError` so `load()` never pairs mismatched payload bytes with a stale or newer ETag.
    4. If a backend omits ETag on `head()`, decode and return `loaded` without recording a fabricated ETag (subsequent `save(expected=...)` fails closed with `CheckpointConflictError`).
  - `save(checkpoint, *, expected=None)`:
    - Validate local CAS preconditions (`version == 1` on create; matching key, `version == expected.version + 1`, `next_event_id >= expected.next_event_id`, `check_monotonic`).
    - **Create (`expected is None`)**: call `store.put(key, payload_bytes, content_type="application/json", if_not_exists=True)` (`PutMode::Create`). Catch `(FileExistsError, PreconditionError)` -> raise conflict. Record `(checkpoint.version, result.etag)` from `PutResult`[^py-storage-config] (falling back to `head(key).etag` if backend omitted ETag on `PutResult`).
    - **Update (`expected is not None`)**: look up tracked `(tracked_ver, etag)` for `stream_key`. If absent or `tracked_ver != expected.version` or `not etag`, fail closed with conflict (never perform an unconditional overwrite!). Call `store.put(key, payload_bytes, content_type="application/json", if_match=etag)` (`PutMode::Update`). Catch `(PreconditionError, FileExistsError)` -> raise conflict. Update tracked `(checkpoint.version, new_etag)`.
- **Corrupt Object Payload**: Invalid JSON or schema mismatch on `load()` raises `DataError` loudly.

## Test Matrix

In `tests/unit/db/test_cdc.py`:
- **Sync & Async `memory://` Lifecycle**: `load()` on absent key returns `None`; `save(v1, expected=None)` creates JSON object with `content_type="application/json"`; second `save(v1, expected=None)` fails with `CheckpointConflictError`; `save(v2, expected=v1)` succeeds using tracked ETag; `save(v2, expected=v1)` again fails with `CheckpointConflictError`.
- **Two-Writer Concurrent ETag Race**: Instantiate two independent `SyncObjectStoreCheckpointStore` (and `AsyncObjectStoreCheckpointStore`) instances over the SAME `SyncObjectStore("memory://")` / `AsyncObjectStore("memory://")` store; both load `v1`, then race to save `v2` via barrier / `asyncio.gather`; assert exactly 1 succeeds and the loser raises `CheckpointConflictError`, and the stored checkpoint equals the winner's `v2`.
- **Local Filesystem Backend (`LocalConfig`)**: Verify create, reload from a brand-new store instance (simulating process restart), ETag update, and stale-writer rejection on `file://<tmp_path>`.
- **Bounded `head -> get -> head` ETag Consistency Retries**: Using an instrumented store double whose ETag changes between pre-get and post-get `head(key)` calls, verify `load()` retries and succeeds when ETag stabilizes within 3 attempts and fails closed with `CheckpointConflictError` (without caching a mismatched ETag) when ETags keep mutating across all 3 retries.
- **Fail-Closed Missing ETag & Path Guards**: Verify calling `save(v2, expected=v1)` on a fresh store instance that has not loaded `v1` fails closed with `CheckpointConflictError`; verify `../escape` and empty keys raise `ValueError` / `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/db/driver/change_stream.py python/vertebra/db/driver/__init__.py python/vertebra/db/__init__.py tests/unit/db/test_cdc.py && uv run --no-sync mypy python/vertebra/db/driver/change_stream.py tests/unit/db/test_cdc.py && uv run --no-sync pyright python/vertebra/db/driver/change_stream.py && uv run --no-sync pytest tests/unit/db/test_cdc.py -k "object_store_checkpoint or sql_checkpoint" -q --tb=short
```

## Acceptance Criteria

1. `SyncObjectStoreCheckpointStore` and `AsyncObjectStoreCheckpointStore` enforce `if_not_exists=True` (`PutMode::Create`) and `if_match=etag` (`PutMode::Update`) on real `SyncObjectStore` and `AsyncObjectStore` backends.
2. Concurrent two-writer races produce exactly one winner and raise `CheckpointConflictError` on the losing writer without overwriting state.
3. `python/vertebra/db/driver/change_stream.py` keeps `vertebra.storage` strictly under `TYPE_CHECKING` and passes `tools/scripts/check_extras.py`.

[^py-cdc-stream]: `python/vertebra/db/driver/change_stream.py::_validate_cas_save` — Shared CAS checkpoint validation helpers.
[^py-storage-sync]: `python/vertebra/storage/_sync.py::SyncObjectStore` — `SyncObjectStore` `put(if_not_exists, if_match)`, `head()`, and `get()` methods.
[^py-storage-async]: `python/vertebra/storage/_async.py::AsyncObjectStore` — `AsyncObjectStore` `put(if_not_exists, if_match)`, `head()`, and `get()` methods.
[^py-storage-config]: `python/vertebra/storage/config.py::PutResult` — `PutResult` and `ObjectMeta` `etag` fields returned from conditional puts and `head`.
[^rs-storage-errors]: `crates/vertebra-storage/src/lib.rs::to_py_err` — Native mapping of `AlreadyExists` to `FileExistsError` and `Precondition` to `PreconditionError`.
