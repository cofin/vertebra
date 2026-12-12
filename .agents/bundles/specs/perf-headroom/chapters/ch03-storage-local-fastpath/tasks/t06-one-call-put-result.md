---
type: Task
id: "perf-headroom:ch03:t06"
chapter_id: ch03-storage-local-fastpath
title: Build default put results in one native call
description: Add a private native _put_fields method that runs today's default-option put and returns the ObjectMeta field tuple, and use it from SyncObjectStore.put so a default put crosses the native boundary once.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch03:t02", "perf-headroom:ch03:t05"]
read_set:
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/vertebra/_storage.pyi
  - src/py/vertebra/storage/_store.py
  - src/py/vertebra/storage/_config.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
files:
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/vertebra/_storage.pyi
  - src/py/vertebra/storage/_store.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
estimated_loc: 100
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-sync-store
    resource: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore
    title: "Native sync put and its memory fast path"
  - id: py-object-meta
    resource: repo:src/rs/vertebra-storage/src/lib.rs::PyObjectMeta
    title: "ObjectMeta.fields tuple order"
  - id: sync-store
    resource: repo:src/py/vertebra/storage/_store.py::SyncObjectStore
    title: "SyncObjectStore.put and _native_to_put_result"
  - id: stub
    resource: repo:src/py/vertebra/_storage.pyi
    title: "Native storage stub"
  - id: recording-native
    resource: repo:src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
    title: "_RecordingNative double used by the zero-copy put test"
tags: [storage, performance, pyo3]
---

# ch03:t06 — Build Default Put Results in One Native Call

## Objective & Scope Boundary

A sync `put` with default options gets its result fields from one native call, so it skips the `ObjectMeta` pyclass allocation and the `fields()` call (R3.4).[^sync-store][^py-object-meta] The native `put` keeps its signature, return type, and stub entry.[^stub]

Out of scope: puts with any option set, `AsyncObjectStore.put`, `put_file`, multipart, and `PutResult` construction.

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/lib.rs` — `PyObjectMeta` and its `fields`, `PySyncObjectStore::put`, `extract_buffer_bytes`, and `run_sync`.[^py-sync-store]
- `src/py/vertebra/_storage.pyi` — `ObjectMeta.fields` and `SyncObjectStore.put`.
- `src/py/vertebra/storage/_store.py` — `SyncObjectStore.put` (the all-defaults branch) and `_BaseObjectStore._native_to_put_result`.
- `src/py/vertebra/storage/_config.py` — `PutResult`, a frozen keyword-only struct.
- `src/py/tests/unit/storage/test_storage_arrow_and_streaming.py` — `_RecordingNative`, `_recording_store`, and `test_put_forwards_buffers_without_memoryview_wrapping`.[^recording-native]

## Contracts & Edge Cases

- In `lib.rs`, add `type MetaFields = (String, u64, String, Option<String>, Option<String>, Option<String>, HashMap<String, String>, Option<String>, Option<String>, Option<String>);` beside `PyObjectMeta`, and `fn meta_fields(meta: StoredObjectMeta) -> MetaFields`, moving each field in `fields()` order.
- Add to `PySyncObjectStore`, with `#[pyo3(name = "_put_fields")]` on a Rust method named `put_default_fields(&self, py, path: &str, data: &Bound<'_, PyAny>) -> PyResult<MetaFields>`. It extracts the payload with `extract_buffer_bytes` and tries `self.engine.try_put_memory_sync(path, payload.clone())`. On `None` it runs `run_sync(py, self.engine.put_opts(path, payload, PutConditionalOptions::default()))`, then returns `meta_fields` of the result.
- Errors map through `to_py_err` exactly as in `put`.
- Stub: add `def _put_fields(self, path: str, data: Buffer | bytes) -> tuple[str, int, str, str | None, str | None, str | None, dict[str, str], str | None, str | None, str | None]: ...` to `SyncObjectStore`, right after `put`.
- `_store.py`: add `type _MetaFields = tuple[...]` with the same ten types, beside the other private module constants. Add `@staticmethod _put_result_from_fields(fields: _MetaFields) -> PutResult` holding today's keyword construction, including `etag or f"{size:016x}"`. `_native_to_put_result` returns `cls._put_result_from_fields(native_meta.fields())`.
- `SyncObjectStore.put`, all-defaults branch: `return self._put_result_from_fields(native._put_fields(key, payload))`. The options branch keeps `native.put(...)`.
- `_RecordingNative` gains `_put_fields(self, key: str, data: Any) -> Any`, which appends `data` to `self.payloads` and forwards to the wrapped native. The zero-copy test then keeps its indices.
- `_store.py` already dropped `from __future__ import annotations` in ch03:t02; neither test file has it.

## Test Matrix

| Test | Assertion | Python |
| --- | --- | --- |
| `test_default_put_result_fields_match_stored_object` (new, `test_storage_core_and_ranges.py`), parametrized over `memory` and a `LocalConfig(root=tmp_path)` store | `put("k.bin", b"abc")` returns exactly a `PutResult` with `path == "k.bin"`, `size == 3`, an ISO 8601 `last_modified` that `datetime.fromisoformat` parses, `etag == head("k.bin").etag`, `version is None`, `content_type is None`, `attributes == {}`, and `sha256`, `crc32c`, `md5` all `None` | All |
| `test_put_forwards_buffers_without_memoryview_wrapping` | Passes with the updated `_RecordingNative` | All |
| Existing storage suites | Pass unchanged | All |

The new test passes before and after the change. Write it first.

## Verification

Run from the worktree root. Rebuild `_storage` in ch01's environment, then run the checks; cargo runs in a subshell with the embedded-interpreter variables (chapter spec, Environment). Without this environment the tests would call `_put_fields` on the shared environment's older `_storage` and fail with `AttributeError`.

```bash
source .tmp/bench-env.sh
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-storage/Cargo.toml
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

```bash
source .tmp/bench-env.sh
(
  export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo fmt -p vertebra-storage -- --check && cargo clippy -q -p vertebra-storage --all-targets -- -D warnings
)
uv run --no-sync ruff check src/py/vertebra/storage/_store.py src/py/vertebra/_storage.pyi src/py/tests/unit/storage
uv run --no-sync mypy src/py/vertebra/storage/_store.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
uv run --no-sync pytest src/py/tests/unit/storage -q --tb=short
"$PYO3_PYTHON" -m mypy.stubtest vertebra._storage
```

Benchmark, using the chapter spec's Measurement Protocol with `T=.tmp/bench/ch03-t06`. Swap both `$SO` and `src/py/vertebra/storage/_store.py` together. Run the memory and the local captures.

| Record | Cases |
| --- | --- |
| Deciding | memory `vertebra-storage-sync` `put_4kib` |
| Regression guard | local `vertebra-storage-sync` `put_4kib` and `put_1mib` |

Keep the change only if the median of the deciding case improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the five rounds, and no guard case's median worsens by more than its spread. Otherwise revert the native method, the stub entry, the `_store.py` change, and the `_RecordingNative` method. Keep the new test, rerun the `_storage` rebuild block, and record the numbers.

## Acceptance Criteria

- `SyncObjectStore.put` with default options makes one native call; the options branch is unchanged.
- The native `put` and its stub entry are unchanged, and `mypy.stubtest vertebra._storage` passes.
- The commit body holds the deciding and guard medians, spreads, changes in median, and the keep decision.

[^py-sync-store]: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore — `put`, `extract_buffer_bytes`, and `run_sync`.
[^py-object-meta]: repo:src/rs/vertebra-storage/src/lib.rs::PyObjectMeta — `fields` returns ten values in declaration order.
[^sync-store]: repo:src/py/vertebra/storage/_store.py::SyncObjectStore — `put` and `_native_to_put_result`.
[^stub]: repo:src/py/vertebra/_storage.pyi — `SyncObjectStore.put` and `ObjectMeta.fields`.
[^recording-native]: repo:src/py/tests/unit/storage/test_storage_arrow_and_streaming.py — `_RecordingNative` records payloads passed to native `put`.
