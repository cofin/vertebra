---
type: Task
id: "perf-headroom:ch03:t02"
chapter_id: ch03-storage-local-fastpath
title: Resolve the local root once and share it with derived stores
description: Drop the future-annotations import from the storage facade, then resolve the local root once at construction, share it with stores derived by to_async and to_sync, and check each key with os.path.realpath and a prefix test that reproduces the Python 3.12 symlink-loop error.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch03:t01"]
read_set:
  - src/py/vertebra/storage/_store.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/lib.rs
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
files:
  - src/py/vertebra/storage/_store.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
estimated_loc: 200
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: store-base
    resource: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore
    title: "Local root setup and per-key check"
  - id: sync-store
    resource: repo:src/py/vertebra/storage/_store.py::SyncObjectStore
    title: "SyncObjectStore.to_async"
  - id: async-store
    resource: repo:src/py/vertebra/storage/_store.py::AsyncObjectStore
    title: "AsyncObjectStore.to_sync"
  - id: engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Native local root canonicalised once in new"
  - id: py-sync-store
    resource: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore
    title: "Native to_async and to_sync clone the engine"
  - id: cpython-pathlib
    resource: https://github.com/python/cpython/blob/3.12/Lib/pathlib.py
    title: "CPython 3.12 Path.resolve check_eloop"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Measured 136.1 us to 47.6 us sync get"
  - id: ch01
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release environment and storage capture flags"
tags: [storage, performance, path-safety]
---

# ch03:t02 — Resolve the Local Root Once and Share It with Derived Stores

## Objective & Scope Boundary

A local store resolves its root once and checks each key with one `os.path.realpath` call and a string prefix test (R3.1). A store derived by `to_async` or `to_sync` takes the source store's root, as it already takes the source's native engine. Every ch03:t01 test keeps passing unchanged (R3.2).[^store-base] The research measured a 4 KiB sync `get` going from 136.1 us to 47.6 us.[^headroom]

Results differ from today only when the root link is re-pointed after the store opens. This task tests both directions of that difference; the chapter spec lists them under Contracts, Root re-pointed after open.

Out of scope: native code, `_normalize_key`, every caller of `_key`, and the `mkdir` and `realpath` a derived store's `__init__` runs before its root is replaced.

## Bounded Read Manifest

- `src/py/vertebra/storage/_store.py` — module constants near `_SHM_STAGING_DIR`, `_BaseObjectStore.__slots__`, `_BaseObjectStore.__init__` (the `if self._scheme in {"file", "local"}` block), `_BaseObjectStore._resolve_local`, `_BaseObjectStore._key`, `SyncObjectStore.to_async`, `AsyncObjectStore.to_sync`, and every annotation naming `SigningConfig`, `NativeObjectMeta`, `StorageBuffer`, or `AsyncObjectStore` before its definition.[^sync-store][^async-store]
- `src/rs/vertebra-storage/src/store/engine.rs` — `ObjectStoreEngine::new`, the `BackendConfig::Local` arm, which calls `LocalFileSystem::new_with_prefix` once.[^engine]
- `src/rs/vertebra-storage/src/lib.rs` — `PySyncObjectStore::to_async` and `PyAsyncObjectStore::to_sync`, which clone the engine.[^py-sync-store]
- ch01 spec — Release Benchmark Environment, Quiet-Host Rule, and Aggregation Rule.[^ch01]

## Symbol & Signature Contracts

Step 1, annotation rule, committed with this task but checked first:

- Delete `from __future__ import annotations` from `_store.py`.
- Quote each whole annotation that names a `TYPE_CHECKING`-only name or a class defined later, for example `signing: "SigningConfig | None" = None` and `def to_async(self) -> "AsyncObjectStore":`.
- The PEP 695 bound on `_BaseObjectStore[NativeStoreT: ...]` is evaluated lazily and stays unquoted. Annotations on attributes inside method bodies are never evaluated and stay unquoted.
- Run the Step 1 commands in Verification before Step 2.

Step 2, the change:

```python
_RESOLVE_RAISES_ON_SYMLINK_LOOP: Final[bool] = sys.version_info < (3, 13)
_WINERROR_CANT_RESOLVE_FILENAME: Final[int] = 1921
```

- Add `import errno` and `import sys`. Place both constants with the other `_`-prefixed module constants.
- `__slots__` gains `"_local_root_prefix"` after `"_local_root"`, keeping sorted order.
- `__init__` sets `self._local_root: str | None = None` (today `Path | None`) and `self._local_root_prefix = ""` where it sets `_local_root` today. Inside the local block, after the `mkdir` and `is_dir` checks: `root = os.path.realpath(root_path)`, `self._local_root = root`, `self._local_root_prefix = root.rstrip(os.sep) + os.sep`.
- `_resolve_local` is replaced by `_check_local_key(self, root: str, key: str) -> None`, implementing the chapter spec's Key check contract in its three-step order. In step 2 the loop test is `exc.errno == errno.ELOOP or getattr(exc, "winerror", 0) == _WINERROR_CANT_RESOLVE_FILENAME`, as in 3.12 `Path.resolve()`.[^cpython-pathlib] Its Google-style docstring names `RuntimeError` (Python 3.12 symlink loop) and `ValueError` under `Raises:`.
- `_key` reads `root = self._local_root` once and calls `self._check_local_key(root, key)` when `root is not None`. The `assert` goes.
- The `RuntimeError` is raised with `from exc`.
- `SyncObjectStore.to_async` binds the `AsyncObjectStore(...)` it builds today to `derived`, sets `derived._local_root = self._local_root` and `derived._local_root_prefix = self._local_root_prefix`, and returns `derived`. `AsyncObjectStore.to_sync` does the same with its `SyncObjectStore(...)`. Neither constructor changes.

## Edge Cases & Error Semantics

| Input | Result |
| --- | --- |
| Key with `..` | `_normalize_key` raises its existing `ValueError`; `_check_local_key` never runs |
| Absolute key | Normalised to a relative key under the root |
| Empty key (`""` or `"."`) | Resolves to the root; accepted |
| Symlink inside the root to outside, existing or dangling, created before or after the store opened | `ValueError("Path traversal outside storage root rejected: <key>")` |
| Symlink loop on 3.12 | `RuntimeError("Symlink loop from '<resolved path>'")`, before the containment check |
| `os.stat` on 3.12 raises an `OSError` carrying `winerror == 1921` (Windows) | Same `RuntimeError` as a loop |
| Symlink loop on 3.13+ | Accepted by Python; the native call raises its own `RuntimeError` |
| NUL byte in key | `ValueError` from `os.path.realpath`, `lstat: embedded null character in path` |
| Root that is a symlink | Resolved to its target at construction |
| Root link re-pointed after open; key escapes only through the new target | Accepted; written under the original root. Today: traversal `ValueError` |
| Root link re-pointed after open; key escapes through the original root | Traversal `ValueError`; nothing written. Today: accepted, and native writes outside the root |
| Store derived by `to_async` or `to_sync` after the root link moved | Checks keys against the source's root, the root of the shared native engine |
| Root `/` | Prefix is `/`; every absolute path is inside |
| `os.stat` on 3.12 fails with `ENOENT`, `ENOTDIR`, or `EACCES` | Ignored, as 3.12 `Path.resolve()` ignores it |

On 3.12 the loop check costs one `stat` per call. That is part of the measured result, not an extra.

## Public-Seam Test Blueprint

Add to `test_storage_core_and_ranges.py`, beside the ch03:t01 tests, before Step 2.

Common re-point setup, a helper in the test module: `<tmp>/real1`, `<tmp>/real2`, and `<tmp>/outside` are directories; `<tmp>/link` links to `<tmp>/real1`. To re-point, create `<tmp>/link.new` linking to `<tmp>/real2` and `os.replace` it onto `<tmp>/link`.

| Test | Setup | Assertion | Python |
| --- | --- | --- | --- |
| `test_local_store_accepts_a_key_under_the_original_root_after_the_root_link_moves` | `<tmp>/real2/esc` links to `<tmp>/outside`. Open a sync store on `<tmp>/link`, then re-point | `put("esc/x.bin", b"1")` succeeds and writes `<tmp>/real1/esc/x.bin`; `<tmp>/outside` stays empty | All |
| `test_local_store_rejects_a_key_that_escapes_through_the_original_root_after_the_root_link_moves` | `<tmp>/real1/esc` links to `<tmp>/outside`; `<tmp>/real2/esc` is a plain directory. Open a sync store on `<tmp>/link`, then re-point | `put("esc/x.bin", b"1")` raises `ValueError("Path traversal outside storage root rejected: esc/x.bin")`; `<tmp>/outside` and `<tmp>/real2/esc` stay empty | All |
| `test_derived_store_checks_keys_against_the_source_root` (anyio), parametrized `direction` in `["to_async", "to_sync"]` | Same layout as the previous row. Open the source (`SyncObjectStore` for `to_async`, `AsyncObjectStore` for `to_sync`) on `<tmp>/link`, re-point, then derive | `put("esc/x.bin", b"1")` on the derived store (awaited when async) raises the same traversal `ValueError`; `<tmp>/outside` and `<tmp>/real2/esc` stay empty | All |
| `test_local_store_reports_windows_unresolvable_link_as_symlink_loop_on_python_312` | `@pytest.mark.skipif(sys.version_info >= (3, 13), ...)`. A module-level `class _WinError1921(OSError)` with class attribute `winerror = 1921`. Open a store on an empty root; `monkeypatch.setattr(os, "stat", fake)` where `fake(path, *args, **kwargs)` raises `_WinError1921(0, "unresolvable", os.fspath(path))` when `os.fspath(path) == os.path.join(real_root, "w")` and otherwise returns the saved `os.stat(path, *args, **kwargs)`. The fake takes `*args, **kwargs` because 3.12 `Path.stat` calls `os.stat(path, follow_symlinks=...)` | `get("w")` raises `RuntimeError` whose text equals `f"Symlink loop from {os.path.join(real_root, 'w')!r}"` | 3.12 only |

Before Step 2, the first test raises the traversal `ValueError`, and the second and third write `<tmp>/outside/x.bin`. The fourth passes before and after Step 2, because 3.12 `Path.resolve()` makes the same check; it pins that parity. `os.path.realpath` uses `os.lstat`, so only the loop check reaches `fake`. A `class` attribute keeps Mypy and Ruff `B010` quiet, since typeshed declares `OSError.winerror` only on Windows.

All ch03:t01 tests run unchanged.

## Verification

Run every block from the worktree root.

Step 1, after removing the future import:

```bash
source .tmp/bench-env.sh
"$PYO3_PYTHON" -c "import vertebra.storage._store"
uv run --no-sync mypy src/py/vertebra/storage/_store.py
uv run --no-sync pytest src/py/tests/unit/storage -q --tb=short
```

Step 2, after the change:

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/storage/_store.py src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync mypy src/py/vertebra/storage/_store.py src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync pytest src/py/tests/unit/storage -q --tb=short
```

Benchmark, using the chapter spec's Measurement Protocol with `T=.tmp/bench/ch03-t02`. The only swapped artifact is `src/py/vertebra/storage/_store.py`; take the before copy with `git show HEAD:src/py/vertebra/storage/_store.py > "$T/before/_store.py"` before Step 1. Run the local capture only.

| Record | Cases |
| --- | --- |
| Deciding | `vertebra-storage-sync` `get_4kib` and `put_4kib` |
| Also recorded | `vertebra-storage-sync` `range_read_4kib`, `get_1mib`, `put_1mib`; `vertebra-storage-async` `get_4kib` and `put_4kib` |

Keep the change only if the median of each deciding case improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the five rounds. Otherwise revert Step 2, including the derived-store lines, and the four new tests; keep Step 1 and the ch03:t01 tests, and record the numbers.

## Acceptance Criteria

- `_store.py` has no `from __future__ import annotations`, and no `_resolve_local`.
- `to_async` and `to_sync` return stores whose `_local_root` and `_local_root_prefix` equal the source's.
- Every ch03:t01 test and the four new tests pass on 3.12; CI passes them on the 3.13+ legs, where the Windows test is skipped.
- The commit body holds the deciding and recorded medians, spreads, changes in median, and the keep decision, and names the closed traversal case.

## Notes & Discoveries

- None yet.

[^store-base]: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore — `__init__`, `_resolve_local`, and `_key`.
[^sync-store]: repo:src/py/vertebra/storage/_store.py::SyncObjectStore — `to_async` builds an `AsyncObjectStore` with `_native_instance=native.to_async()`.
[^async-store]: repo:src/py/vertebra/storage/_store.py::AsyncObjectStore — `to_sync` builds a `SyncObjectStore` with `_native_instance=native.to_sync()`.
[^engine]: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine — `new` canonicalises a local root through `LocalFileSystem::new_with_prefix`.
[^py-sync-store]: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore — `to_async` returns a `PyAsyncObjectStore` holding `self.engine.clone()`.
[^cpython-pathlib]: https://github.com/python/cpython/blob/3.12/Lib/pathlib.py — `Path.resolve` raises `RuntimeError` for `errno.ELOOP` or `winerror == 1921`.
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md — Tier 1 item 2.
[^ch01]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md — Release Benchmark Environment and Aggregation Rule.
