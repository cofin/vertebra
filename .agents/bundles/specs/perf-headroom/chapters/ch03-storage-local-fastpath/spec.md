---
type: Spec
parent_flow: perf-headroom
chapter_id: ch03-storage-local-fastpath
title: Local Storage Fast Path
description: Resolve the local storage root once per store and share it with derived stores, read file objects on the calling thread with the GIL released, build default-option put results in one native call, and remove an unreachable registry branch.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-bench-baseline]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Measured local storage gain and remaining native read cost"
  - id: ch01
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release benchmark environment, quiet-host rule, aggregation rule, and baseline note"
  - id: store-base
    resource: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore
    title: "Local root setup, key normalisation, and containment check"
  - id: sync-store
    resource: repo:src/py/vertebra/storage/_store.py::SyncObjectStore
    title: "Sync put, get, get_range, head, and to_async"
  - id: async-store
    resource: repo:src/py/vertebra/storage/_store.py::AsyncObjectStore
    title: "AsyncObjectStore.to_sync builds a derived store on the same native engine"
  - id: engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Engine construction, memory fast paths, and read futures"
  - id: py-sync-store
    resource: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore
    title: "Native sync store methods, to_async, and run_sync"
  - id: stub
    resource: repo:src/py/vertebra/_storage.pyi
    title: "Native storage stub"
  - id: storage-bench
    resource: repo:tools/benchmarks/adapters/storage.py::capture_storage_report
    title: "Storage adapter capture"
  - id: makefile
    resource: repo:Makefile
    title: "rs-test embedded-interpreter variables"
  - id: cpython-pathlib
    resource: https://github.com/python/cpython/blob/3.12/Lib/pathlib.py
    title: "CPython 3.12 Path.resolve maps ELOOP and winerror 1921 to RuntimeError"
  - id: os-util
    resource: https://docs.rs/crate/object_store/0.13.2/source/src/util.rs
    title: "object_store 0.13.2 maybe_spawn_blocking"
  - id: os-local
    resource: https://docs.rs/crate/object_store/0.13.2/source/src/local.rs
    title: "object_store 0.13.2 LocalFileSystem"
tags: [storage, performance, pyo3, path-safety]
---

# Local Storage Fast Path

<!-- truth: start -->
- A `file://` or `local://` store resolves its root with `os.path.realpath` once, at construction.[^store-base]
- A store derived by `to_async` or `to_sync` copies the source store's resolved root and shares its native engine.[^sync-store][^async-store]
- Each key is resolved with `os.path.realpath` and accepted when it equals the root or starts with the root plus `os.sep`.
- Native `LocalFileSystem::new_with_prefix` also canonicalises the root once, so Python checks keys against the root native writes under.[^os-local]
- Re-pointing the root link after open changes two results: a key escaping only through the new target is accepted and lands under the original root, and a key escaping through the original root is rejected.
- A `..` segment is rejected by `_normalize_key` before any path check, with unchanged text.
- On Python 3.12, a symlink loop raises `RuntimeError("Symlink loop from '<path>'")` for `errno.ELOOP` or Windows `winerror` 1921; on 3.13+ the key passes the Python check.[^cpython-pathlib]
- Sync `get`, `get_range`, and `head` on a `file` engine poll the engine's read future once inside `py.detach`, only when the thread has no Tokio runtime.[^py-sync-store]
- A first poll that returns `Poll::Pending` drops the future and runs the current `run_sync` path.
- Puts and the checksum-verifying `get` keep their current native path.
- A sync default-option `put` builds its `PutResult` from one native call, `SyncObjectStore._put_fields`; the native `put` keeps its signature and stub entry.[^stub]
- The metadata-registry branch inside `try_put_memory_sync` is removed, because it can never run.[^engine]
- Every build, test, and capture runs after `source .tmp/bench-env.sh`, in ch01's release environment.[^ch01]
- Every speed change keeps only a gain above run-to-run spread.
<!-- truth: end -->

## 1. Specification, Context & Provenance

A 4 KiB sync `get` on a local store takes 136.1 us today. With the root resolved once and a `realpath` prefix check it takes 47.6 us, and a `put` drops from 109.7 us to 55.9 us.[^headroom] The native read alone is 17.8 us.[^headroom]

`_BaseObjectStore._key` calls `_resolve_local` on every operation of a local store. `_resolve_local` builds two `Path` objects and calls `Path.resolve()` on the key and on the root each time.[^store-base]

`SyncObjectStore.to_async` and `AsyncObjectStore.to_sync` build the derived store through its full `__init__`, which computes the root again from the source target, and hand it the source's native engine through `_native_instance`.[^sync-store][^async-store] The native engine fixed its root when it was built.[^engine]

Native sync reads on `file` engines go through `run_sync`, which enters the storage runtime. Inside a runtime, `object_store` runs file work through `spawn_blocking`, once to open and once to read.[^os-util][^os-local] Outside a runtime, `maybe_spawn_blocking` runs the same closure inline.[^os-util]

`SyncObjectStore.put` turns a native `ObjectMeta` into a `PutResult` with a second native call, `ObjectMeta.fields()`.[^sync-store]

### Verified Path Behaviour

These results come from running `Path.resolve()` and the replacement check side by side on CPython 3.12.16, 3.13.12, 3.14.4, 3.15.2, 3.14.3t, and 3.15.2t. Every per-key case gives the same result under both checks; they differ only when the root link is re-pointed after the store opens.

| Key shape | 3.12 | 3.13 and later, including free-threaded |
| --- | --- | --- |
| Regular file, internal symlink, missing nested path | Accepted | Accepted |
| Symlink inside the root to an outside directory, existing or dangling | `ValueError: Path traversal outside storage root rejected: <key>` | Same |
| Symlink loop inside the root, at the end or mid-path | `RuntimeError: Symlink loop from '<resolved path>'` | Accepted; the native read raises `RuntimeError` naming "symbolic links" |
| Symlink loop reached through an escaping symlink | `RuntimeError`, raised before the containment check | `ValueError` traversal text |
| Key with a NUL byte | `ValueError: lstat: embedded null character in path` | Same |
| Root that is itself a symlink | Keys resolve under its target | Same |

`Path.resolve()` raises nothing for a loop on 3.13+: non-strict `resolve()` returns the looping path unchanged there. On Windows, 3.12 `Path.resolve()` also turns an `OSError` with `winerror == 1921` into the same `RuntimeError`.[^cpython-pathlib]

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement | Size | Tasks |
| --- | --- | --- | --- |
| R3.1 | The local storage root is resolved once per store, and a store derived by `to_async` or `to_sync` shares it; containment uses `os.path.realpath` and a prefix check. Results differ from today only when the root link is re-pointed after the store opens: keys are then checked against the root the native engine uses, which closes a case where a write could land outside it. | M | ch03:t02 |
| R3.2 | A key that escapes the root through `..` or a symlink raises the same `ValueError` text; a symlink loop raises what it raises today on each supported Python. | | ch03:t01, ch03:t02 |
| R3.3 | Sync `file://` `get`, `get_range`, and `head` run on the calling thread with the GIL released, and fall back to the current path when the read is not immediately ready. | E | ch03:t03, ch03:t05 |
| R3.4 | A `memory://` `put` builds its result in one native call through a new private method; the existing native `put` is unchanged. | E | ch03:t06 |
| R3.5 | The unreachable metadata-registry branch in the in-memory put path is removed. | | ch03:t04 |

### Contracts

**Local root.** `_BaseObjectStore.__init__` keeps its `mkdir` and `is_dir` checks. It then stores `_local_root: str | None`, the `os.path.realpath` of the root, and `_local_root_prefix: str`, that value with one trailing `os.sep`. Non-local stores hold `None` and `""`.

**Derived stores.** `SyncObjectStore.to_async` and `AsyncObjectStore.to_sync` build the derived store as today, then set its `_local_root` and `_local_root_prefix` to the source store's values before returning it. The derived store and the source store check keys against the same root, which is the root of the native engine they share.

**Key check.** `_BaseObjectStore._check_local_key(root, key)` replaces `_resolve_local` and returns `None`. Its order is fixed:

1. `resolved = os.path.realpath(os.path.join(root, key))`. `_normalize_key` never returns a key with a leading `/`, so the join keeps the root.
2. Only when the module constant `_RESOLVE_RAISES_ON_SYMLINK_LOOP` is true (`sys.version_info < (3, 13)`): `os.stat(resolved)`. An `OSError` whose `errno` is `errno.ELOOP`, or whose `getattr(exc, "winerror", 0)` equals the module constant `_WINERROR_CANT_RESOLVE_FILENAME` (`1921`), raises `RuntimeError(f"Symlink loop from {exc.filename!r}")`; every other `OSError` is ignored. This reproduces 3.12 `Path.resolve()`.[^cpython-pathlib]
3. When `resolved != root` and `resolved` does not start with `_local_root_prefix`, raise `ValueError(f"Path traversal outside storage root rejected: {key}")`.

**Root re-pointed after open.** This is the only case where results differ from today. Python keeps the root it resolved at open, which is the root the native engine writes under. The two directions, each with a test in ch03:t02:

| Case | Today | After ch03:t02 | Test |
| --- | --- | --- | --- |
| A key escapes only through the new target of the root link | Python rejects it with the traversal `ValueError` | Accepted; the write lands under the original root, so nothing leaves it | `test_local_store_accepts_a_key_under_the_original_root_after_the_root_link_moves` |
| A key escapes through the original root, and the new target holds a plain directory at that name | Python accepts it, and native writes through the original root's link to a directory outside the root | Python rejects it with the traversal `ValueError`; nothing is written outside the root | `test_local_store_rejects_a_key_that_escapes_through_the_original_root_after_the_root_link_moves` |

A derived store made after the link moves behaves the same way, tested by `test_derived_store_checks_keys_against_the_source_root`.

**Local reads.** `ObjectStoreEngine` gains `try_get_local_sync`, `try_get_range_local_sync`, and `try_head_local_sync`. Each returns `None` unless the scheme is `file` and `tokio::runtime::Handle::try_current()` is an error. Otherwise it polls `self.get`, `self.get_range`, or `self.head` once through a private `poll_ready_once` helper.

"Not immediately ready" means that single `Future::poll` with `std::task::Waker::noop()` returns `Poll::Pending`. The helper then drops the future and returns `None`, and the caller runs `run_sync` with a fresh future.

**Put fields.** `PySyncObjectStore` gains a method exposed to Python as `_put_fields(path, data)`. It runs today's default-option put and returns the same 10-tuple, in the same order, that `ObjectMeta.fields()` returns. The stub lists it on `SyncObjectStore`.

### Environment

Every build, test, and capture in this chapter runs in ch01's Release Benchmark Environment.[^ch01] Each command block starts from the worktree root with `source .tmp/bench-env.sh`, and takes the interpreter from `$PYO3_PYTHON`, never from `.venv`. `make dev`, `make dev-ext`, and `make install` are never used.

After a Rust edit, rebuild `_storage` with exactly this block:

```bash
source .tmp/bench-env.sh
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-storage/Cargo.toml
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

`vertebra-storage` links Python through PyO3, so cargo commands run in a subshell that first exports the embedded-interpreter variables `Makefile::rs-test` sets, computed from `$PYO3_PYTHON`:[^makefile]

```bash
(
  export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && <cargo commands joined with &&>
)
```

Worksheets write this subshell out in full wherever they run cargo.

### Measurement Protocol

Every capture runs in the Environment above, under ch01's Quiet-Host Rule.[^ch01] Captures use ch01's storage flags exactly.[^storage-bench] Add `--head` from ch03:t03 onward.

```bash
"$PYO3_PYTHON" -m tools.benchmarks.adapters.storage capture --backend local --root "$PWD/.tmp/bench/storage-root" --iterations 500 --warmup 50 --output "$T/$side-r$r-local.json"
"$PYO3_PYTHON" -m tools.benchmarks.adapters.storage capture --backend memory --iterations 500 --warmup 50 --output "$T/$side-r$r-memory.json"
```

Before and after runs interleave by swapping the changed files between captures:

1. Run `source .tmp/bench-env.sh`, then set `T=.tmp/bench/ch03-<task>` and `SO=$("$PYO3_PYTHON" -c "import vertebra._storage as m; print(m.__file__)")`.
2. Before editing, copy each artifact the task changes into `$T/before/`: `$SO` for native tasks, and `git show HEAD:<path>` output for each changed Python file.
3. After the change and its release build, copy the same artifacts into `$T/after/`.
4. For `r` in 1 to 5, and `side` in `before` then `after`: copy `$T/$side/*` back to their paths and run the task's captures.
5. Finish with the `after` artifacts in place.

Read medians with `jq -r '.cases[] | select(.driver | startswith("vertebra-storage")) | [.driver, .case, .median_ms] | @tsv' <file>`. Aggregate with ch01's Aggregation Rule: median, min, max, and spread over the five rounds.[^ch01]

A change stays only if the median improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the repetitions. A guard case fails when its median worsens by more than that spread. Otherwise the task reverts the change, keeps its benchmark and the tests that still apply, and records the result.

The commit body lists, per deciding case: before median, after median, both spreads, the change in median, and the keep or revert decision.

### Symbols Touched in `lib.rs`

ch05 later edits async call sites in `src/rs/vertebra-storage/src/lib.rs`. This chapter touches only these symbols there: `PySyncObjectStore::get`, `PySyncObjectStore::get_range`, `PySyncObjectStore::head`, and a new `PySyncObjectStore` method exposed as `_put_fields` with its tuple alias. It does not touch `spawn_rust_task`, `spawn_async`, `run_sync`, `to_async`, `to_sync`, or any `PyAsyncObjectStore` method.

### Non-Goals / Out-of-Scope

- Calling-thread puts, deletes, copies, or renames on `file://`; a write that returned `Pending` could already have run part of its work.
- A fast path for the checksum-verifying `get`, `get_buffer`, `get_stream`, `get_file`, or `exists`.
- Any change to `AsyncObjectStore` reads or puts beyond the shared key check and the derived-store root.
- Skipping the root `mkdir` and `realpath` a derived store's `__init__` still runs before its root is replaced.
- One Tokio runtime for `_storage` (root Non-Goal).
- `PutResult` construction cost and the per-put `chrono::Utc::now()` call.
- The database-driver candidates in the same research lead; ch02 and ch05 own them.

### Failure Modes / Invariants

- A symlink created inside the root after the store opened, pointing outside, still raises the traversal `ValueError`, because every key is resolved on every call.
- A root link re-pointed while a store is open is followed by neither Python nor native, and a store derived afterwards keeps the source's root. Both directions of that one difference are in Contracts, Root re-pointed after open.
- A file read whose first poll returns `Pending` runs again on the current path; a write is never retried.
- The fast read path never runs on a thread inside a Tokio runtime, so `object_store` never spawns blocking work that the fast path would abandon.
- Error types and messages from fast reads match the current path, because both await the same engine future and map errors through `to_py_err`.
- The fast read path holds no GIL during file I/O.
- No command builds into or tests against the shared `.venv`; every rebuild block ends with the `sha256sum -c` check.

## 3. Documentation & OKF Knowledge Plan

| File | Change | Task |
| --- | --- | --- |
| `knowledge/domains/data/database-driver-limitations.md` | The `file://` sync get and `memory://` sync put rows carry this chapter's per-call latencies, status, and remaining cause. ch02:t10 edits this file first; ch03:t07 rebases on its text. | ch03:t07 |
| `knowledge/domains/storage/object-storage-limitations.md` | Truth bullets for the cached and shared root, the traversal fix for a re-pointed root link, the symlink-loop behaviour per Python version, the calling-thread read path, and the one-call put result. | ch03:t07 |

No user guide changes, because no public signature changes.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R3.1 | ch03:t02, ch03:t07 |
| R3.2 | ch03:t01, ch03:t02 |
| R3.3 | ch03:t03, ch03:t05, ch03:t07 |
| R3.4 | ch03:t06, ch03:t07 |
| R3.5 | ch03:t04 |

## 5. Implementation Plan

- [ ] **ch03:t01** — Pin local key containment behaviour. ([t01-pin-local-key-behaviour.md](tasks/t01-pin-local-key-behaviour.md))
- [ ] **ch03:t02** — Resolve the local root once and share it with derived stores. ([t02-cached-local-root.md](tasks/t02-cached-local-root.md))
- [ ] **ch03:t03** — Add an opt-in storage `head` benchmark case. ([t03-storage-head-bench.md](tasks/t03-storage-head-bench.md))
- [ ] **ch03:t04** — Remove the unreachable registry branch. ([t04-remove-memory-put-registry-branch.md](tasks/t04-remove-memory-put-registry-branch.md))
- [ ] **ch03:t05** — Read local files on the calling thread. ([t05-local-sync-reads.md](tasks/t05-local-sync-reads.md))
- [ ] **ch03:t06** — Build default put results in one native call. ([t06-one-call-put-result.md](tasks/t06-one-call-put-result.md))
- [ ] **ch03:t07** — Record the storage numbers and behaviour in knowledge. ([t07-storage-knowledge-rows.md](tasks/t07-storage-knowledge-rows.md))

t01, t03, and t04 share no file. t02 follows t01, t03 follows t02 so its numbers describe the code t05 starts from, and t05 to t07 run in order.

Chapter check, after the `_storage` rebuild block in Environment:

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/storage src/py/vertebra/_storage.pyi tools/benchmarks/adapters/storage.py src/py/tests/unit/storage src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
uv run --no-sync mypy src/py/vertebra/storage/_store.py tools/benchmarks/adapters/storage.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_arrow_and_streaming.py src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
(
  export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo clippy -q -p vertebra-storage --all-targets -- -D warnings && cargo test -q -p vertebra-storage --lib store::engine
)
uv run --no-sync pytest src/py/tests/unit/storage src/py/tests/unit/tools/test_adapter_benchmarks_storage.py -q --tb=short
"$PYO3_PYTHON" -m mypy.stubtest vertebra._storage
```

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- The chapter starts after ch02 lands on the stack and ch01 has built `.tmp/venv-bench` and written its baseline note.
- Symlink-loop tests have a 3.12 branch and a 3.13+ branch; local runs cover 3.12 in ch01's environment, and the CI Python matrix covers 3.13 through 3.15t. The Windows `winerror` branch is covered on 3.12 by an `OSError` subclass that carries `winerror`.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md — item 2 of Tier 1 and the note below it.
[^ch01]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md — Release Benchmark Environment, Quiet-Host Rule, Baseline Command Set, and Aggregation Rule.
[^store-base]: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore — `__init__`, `_resolve_local`, `_normalize_key`, and `_key`.
[^sync-store]: repo:src/py/vertebra/storage/_store.py::SyncObjectStore — `to_async`, `put`, `get`, `get_range`, `head`, and `_native_to_put_result`.
[^async-store]: repo:src/py/vertebra/storage/_store.py::AsyncObjectStore — `to_sync` passes `_native_instance=native.to_sync()`.
[^engine]: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine — `new`, `with_store`, `try_put_memory_sync`, `get`, `get_range`, and `head`.
[^py-sync-store]: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore — `put`, `get`, `get_range`, `head`, `to_async`, and `run_sync`.
[^stub]: repo:src/py/vertebra/_storage.pyi — `SyncObjectStore` and `ObjectMeta.fields`.
[^storage-bench]: repo:tools/benchmarks/adapters/storage.py::capture_storage_report — sync and async `put`, `get`, and `range_read` cases.
[^makefile]: repo:Makefile — `rs-test` exports `PYTHONHOME`, `PYTHONPATH`, and `LD_LIBRARY_PATH` from `PYO3_PYTHON`.
[^cpython-pathlib]: https://github.com/python/cpython/blob/3.12/Lib/pathlib.py — `Path.resolve` `check_eloop` tests `errno.ELOOP` and `_WINERROR_CANT_RESOLVE_FILENAME`.
[^os-util]: https://docs.rs/crate/object_store/0.13.2/source/src/util.rs — `maybe_spawn_blocking` runs inline when `Handle::try_current()` fails.
[^os-local]: https://docs.rs/crate/object_store/0.13.2/source/src/local.rs — `new_with_prefix` canonicalises the root; `get_opts` and `get_ranges` use `maybe_spawn_blocking`.
