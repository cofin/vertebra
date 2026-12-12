---
type: Spec
parent_flow: perf-headroom
chapter_id: ch07-bridge-submit-path
title: Bridge Submit Path
description: Remove the unconditional condition-variable wake, the exception-building type probes on Python 3.12, the small-tier activity bit, the constant JSON header copies, large bytes body copies, a second path decode, and the unused header cache on the worker response path.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-bench-baseline]
planning_quality: standard
planning_degraded_reason: null
replan_trigger: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
    title: "Worker response submit, SHM response lock, and bridge copies"
  - id: finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
    title: "Native return finalization and type-level capability probes"
  - id: request
    resource: repo:src/rs/vertebra-py/src/request.rs::Request
    title: "Request proxy, headers getter, and path getter"
  - id: headers
    resource: repo:src/rs/vertebra-py/src/headers.rs::wire_str
    title: "ASCII fast path for wire strings"
  - id: ring-pair
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet
    title: "Tiered response rings and the active-tier bitmask"
  - id: channel
    resource: repo:src/rs/vertebra-core/src/channel.rs
    title: "SPSC publish_write ordering"
  - id: shm-it
    resource: repo:src/rs/vertebra-core/tests/it/shm.rs
    title: "Tiered ring integration tests"
  - id: shm-bench
    resource: repo:src/rs/vertebra-core/benches/shm_transport.rs
    title: "Shared-memory transport Criterion groups"
  - id: storage-from-owner
    resource: repo:src/rs/vertebra-storage/src/lib.rs
    title: "Existing Bytes::from_owner over PyBackedBytes"
  - id: pyo3-compat
    resource: https://github.com/PyO3/pyo3/blob/v0.30.1/pyo3-ffi/src/compat/py_3_13.rs
    title: "pyo3-ffi 0.30.1 PyObject_HasAttrWithError emulation before 3.13"
  - id: cpython-object
    resource: https://github.com/python/cpython/blob/3.12/Include/cpython/object.h
    title: "CPython 3.12 exported _PyObject_LookupAttr and _PyType_Lookup"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Ranked non-breaking speed-ups with evidence levels"
  - id: ring-doc
    resource: repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
    title: "Ring buffer knowledge chapter"
  - id: ffi-doc
    resource: repo:.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: "FFI and GIL discipline knowledge chapter"
  - id: bench-doc
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark knowledge chapter and its micro-benchmark case count"
tags: [performance, pyo3, shared-memory, worker-bridge, zero-copy]
---

# Bridge Submit Path

<!-- truth: start -->
- A shared-memory response submit wakes the response-lock condition variable only when a thread waits on it.[^py-transport]
- On Python 3.12, a type-level probe miss for `to_fastpath_tuple` or `iter_tasks` builds no `AttributeError`.[^finalize][^pyo3-compat]
- The 3.12 probe calls CPython's exported `_PyObject_LookupAttr`; `_PyType_Lookup` with a metatype guard is the fallback design.[^cpython-object]
- Python 3.13 and later keep calling `hasattr` for those probes, unchanged.
- The small response tier carries no activity bit; the medium, large, and xlarge bits behave as today.[^ring-pair]
- Ring layout, frame bytes, and delivery order do not change.
- The JSON, 500, and 413 header constants are `static` items, so each has one address.
- The constant JSON content-type header reaches the server as a static `Bytes` and is never heap-copied.
- `FlushedProtocolResponse` is built through one constructor; its `headers_raw` is `Cow<'static, [u8]>`.
- Immutable `bytes` bodies of 64 KiB or more cross the embedded bridge without a copy; other buffers and smaller bodies are copied as today.[^storage-from-owner]
- `Request.path` builds ASCII paths without a second UTF-8 decode and keeps the empty-string fallback.[^request][^headers]
- `Request` no longer holds a `cached_headers` field; `request.headers` returns a fresh view on every access, as today.
- An estimated change stays only if its benchmark median improves by more than the spread; otherwise its task reverts it and keeps the benchmark.[^headroom]
<!-- truth: end -->

## 1. Specification, Context & Provenance

The worker hands each response to the server through `vertebra-py`. In shared-memory mode it writes into a tiered ring under a process-wide lock; in embedded mode it builds `Bytes` for the in-process bridge.[^py-transport] The research note ranks the items here as tier 3: tens to hundreds of nanoseconds per response each.[^headroom]

Verified at `plan_commit`:

| Lead | Finding |
| --- | --- |
| Condition-variable wake | `ShmResponseGuard::drop` calls `notify_one` on every release while holding the mutex. Rust's futex `Condvar::notify_one` always makes a `futex` wake call, so today's code makes one per submit. |
| Type probes | Three call sites in `try_submit_native_special_checked` probe two names on the type. pyo3-ffi 0.30.1 emulates the probe with `PyObject_GetAttr` and `PyErr_Clear` before 3.13.[^pyo3-compat] pyo3-ffi declares neither `_PyObject_LookupAttr` nor `_PyType_Lookup`; CPython 3.12.16 declares both with `PyAPI_FUNC` in `cpython/object.h` and exports both from `libpython3.12.so`.[^cpython-object] |
| Small-tier bit | Every reader in `TieredRingSet` skips the bit test for the small tier; the bit is read only to decide whether to clear it.[^ring-pair] |
| JSON header | `submit_batch_raw` and `submit_raw_inner` copy the 31-byte header on the embedded path. `prepare_native_flushed_response` copies it with `to_vec()` in both topologies. |
| Flushed construction | `FlushedProtocolResponse` is built with struct literals in `asgi/finalize.rs`, `asgi/protocol.rs`, `rsgi/http.rs`, and `wsgi/runner.rs`; `wsgi/pool.rs` and `transport.rs` read `headers_raw.as_slice()`. |
| Body copies | `submit_batch_raw`, `submit_raw_inner`, and `submit_batch_flushed` copy every body into `Bytes` on the embedded path. |
| Path decode | `BatchSnapshot::path` validates UTF-8, then `PyString::new` decodes it again. |
| Header cache | `cached_headers` is a private Rust field; the getter clones it into a new Python object on every access. |
| Knowledge text | The ring chapter says `try_send_with` runs its `SeqCst` increment only when a receiver waits; `publish_write` runs it always and gates only the wake.[^channel][^ring-doc] |

`vertebra-py` has no Criterion benchmarks. Each task names one of four measurements: `make bench-run` scenarios, a `tools/benchmarks/micro.py` case, the `vertebra-core` `shm_transport` Criterion groups,[^shm-bench] or a per-request count of empty `futex` wakes under `strace`.

### Environment

Every command in this chapter runs from the worktree root inside the release environment that ch01 defines under "Release Benchmark Environment". The worktree's `.venv` links to the shared environment; no command builds into it or tests against it, and the interpreter is always `$PYO3_PYTHON`. `make dev`, `make dev-ext`, `make build`, and `make install` are never used.

The **vertebra-py test environment** is these lines, run once at the top of any block that runs a cargo command on `vertebra-py`, before its first cargo command:

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
```

`PYO3_PYTHON` keeps the value `bench-env.sh` exports, so `vertebra-py/build.rs` (`rerun-if-env-changed=PYO3_PYTHON`) sees one value across clippy, tests, and maturin builds. The interpreter path is not passed through `realpath`: that resolves to the base interpreter, whose `site.getsitepackages()` omits the bench environment and its `msgspec`.

The **rebuild commands** after a Rust edit, inside the environment, are:

- `_vertebra` (crate `vertebra-py`, built by the root `[tool.maturin]`): `uv run --no-sync maturin develop --uv -r`
- the server binary: `(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)`

A block that rebuilds ends with `sha256sum -c .tmp/bench/shared-venv-pth.sha256`, which must print only `OK` lines.

### Measurement Procedure

Every performance task follows these steps. `S=.tmp/bench/ch07-<task>` holds its artifacts; `.tmp/` is ignored by Git. Results go in the task's commit body.

1. `source .tmp/bench-env.sh`, then `mkdir -p "$S/before" "$S/after"`.
2. Before editing, build the "before" side from the task's parent commit:
   - Python-side and server tasks: run both rebuild commands and the checksum check. Copy `src/rs/target/release/vertebra-server` and the file printed by `"$PYO3_PYTHON" -c "import vertebra._vertebra as m; print(m.__file__)"` into `$S/before/`.
   - Criterion tasks: run `(cd src/rs && cargo bench -p vertebra-core --bench shm_transport --no-run)` and copy the path on its `Executable` line to `$S/before/shm_transport`.
3. Apply the change, build the same way, and copy the same artifacts into `$S/after/`.
4. Run five rounds. Each round runs both sides, before first in odd rounds and after first in even rounds, and starts only under ch01's Quiet-Host Rule. For Python-side runs, copy that side's extension file over the path step 2 printed and `export VERTEBRA_SERVER_BINARY="$PWD/$S/<side>/vertebra-server"`.
5. Per side, record the median of the five values and the spread, which is that side's maximum minus minimum.
6. Keep rule: the change stays only if the median improves by more than the spread, where spread is the larger of the two sides' spreads. Otherwise the task reverts the change, keeps the benchmark and every test that holds for the reverted code, and records the result. Each worksheet names what its revert restores; when nothing is left to commit, the numbers go in the body of an empty commit (`git commit --allow-empty`).
7. `unset VERTEBRA_SERVER_BINARY`, then run the rebuild commands and the checksum check once more for the code as committed, so later tasks and the chapter check run against it.

Micro cases run one at a time: `"$PYO3_PYTHON" -c "from tools.benchmarks.micro import <fn>; print(<fn>(iterations=20000))"`; the value per round is `median_ns`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

| ID | Requirement | Size |
| --- | --- | --- |
| R7.1 | A shared-memory response submit wakes the condition variable only when a waiter exists. | E |
| R7.2 | On Python 3.12, the two type-level capability probes on handler return types do not build an exception on a miss. | E |
| R7.3 | The small response tier's activity bit is no longer set and cleared; ring layout and delivery order are unchanged. | E |
| R7.4 | The constant JSON content-type header is never heap-copied. | E |
| R7.5 | Immutable `bytes` bodies above a size threshold cross to Rust without a copy; other buffer types and small bodies are copied as today. | E |
| R7.6 | `Request.path` skips the second UTF-8 validation for ASCII paths and keeps the empty-string fallback. | E |
| R7.7 | The private `cached_headers` field of the native `Request` is removed; `request.headers` behaves as today. | |

### Contracts

**SHM response lock (R7.1).** `ShmResponseLock` holds `state: Mutex<ShmResponseLockState>` and `cv: Condvar`, where `ShmResponseLockState { locked: bool, waiters: u32 }`.

- `lock_shm_response(py)` keeps its `try_lock` fast path and never changes `waiters`.
- `lock_shm_response_detached()` increments `waiters` before its first `cv.wait` and decrements it after the wait loop ends, both under the mutex.
- `ShmResponseGuard::drop` sets `locked = false`, reads `waiters > 0`, releases the mutex, then calls `notify_one` only when that read was true.
- The deciding measurement is the per-request count of `futex` wakes that found no sleeper (`FUTEX_WAKE_PRIVATE, 1) = 0`) under `strace -ff --seccomp-bpf`; the total `futex` count is a secondary column, and the server scenarios only show that nothing regressed.

**Type-level probe (R7.2).** A private `type_has_attr(ty: &Bound<'_, PyType>, name: &Bound<'_, PyString>) -> PyResult<bool>` in `finalize.rs` replaces `raw_type.hasattr(..)` at the three type-level call sites. On every build but `cfg(all(not(Py_3_13), not(Py_LIMITED_API), not(PyPy), not(GraalPy)))` it is `ty.hasattr(name)`. On that cfg, t03's first step selects one design:

- **Design A, selected when t03's header and symbol check passes.** Call `_PyObject_LookupAttr(ty, name, &mut result)` through a local `extern "C"` declaration. `1` means `true` (release `result`), `0` means `false`, `-1` means the pending exception. CPython 3.12's builtin `hasattr` is this call, and for a type with the default metatype it takes the `_Py_type_getattro_impl` path that reports a miss without raising.[^cpython-object]
- **Design B, the fallback.** Return `Ok(false)` without calling `hasattr` when the metatype's `tp_getattro` equals `PyType_Type.tp_getattro` and `_PyType_Lookup` misses on both the type and its metatype; otherwise return `ty.hasattr(name)`.
- Either design declares its CPython function itself; pyo3-ffi 0.30.1 skips both as private.
- A per-type result cache is rejected: it needs its own invalidation keyed on `tp_version_tag` and atomics on free-threaded builds.
- Instance-level probes (`__aiter__`, `buffer_view`, `status_code`, `status`) stay on `hasattr`.

**Small response tier (R7.3).** `TieredRingSet::mark_tier_active` and `clear_tier_if_empty` return at once for `TIER_BIT_SMALL`. `send_overflow_response`, `try_recv_view`, and `try_recv_response` drop their explicit small-bit calls.

| Reader of the mask or bit | Use after the change |
| --- | --- |
| `TieredRingSet::try_recv_view` | Fast path tests `mask & !TIER_BIT_SMALL`; the small ring is always probed |
| `TieredRingSet::try_recv_response` (via `Transport::try_recv_response`) | Same as `try_recv_view` |
| `TieredRingSet::drain_frames_with` (via `RingPair::drain_frames_with`, the supervisor's `shm_reader` path, and `drain_with`) | Skip test excludes the small tier |
| `TieredRingSet::active_tier_mask` | Reports bits 1 to 3 only |
| `tiered_ring_set_default_absorbs_256_burst_active_mask_and_zero_copy_drain`[^shm-it] | Asserts `0` after small sends and `TIER_BIT_MEDIUM` after a medium send |

A worker and supervisor of different builds stay correct in either mix: no reader uses the small bit to find data.

**JSON header (R7.4).**

- `JSON_CONTENT_TYPE_COMPACT`, `ERROR_500_HEADERS_RAW`, and `ERROR_413_HEADERS_RAW` in `finalize.rs` are `static` items of type `&[u8]`. A `const` may be placed at a different address per use, so pointer checks need one shared `static`.
- A private `bridge_header_bytes(headers_raw: &[u8]) -> Bytes` in `transport.rs` returns `Bytes::new()` for an empty slice and `Bytes::from_static(JSON_CONTENT_TYPE_COMPACT)` for an equal slice. Any other slice is copied.
- `FlushedProtocolResponse::new(request_id, status, headers_raw: impl Into<..>, body)` is the only way the crate builds the struct outside tests. Call sites pass a `Vec<u8>` or a header constant; none calls `.to_vec()` on a constant.
- `FlushedProtocolResponse.headers_raw` is `Cow<'static, [u8]>`; constants arrive as `Cow::Borrowed`, encoded headers as `Cow::Owned`.

**Zero-copy bodies (R7.5).** `ZERO_COPY_BODY_MIN_LEN: usize = INLINE_SUBMIT_THRESHOLD` (65,536) in `transport.rs`. On the embedded path, a body that casts to `PyBytes` with at least that many bytes becomes `Bytes::from_owner(PyBackedBytes::from(py_bytes))`. The paths are `submit_batch_raw`, `submit_response_raw`, and `submit_batch_flushed` with `PreparedRawBody::PyBytes`.

- The threshold equals the point where submission already detaches.
- Below it, one `malloc` and `memcpy` cost less than the owner box, the reference count change, and PyO3's deferred-decref push that zero-copy adds.
- The server drops the `Bytes` on a Tokio thread without the GIL. PyO3 pushes the reference onto its pending-decref pool, which the next `Python::attach` drains.
- The embedded bridge lives in the `vertebra-server` process, which embeds the interpreter and never finalizes it: no code under `src/rs` calls `Py_Finalize`. A drop after the last attach leaks one reference, never calls into the interpreter, and reads memory that stays mapped until process exit.
- `bytearray`, `memoryview`, and other buffer objects keep the copy path.

**Path getter (R7.6).** `Request.path` reads `self.batch.path_bytes(self.index)`. ASCII bytes go through `wire_str`; anything else goes through today's `PyString::new(py, self.batch.path(self.index))`, which keeps the empty-string fallback for invalid UTF-8.

**Header view (R7.7).** The `headers` getter builds `Headers::from_snapshot(Arc::clone(&self.batch), self.index)` directly. The `cached_headers` field goes, and `Request::get_headers` goes with it when its caller search finds only the getter.

### Symbols This Chapter Changes

ch09 removes dead code in the same crates and must not plan against these symbols without reading this chapter's result.

| File | Symbols |
| --- | --- |
| `vertebra-py/src/transport.rs` | `ShmResponseLock`, `ShmResponseLockState` (new), `SHM_RESPONSE_LOCK`, `ShmResponseGuard`, `lock_shm_response`, `lock_shm_response_detached`, `ResponseSubmitter::submit_raw_inner`, `ResponseSubmitter::submit_batch_flushed`, `submit_batch_raw`, `submit_response_raw`, `bridge_header_bytes` (new), `bridge_body_bytes` (new), `ZERO_COPY_BODY_MIN_LEN` (new) |
| `vertebra-py/src/asgi/finalize.rs` | `FlushedProtocolResponse`, `FlushedProtocolResponse::new` (new), `JSON_CONTENT_TYPE_COMPACT`, `ERROR_500_HEADERS_RAW`, `ERROR_413_HEADERS_RAW`, `try_submit_native_special_checked`, `prepare_native_flushed_response`, `prepare_native_error_response`, `type_has_attr` (new) |
| `vertebra-py/src/asgi/protocol.rs`, `rsgi/http.rs`, `wsgi/runner.rs`, `wsgi/pool.rs` | `FlushedProtocolResponse` construction and reads only |
| `vertebra-py/src/request.rs` | `Request` (`cached_headers` removed), `Request::get_headers`, `Request::path`, `Request::headers` |
| `vertebra-core/src/transport/ring_pair.rs` | `TieredRingSet::{mark_tier_active, clear_tier_if_empty, send_overflow_response, try_recv_view, try_recv_response, active_tier_mask}` |
| `vertebra-core/benches/shm_transport.rs` | `bench_response_ring` |
| `tools/benchmarks/micro.py` | `benchmark_drive_native_struct_return` (new), `benchmark_request_path_access` (new), `run_all_micro_benchmarks` |

`ResponseSubmitter::submit_batch_raw_inner` keeps its embedded branch unchanged; its only caller, `submit_results`, takes the shared-memory branch first.

### Non-Goals / Out-of-Scope

- The free-threaded app reference and path-parameter name lock (ch12).
- The slab batch writer, uncalled `vertebra-core` methods, and unreferenced `_vertebra` functions (ch09).
- Trailer submission in the small non-streaming branch of `submit_raw_response` (root Non-Goals).
- Zero-copy for shared-memory mode, which already encodes straight into the ring slot.
- Stream frame headers and bodies.
- Any change to `ShmHeader`, `ABI_VERSION`, frame formats, or `.pyi` stubs.

### Failure Modes / Invariants

- `waiters` changes only under the mutex that guards `locked`, and the release reads it under that mutex, so no wake is lost.
- A woken waiter that finds the lock taken again waits again and stays counted; the next release wakes it.
- The 3.12 probe returns the same value and the same exception as `hasattr` for every class shape, and leaves no exception set on a miss.
- A class mutated after a probe gives the new answer on the next probe.
- A reader never needs the small bit to find small-tier data.
- A zero-copy body is never a mutable buffer.
- A body handed over without a copy keeps its `bytes` object alive until the server drops it.

## 3. Documentation & OKF Knowledge Plan

| File | Change | Task |
| --- | --- | --- |
| `knowledge/architecture/ipc/ring-buffers-and-shm.md`[^ring-doc] | `publish_write` always runs the `SeqCst` increment and gates only the wake; `active_flags` tracks the medium, large, and xlarge tiers | ch07:t12 |
| `knowledge/patterns/rust/ffi-and-gil-discipline.md`[^ffi-doc] | Response-lock wake rule, the 3.12 type probe, static JSON header, zero-copy large bodies | ch07:t12 |
| `knowledge/testing/benchmarks-and-free-threaded.md`[^bench-doc] | Micro-benchmark count and the two new case names | ch07:t12 |

No user guide changes. No `docs/` page names a symbol this chapter changes. ch04 runs later in the stack, adds its own micro cases, and edits `tools/benchmarks/micro.py` and the benchmark chapter after this chapter.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R7.1 | ch07:t02 |
| R7.2 | ch07:t01, ch07:t03 |
| R7.3 | ch07:t01, ch07:t04 |
| R7.4 | ch07:t05, ch07:t06, ch07:t07, ch07:t08 |
| R7.5 | ch07:t09 |
| R7.6 | ch07:t01, ch07:t10 |
| R7.7 | ch07:t11 |
| Knowledge corrections | ch07:t12 |

## 5. Implementation Plan

- [ ] **ch07:t01** — Benchmark cases for the native struct return, path access, and ring drain. ([t01-bench-cases.md](tasks/t01-bench-cases.md))
- [ ] **ch07:t02** — The response lock wakes only waiting threads. ([t02-shm-lock-waiters.md](tasks/t02-shm-lock-waiters.md))
- [ ] **ch07:t03** — Python 3.12 type probes miss without an exception. ([t03-type-probe-miss.md](tasks/t03-type-probe-miss.md))
- [ ] **ch07:t04** — The small response tier drops its activity bit. ([t04-small-tier-bit.md](tasks/t04-small-tier-bit.md))
- [ ] **ch07:t05** — Raw submits pass the JSON header as static bytes. ([t05-static-json-header.md](tasks/t05-static-json-header.md))
- [ ] **ch07:t06** — ASGI and RSGI build flushed responses through one constructor. ([t06-flushed-constructor-asgi-rsgi.md](tasks/t06-flushed-constructor-asgi-rsgi.md))
- [ ] **ch07:t07** — WSGI builds flushed responses through the constructor. ([t07-flushed-constructor-wsgi.md](tasks/t07-flushed-constructor-wsgi.md))
- [ ] **ch07:t08** — Flushed responses borrow constant headers. ([t08-flushed-header-cow.md](tasks/t08-flushed-header-cow.md))
- [ ] **ch07:t09** — Large `bytes` bodies cross the embedded bridge without a copy. ([t09-zero-copy-bytes-body.md](tasks/t09-zero-copy-bytes-body.md))
- [ ] **ch07:t10** — `Request.path` builds ASCII paths directly. ([t10-ascii-path-getter.md](tasks/t10-ascii-path-getter.md))
- [ ] **ch07:t11** — `Request` drops the header cache field. ([t11-drop-cached-headers.md](tasks/t11-drop-cached-headers.md))
- [ ] **ch07:t12** — Knowledge chapters match the code. ([t12-knowledge-sync.md](tasks/t12-knowledge-sync.md))

Order: t01 first. t02, t03, t04, and t10 follow it. t05 follows t02 and t03; t06, t07, t08, and t09 follow in that order. t11 follows t10, and t12 comes last.

Chapter check (warm build, after the last task's rebuild commands):

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py -p vertebra-core --all-targets -- -D warnings && cargo test -p vertebra-core --test it shm -q && cargo test -p vertebra-py --lib -q -- transport:: asgi::finalize:: request::)
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short -k "headers or path or drive_native_batch"
```

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- t02, t03, t04, t05, t08, t09, and t10 are estimated changes under the keep rule; each may end reverted with its numbers recorded. t05 and t08 save one 31-byte allocation per response, which is likely below the spread of their benchmarks; a revert is the likely outcome, and each still lands its test and benchmark.
- t06 and t07 change no behaviour and have no keep rule; they let t08 change the header type within three source files per task.
- t11 is a removal with no keep rule; it records its micro numbers for reference.

[^py-transport]: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
[^finalize]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
[^request]: repo:src/rs/vertebra-py/src/request.rs::Request
[^headers]: repo:src/rs/vertebra-py/src/headers.rs::wire_str
[^ring-pair]: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet
[^channel]: repo:src/rs/vertebra-core/src/channel.rs — `publish_write`
[^shm-it]: repo:src/rs/vertebra-core/tests/it/shm.rs
[^shm-bench]: repo:src/rs/vertebra-core/benches/shm_transport.rs
[^storage-from-owner]: repo:src/rs/vertebra-storage/src/lib.rs — `Bytes::from_owner(PyBackedBytes::from(..))`
[^pyo3-compat]: https://github.com/PyO3/pyo3/blob/v0.30.1/pyo3-ffi/src/compat/py_3_13.rs
[^cpython-object]: https://github.com/python/cpython/blob/3.12/Include/cpython/object.h — `_PyObject_LookupAttr`, `_PyType_Lookup`
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^ring-doc]: repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
[^ffi-doc]: repo:.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
[^bench-doc]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
