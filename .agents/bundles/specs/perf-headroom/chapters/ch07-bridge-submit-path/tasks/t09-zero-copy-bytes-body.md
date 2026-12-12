---
type: Task
id: "perf-headroom:ch07:t09"
chapter_id: ch07-bridge-submit-path
title: Large bytes bodies cross the embedded bridge without a copy
description: On the embedded bridge, a bytes body of 64 KiB or more becomes Bytes::from_owner(PyBackedBytes) in submit_batch_raw, submit_response_raw, and submit_batch_flushed; other buffers and smaller bodies are copied as today.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch07:t08"]
read_set:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-storage/src/lib.rs
  - tools/benchmarks/apps/vertebra_app.py
files:
  - src/rs/vertebra-py/src/transport.rs
tests:
  - src/rs/vertebra-py/src/transport.rs
estimated_loc: 170
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: batch-raw
    resource: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw
    title: "Embedded batch raw submit"
  - id: response-raw
    resource: repo:src/rs/vertebra-py/src/transport.rs::submit_response_raw
    title: "Single raw submit"
  - id: submitter
    resource: repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter
    title: "submit_raw_inner and submit_batch_flushed"
  - id: storage
    resource: repo:src/rs/vertebra-storage/src/lib.rs
    title: "Existing Bytes::from_owner over PyBackedBytes"
  - id: prepare-test
    resource: repo:src/rs/vertebra-py/src/transport.rs::prepare_raw_body_preserves_pybytes_and_copies_buffer_objects
    title: "Existing buffer-kind test"
  - id: bench-app
    resource: repo:tools/benchmarks/apps/vertebra_app.py
    title: "b100k and b10k handlers return bytes"
tags: [zero-copy, pyo3, worker-bridge]
---

# ch07:t09 — Large Bytes Bodies Cross the Embedded Bridge Without a Copy

## Objective & Scope Boundary

On the embedded bridge every response body is copied with `Bytes::copy_from_slice`, including a 100 KiB `bytes` the handler returns unchanged.[^batch-raw][^submitter] After this task a body that casts to `PyBytes` and holds at least `ZERO_COPY_BODY_MIN_LEN` bytes is wrapped instead. `vertebra-storage` already wraps `PyBytes` with `Bytes::from_owner(PyBackedBytes::from(..))`.[^storage] Requirement R7.5.

In scope, embedded branch only: `submit_batch_raw`, `submit_response_raw`, and `ResponseSubmitter::submit_batch_flushed` for `PreparedRawBody::PyBytes`.[^response-raw] Out of scope: the shared-memory branch, stream frames, `submit_raw_inner`'s slice-only callers, and `PreparedRawBody::Owned`.

## Bounded Read Manifest

- `transport.rs`: `INLINE_SUBMIT_THRESHOLD`, `with_buffer_slice`, `submit_batch_raw`, `submit_response_raw`, `ResponseSubmitter::{submit_raw_inner, submit_batch_flushed}`, `submit_bridge_responses`, `bridge_header_bytes` (present when t05 was kept), the `tests` module.
- `finalize.rs`: `PreparedRawBody`.
- `vertebra-storage/src/lib.rs`: the `Bytes::from_owner(PyBackedBytes::from(py_bytes.clone()))` precedent.

## Symbol & Signature Contracts

```rust
/// Smallest `bytes` body handed to the embedded bridge without a copy.
const ZERO_COPY_BODY_MIN_LEN: usize = INLINE_SUBMIT_THRESHOLD;

/// Return `Bytes` for a response body object, sharing large `bytes` and copying everything else.
fn bridge_body_bytes(py: Python<'_>, body: &Bound<'_, PyAny>) -> PyResult<Bytes>;
```

- `bridge_body_bytes`: if `body.cast::<PyBytes>()` succeeds and its length is at least `ZERO_COPY_BODY_MIN_LEN`, return `Bytes::from_owner(PyBackedBytes::from(py_bytes.clone()))`. An empty body returns `Bytes::new()`. Anything else goes through `with_buffer_slice` and `Bytes::copy_from_slice`, as today.
- `submit_batch_raw` embedded `collect_one` builds the body with `bridge_body_bytes` and builds the header as it does at this task's parent commit (`bridge_header_bytes` when t05 was kept, a copy otherwise). It keeps today's tuple validation and its errors.
- `submit_response_raw`: when `SHM_TRANSPORT` is unset and `BatchBridge::get()` is set, it builds `BridgeResponse` from `bridge_body_bytes` and the header as `submit_raw_inner` builds it at the parent commit. It submits inline below `INLINE_SUBMIT_THRESHOLD` total bytes and detached above it, as `submit_raw_inner` does. Every other case keeps today's call to `submit_raw_inner`.
- `submit_batch_flushed` embedded branch, `PreparedRawBody::PyBytes(py_b)`: at or above the threshold, `Bytes::from_owner(PyBackedBytes::from(py_b.into_bound(py)))`; below it, today's copy.
- Threshold reasoning is in the chapter spec's R7.5 contract. It equals the point where submission already detaches.

Lifetime:

- `PyBackedBytes` holds a strong reference to the `bytes` object and a pointer to its immutable data.
- The server drops the `Bytes` on a Tokio thread that is not attached. PyO3 pushes the reference onto its pending-decref pool, and the next `Python::attach` on any thread drains it.
- The embedded bridge lives in the `vertebra-server` process, which embeds the interpreter and never finalizes it: no code under `src/rs` calls `Py_Finalize`. A drop after the last attach leaks one reference, never calls into the interpreter, and reads memory that stays mapped until process exit. This holds on 3.14t and 3.15t, where mimalloc serves allocations of every size.

## Edge Cases & Error Semantics

| Body | Embedded result |
| --- | --- |
| `bytes`, length at least 65,536 | Shared, no copy |
| `bytes`, length 1 to 65,535 | Copied |
| `bytes` subclass at least 65,536 | Shared; a `bytes` subclass keeps immutable storage |
| `bytearray`, any length | Copied, because it is mutable |
| `memoryview`, any length, including over a `bytes` | Copied |
| Empty body | `Bytes::new()` |
| Non-buffer object | Same `TypeError` as today, from `with_buffer_slice` |

## Public-Seam Test Blueprint

New test `embedded_bridge_shares_large_bytes_and_copies_other_buffers` in the `tests` module of `transport.rs`, under `lock_test_bridge()`:

| Case | Assertion |
| --- | --- |
| `submit_batch_raw` with a `bytes` of exactly `ZERO_COPY_BODY_MIN_LEN` | Delivered `body.as_ptr()` equals the `bytes` data pointer |
| `submit_response_raw` with the same object | Pointer equal |
| `submit_batch_flushed` with `PreparedRawBody::PyBytes` of that object | Pointer equal |
| `bytes` of `ZERO_COPY_BODY_MIN_LEN - 1` through all three | Content equal; pointer differs |
| `bytearray` and `memoryview(bytes)` of `ZERO_COPY_BODY_MIN_LEN` through `submit_batch_raw` and `submit_response_raw` | Content equal; pointer differs from the source buffer |
| Drop the Python handle, then read the delivered body | Content still equal |
| Release, `cfg(not(Py_GIL_DISABLED))` only | Record `get_refcnt()` before submit. Drop the delivered `Bytes` on a `std::thread` that never attaches. Leave `Python::attach`, re-attach, and assert the count is back. |

`prepare_raw_body_preserves_pybytes_and_copies_buffer_objects`[^prepare-test], `submit_batch_flushed_preserves_owned_pointers_and_handles_variants`, and `submit_batch_raw_inprocess_delivers_mixed_containers_buffers_headers_and_handles_errors` pass unchanged.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- transport::tests)
```

Benchmark with the chapter's Measurement Procedure, five interleaved rounds per side:

```bash
TARGETS=vtb-embedded-native SCENARIOS=body_100k,body_10k,hello \
  BENCH_ARGS="-o $S/server-$side-r$r.jsonl --note ch07-t09-$side-r$r" make bench-run
```

The `/b100k` and `/b10k` handlers return module-level `bytes`.[^bench-app] Record the `rps` and `latency_p99_s` fields per scenario. Keep rule: the change stays only if the `body_100k` `rps` median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum, and neither `body_10k` nor `hello` drops by more than its own spread. Otherwise restore `transport.rs` from the parent commit (the new test asserts the shared pointer and leaves with the change) and put the numbers in the body of an empty commit (`git commit --allow-empty`).

## Acceptance Criteria

- Before the keep decision, the new test passes in the bench environment's 3.12 interpreter.
- The commit body holds the benchmark table and whether the change was kept.

## Notes & Discoveries

- `ResponseSubmitter::submit_batch_raw_inner` keeps copying: it receives slices, and its only caller takes the shared-memory branch first.

[^batch-raw]: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw
[^response-raw]: repo:src/rs/vertebra-py/src/transport.rs::submit_response_raw
[^submitter]: repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter
[^storage]: repo:src/rs/vertebra-storage/src/lib.rs — `Bytes::from_owner(PyBackedBytes::from(py_bytes.clone()))`
[^prepare-test]: repo:src/rs/vertebra-py/src/transport.rs::prepare_raw_body_preserves_pybytes_and_copies_buffer_objects
[^bench-app]: repo:tools/benchmarks/apps/vertebra_app.py — `b100k`, `b10k`
