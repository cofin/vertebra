# Planner Notes: ch07-bridge-submit-path

## Files Written

- `spec.md`
- `tasks/t01-bench-cases.md`
- `tasks/t02-shm-lock-waiters.md`
- `tasks/t03-type-probe-miss.md`
- `tasks/t04-small-tier-bit.md`
- `tasks/t05-static-json-header.md`
- `tasks/t06-flushed-constructor-asgi-rsgi.md`
- `tasks/t07-flushed-constructor-wsgi.md`
- `tasks/t08-flushed-header-cow.md`
- `tasks/t09-zero-copy-bytes-body.md`
- `tasks/t10-ascii-path-getter.md`
- `tasks/t11-drop-cached-headers.md`
- `tasks/t12-knowledge-sync.md`

## Task Summaries

- t01: Adds micro cases `drive_native_struct_return` and `request_path_access`, and a Criterion `response_ring/send_drain_frames` case. Drops `from __future__ import annotations` from `micro.py` and its test.
- t02 (R7.1): `ShmResponseLockState { locked, waiters }` under one mutex; `notify_one` runs after unlock and only with waiters. The per-request count of empty `futex` wakes (`FUTEX_WAKE_PRIVATE, 1) = 0`) under `strace -ff --seccomp-bpf` decides keep or revert; server scenarios only check for regressions. A deterministic test polls `waiters` before releasing; a stress test runs beside it.
- t03 (R7.2): Step 1 checks the 3.12 headers, symbols, and behaviour. Design A uses `_PyObject_LookupAttr`; design B, the fallback, uses `_PyType_Lookup` behind the metatype guard.
- t04 (R7.3): `mark_tier_active` and `clear_tier_if_empty` ignore `TIER_BIT_SMALL`; compared interleaved, then once against ch01's `perf-headroom` Criterion baseline with `--baseline-lenient`.
- t05 (R7.4): `JSON_CONTENT_TYPE_COMPACT` becomes a `static`; `bridge_header_bytes` returns `Bytes::from_static` for it in embedded raw submits.
- t06, t07 (R7.4 preparation): every `FlushedProtocolResponse` site moves onto `FlushedProtocolResponse::new`, so t08 stays within two source files.
- t08 (R7.4): `headers_raw` becomes `Cow<'static, [u8]>`; the error header constants become `static`.
- t09 (R7.5): `bytes` bodies of 64 KiB or more become `Bytes::from_owner(PyBackedBytes)` on the embedded path.
- t10 (R7.6): `Request.path` uses `wire_str` for ASCII and today's decode otherwise; the Rust test builds a three-node `BatchSnapshot` by hand.
- t11 (R7.7): Removes the `cached_headers` field and `get_headers`.
- t12: Corrects the ring chapter, describes kept changes in the FFI chapter, and keeps the micro count and case names in the benchmark chapter correct.

## Lead Verification

| Lead | Result at `plan_commit` |
| --- | --- |
| P1 condition-variable wake | Confirmed. `strace` 6.19 is at `/usr/bin/strace` and supports `--seccomp-bpf`; `kernel.yama.ptrace_scope` is 1. |
| P2 type probes | Confirmed. Three call sites probe two names. pyo3-ffi 0.30.1 emulates the probe and declares neither `_PyObject_LookupAttr` nor `_PyType_Lookup`. CPython 3.12.16 declares both in `cpython/object.h`, declares `_Py_type_getattro_impl` with `suppress_missing_attribute` in `internal/pycore_typeobject.h`, and exports both from `libpython3.12.so`. A class miss costs 57 ns through `hasattr` and 490 ns through `try`/`except`. |
| P4 small-tier bit | Confirmed. Every reader skips the bit for the small tier, including the supervisor's `drain_frames_with`. The only consumer of the bit value is `tests/it/shm.rs`. |
| P5 JSON header | Confirmed. The header is 31 bytes. The shared-memory path never copies the Python constant; `prepare_native_flushed_response` copies the Rust constant in both topologies. |
| P6 body copies | Confirmed for the three embedded paths. `submit_batch_raw_inner` is unreachable on the embedded path: its only caller, `submit_results`, takes the shared-memory branch first. |
| P8 double decode | Confirmed. |
| C2 `cached_headers` | Confirmed. It is a private Rust field, not a Python attribute. No test pins `request.headers` identity; t11 adds one. |
| Finalization | No code under `src/rs` calls `Py_Finalize`. |

## Root Spec Issues

None.

## Open Questions

None.
