---
type: Task
id: "ch02:t10"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Optimize native finalize, WSGI batch pool, and execute vertebra-py runner cleanup"
description: "Optimize asgi/finalize.rs and wsgi/pool.rs hot paths and consolidate duplicated ASGI/RSGI/WSGI/WebTransport runner boilerplate for -2,400 to -3,500 cumulative vertebra-py prod LOC."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/rsgi/mount.rs
  - src/rs/vertebra-py/src/rsgi/scope.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
  - src/rs/vertebra-py/src/webtransport.rs
  - src/rs/vertebra-py/src/webtransport_shm.rs
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/rsgi/mount.rs
  - src/rs/vertebra-py/src/rsgi/scope.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
  - src/rs/vertebra-py/src/webtransport.rs
  - src/rs/vertebra-py/src/webtransport_shm.rs
tests:
  - src/py/tests/unit/server/test_wsgi.py
  - src/py/tests/unit/server/test_wsgi_adaptive_pool.py
  - src/py/tests/unit/test_freethreaded_gil.py
estimated_loc: 1100
plan_revision: 3
plan_commit: f9db7db3
commit: 9b83e284
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and R2.10 vertebra-py finalize/WSGI/cleanup targets"
  - id: rs-py-finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs
    title: "Native response finalization, special-return detection, and JSON encoder cache"
  - id: rs-py-wsgi-pool
    resource: repo:src/rs/vertebra-py/src/wsgi/pool.rs
    title: "WsgiExecutor watchdog_loop active snapshot clone and batch handoff"
  - id: rs-py-rsgi
    resource: repo:src/rs/vertebra-py/src/rsgi/http.rs
    title: "RSGI HTTP protocol runner sharing header/response encoding with ASGI"
  - id: rs-py-wt
    resource: repo:src/rs/vertebra-py/src/webtransport.rs
    title: "WebTransport PyO3 bridge sharing helpers with webtransport_shm.rs"
tags:
  - performance
  - debloat
  - rust
  - pyo3
  - wsgi
  - asgi
---

# Task ch02:t10 — Optimize native finalize, WSGI batch pool, and execute vertebra-py runner cleanup

## Objective & Scope Boundary

Remove per-response allocations and free-threaded encoder sharing in `asgi/finalize.rs`, eliminate per-tick watchdog allocations in `wsgi/pool.rs`, and consolidate duplicated runner/scope/WebTransport boilerplate across `vertebra-py` to achieve `-2,400` to `-3,500` cumulative prod LOC reduction across `ch02:t07`–`ch02:t10`[^ch-spec].

Do not touch `headers.rs`, `transport/mod.rs`, `broker*`, `discovery.rs`, `realtime.rs`, `request.rs`, `db/`, `msgspec_bridge.rs`, or `_vertebra.pyi`. Preserve cyclic GC `__traverse__`/`__clear__` hooks established in `ch01` on `AsgiScope` and `WsgiEnviron`.

## Bounded Read Manifest

- `../spec.md` — R2.10 requirements and free-threaded `3.14t`/`3.15t` invariants[^ch-spec].
- `src/rs/vertebra-py/src/asgi/finalize.rs` — Inspect `try_submit_native_special_checked`, `encode_default_json`, `prepare_native_flushed_response`, and `prepare_native_error_response`[^rs-py-finalize].
- `src/rs/vertebra-py/src/wsgi/pool.rs` — Inspect `watchdog_loop`, `enqueue_handoff_range`, and `enqueue_tasks`[^rs-py-wsgi-pool].
- `asgi/{protocol,batch,scope}.rs`, `rsgi/{http,mount,scope}.rs`, `wsgi/{runner,environ}.rs`, and `webtransport*.rs` — Identify repeated scope-dict builders, header encoders, mount-path routing, and stream error mappers[^rs-py-rsgi][^rs-py-wt].

## Contracts & Edge Cases

- **Native finalize optimization (`asgi/finalize.rs`)**:
  - Replace global `ENCODE_JSON_BYTES_FN` sharing one mutable `msgspec.json.Encoder` across threads with a finalize-safe thread-local default encoder (`thread_local!` instantiating a per-thread `msgspec.json.Encoder` bound method, guarded by `Python::try_attach` on drop) so `3.14t`/`3.15t` concurrent native responses never race on encoder state[^ch-spec][^rs-py-finalize].
  - Add a small thread-local negative cache of plain non-special `PyTypeObject*` pointers (guarded by weakrefs or bounded reset-on-GC-safe check — e.g. matching `msgspec_bridge`'s weakref-verified L1 pattern) so ordinary `msgspec.Struct` responses skip repeated `is_instance(Struct)` and `hasattr(to_fastpath_tuple/iter_tasks)` probes on every response.
  - Add `PreparedRawBody::PyString(Py<PyString>)` (borrowing UTF-8 bytes directly during submission via `to_str()` without intermediate `Vec<u8>`), use `Bytes::from_static` for `ERROR_403_BODY`/`ERROR_500_HANDLER_BODY`, and match `JSON_CONTENT_TYPE_COMPACT` before calling `Bytes::copy_from_slice` on `raw_header`[^rs-py-finalize].
- **WSGI batch pool optimization (`wsgi/pool.rs`)**:
  - Hoist persistent `active_scratch: Vec<Arc<InlineBatchHandoff>>` and `handed_off_refs: Vec<Arc<InlineBatchHandoff>>` outside `watchdog_loop`, clearing and refilling under `watchdog_mu` instead of allocating a fresh `Vec` via `guard.active.clone()` every 25–100 us tick[^rs-py-wsgi-pool].
  - Keep `guard` drop order identical so `Arc<InlineBatchHandoff>` (which holds `GilSafePyObject`) never drops while holding `watchdog_mu` or `queue_mu`.
  - Pre-reserve `queue_mu`'s `VecDeque` when extending `batch_tasks` and avoid intermediate `Vec` allocation when handing off a single task.
- **Non-breaking protocol runner cleanup (`asgi/`, `rsgi/`, `wsgi/`, `webtransport*.rs`)**:
  - Share compact header encoding, mount-prefix resolution, exception logging, and streaming flush helpers across `asgi/protocol.rs`, `rsgi/http.rs`, and `wsgi/runner.rs`[^rs-py-rsgi].
  - Factor shared session/stream validation and error conversion helpers between `webtransport.rs` and `webtransport_shm.rs` without changing any public PyO3 class or method signature[^rs-py-wt].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Native finalize `bytes`, `str`, `dict`, `msgspec.Struct`, `RawJsonResponse`, `Response`, error 403/500 | `test_freethreaded_gil.py` & `vertebra-py` tests | Concurrent threads serialize distinct `msgspec.Struct` responses cleanly with zero encoder corruption; special returns (`to_fastpath_tuple`, streaming, background) still trigger |
| WSGI inline fastpath, stall watchdog handoff, hysteresis window, and clean shutdown | `test_wsgi.py` & `test_wsgi_adaptive_pool.py` | Watchdog hands off stalled batches without leaking `GilSafePyObject` or deadlocking on drop |
| ASGI, RSGI, WSGI, and WebTransport scope/mount/response parity | `vertebra-py` `--lib` tests & `test_wsgi.py` | Shared helpers preserve status codes, headers, cyclic GC hooks, and error logging verbatim |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --lib --tests -- -D warnings && \
make dev-ext EXT=core && \
uv run --no-sync pytest src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/server/test_wsgi_adaptive_pool.py src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
```

## Acceptance Criteria

- [ ] `asgi/finalize.rs` uses a thread-local JSON encoder, caches non-special `Struct` type checks safely, and avoids heap copies on `PyString` bodies and static error/header slices.
- [ ] `wsgi/pool.rs` reuses persistent watchdog scratch buffers and preserves lock-free `GilSafePyObject` drop ordering.
- [ ] Non-breaking deduplication achieves `-2,400` to `-3,500` cumulative prod LOC reduction across `ch02:t07`–`ch02:t10` with zero `_vertebra.pyi` breakage.
- [ ] Scoped `cargo clippy`, `make dev-ext EXT=core`, and `pytest` suites exit 0.

[^ch-spec]: `../spec.md`
[^rs-py-finalize]: `src/rs/vertebra-py/src/asgi/finalize.rs`
[^rs-py-wsgi-pool]: `src/rs/vertebra-py/src/wsgi/pool.rs`
[^rs-py-rsgi]: `src/rs/vertebra-py/src/rsgi/http.rs`
[^rs-py-wt]: `src/rs/vertebra-py/src/webtransport.rs`
