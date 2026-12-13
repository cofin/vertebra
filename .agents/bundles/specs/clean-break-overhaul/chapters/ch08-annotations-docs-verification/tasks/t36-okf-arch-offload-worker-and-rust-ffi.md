---
type: Task
id: "ch08:t36"
chapter_id: ch08-annotations-docs-verification
title: "Curate HTTP offload, worker PyO3 FFI, Rust FFI discipline, and PyO3 runtime gotchas chapters"
description: "Update protocol-and-offload-modules.md, pyo3-ffi-and-batch-dispatch.md, ffi-and-gil-discipline.md, and pyo3-and-python-runtime.md for vectored writes, compressor reuse, HMR keepalive, 2-function submit surface, Raw*Response, L1/L2/LRU msgspec_bridge, 2-hop async drivers, TestResponseSink, native mount hooks, and post-ch06 paths."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md:100-210"
  - ".agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md:90-220"
  - ".agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:60-175"
  - ".agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md:40-100"
files:
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
tests: []
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: http-offload
    resource: "repo:.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md"
    title: "HTTP protocol and offload modules chapter"
  - id: worker-ffi
    resource: "repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md"
    title: "Worker PyO3 FFI and batch dispatch chapter"
  - id: rust-ffi
    resource: "repo:.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md"
    title: "Rust PyO3 FFI and GIL discipline pattern chapter"
  - id: pyo3-gotchas
    resource: "repo:.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md"
    title: "PyO3 FFI and Python runtime gotchas chapter"
tags:
  - okf-docs
  - architecture
  - pyo3
  - ffi
  - http
---

# ch08:t36 — Curate HTTP Offload, Worker PyO3 FFI, Rust FFI Discipline, and PyO3 Runtime Gotchas Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md`, `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md`, and `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md` to document shipped `ch01`–`ch07` ingress offload, worker FFI, and Rust bridge invariants[^http-offload][^worker-ffi][^rust-ffi][^pyo3-gotchas].

## Bounded Read Manifest

- `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md:100-210` — compression, TLS, access log, and HMR offload descriptions.
- `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md:90-220` — `_vertebra` exports, submit surface, and batch dispatch sections.
- `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:60-175` — `msgspec_bridge`, `py_async`, and free-threaded safety patterns.
- `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md:40-100` — `sources:` and links referencing moved `transport.rs`, `server/_responses.py`, and `server/worker.py`.

## Contracts & Edge Cases

- **`protocol-and-offload-modules.md`**: Document `IdleTimeoutStream` `poll_write_vectored`, thread-local zstd/gzip compressor reuse, single-pass proxy header strip, exact-size header encoding, and ref-counted access log capture (`ch04`). Record removal of duplicate `compress_response_body` and test-only HTTP wrapper twins (`ch05`), live TLS XFCC/DER and WS-mount wiring (`ch01`), and unified Rust `hmr.rs` keepalive plus `/__vertebra/hmr-boot.js` (`ch07`).
- **`pyo3-ffi-and-batch-dispatch.md`**: Document 2-function submit surface (`submit_batch_raw`, `submit_stream_frame`), `init_transport(mode)`, PyO3 `Router`, `drive_native_batch` `raw_header` + `content_type`, `_DIRECT_SUBMIT_TYPES`, `RawJsonResponse`/`RawMsgPackResponse`, `Request.decode_with`/`WsgiInput.decode_with`, `TestResponseSink`, `AsgiStreamChannel`/`WsgiMountCapture`/`RsgiMountProtocol`, removal of `Request.cached_headers` and the 7 dead `_vertebra` bindings plus dead Python server helpers (`ch05`), and post-`ch06` `transport/`, `server/responses/`, `server/worker/`, and `storage/_store/` paths.
- **`ffi-and-gil-discipline.md`**: Document L1 thread-local + L2 16-shard `RwLock` + 256-entry LRU cache hierarchy and `ColumnPermutationPlan` in `msgspec_bridge.rs`, `PyList` critical-section snapshotting under `Py_GIL_DISABLED` (`ch02`), `RawBytesCapsule` cross-extension ownership transfer (`ch03`), `PyOnceLock` JSON bind encoders, and 2-hop `spawn_blocking_completion` + trimmed `CompletionDrainer` (`ch04`).
- **`pyo3-and-python-runtime.md`**: Repair `sources[].resource` and Markdown links for moved post-`ch06` paths (`src/rs/vertebra-py/src/transport.rs` -> `transport/mod.rs`, `src/py/vertebra/server/_responses.py` -> `server/responses/__init__.py`, `src/py/vertebra/server/worker.py` -> `server/worker/__init__.py`) and update `msgspec_bridge.rs` cache and `Raw*Response` gotchas.
- Update all `sources[].resource` paths and links to live post-`ch06` paths, keep truth blocks `<= 40` lines, and stamp `verified[0]` with `verified[0].at >= generated.at` (OKF section 5.3 trust currency).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 4 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
```

## Acceptance Criteria

- [x] All four chapters accurately document offload, FFI, and free-threaded Rust bridge changes across `ch01`–`ch07` with `verified[0].at >= generated.at`.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero broken `sources[].resource` entries and truth blocks `<= 40` lines.
