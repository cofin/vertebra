---
type: Task
id: "perf-headroom:ch07:t05"
chapter_id: ch07-bridge-submit-path
title: Raw submits pass the JSON header as static bytes
description: JSON_CONTENT_TYPE_COMPACT becomes a static, and on the embedded bridge submit_batch_raw and ResponseSubmitter::submit_raw_inner turn a header slice equal to it into Bytes::from_static instead of copying it.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t02", "perf-headroom:ch07:t03"]
read_set:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/py/vertebra/server/_responses.py
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
tests:
  - src/rs/vertebra-py/src/transport.rs
estimated_loc: 80
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: batch-raw
    resource: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw
    title: "Embedded batch raw submit"
  - id: raw-inner
    resource: repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter
    title: "submit_raw_inner embedded branch"
  - id: json-const
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::JSON_CONTENT_TYPE_COMPACT
    title: "Rust JSON content-type constant"
  - id: py-const
    resource: repo:src/py/vertebra/server/_responses.py::_JSON_CONTENT_TYPE_COMPACT
    title: "Python JSON content-type constant"
tags: [zero-copy, worker-bridge]
---

# ch07:t05 — Raw Submits Pass the JSON Header as Static Bytes

## Objective & Scope Boundary

Python sync dispatch sends every JSON response with `_JSON_CONTENT_TYPE_COMPACT`, a 31-byte compact header equal to the Rust `JSON_CONTENT_TYPE_COMPACT`.[^py-const][^json-const] On the embedded bridge, `submit_batch_raw` and `submit_raw_inner` copy that header into a new `Bytes` per response.[^batch-raw][^raw-inner] After this task an equal slice becomes `Bytes::from_static`. Requirement R7.4, raw-submit half.

Out of scope: the shared-memory branch, which encodes headers straight into the ring slot. Also out: `submit_batch_raw_inner`, whose only caller takes the shared-memory branch first, stream frames, and `FlushedProtocolResponse` (t06 to t08).

The saving is one 31-byte allocation and copy per response, which is likely below the spread of `dispatch_compiled_batch`. A revert under the keep rule is the likely outcome; the task still lands its measurement in a commit body.

## Bounded Read Manifest

- `transport.rs`: `submit_batch_raw` (the `push_with_hdr` closure), `ResponseSubmitter::submit_raw_inner` (embedded `BridgeResponse` build), the `tests` module.
- `finalize.rs`: `JSON_CONTENT_TYPE_COMPACT` (`pub(crate) const` in the public `asgi::finalize` module).

## Contracts & Edge Cases

- `finalize.rs`: `pub(crate) static JSON_CONTENT_TYPE_COMPACT: &[u8] = b"\x0ccontent-type\x10\x00application/json";`. Every reader of a `static` sees one pointer value, so code and tests compare against the same address; two uses of a `const` need not share one. Every existing use compiles unchanged, because none is a pattern.

```rust
/// Return `Bytes` for compact response headers, sharing the static JSON header instead of copying it.
#[inline]
fn bridge_header_bytes(headers_raw: &[u8]) -> Bytes;
```

- Empty slice: `Bytes::new()`.
- Slice equal to `JSON_CONTENT_TYPE_COMPACT`: `Bytes::from_static(JSON_CONTENT_TYPE_COMPACT)`.
- Any other slice: `Bytes::copy_from_slice(headers_raw)`.
- `submit_batch_raw` (`push_with_hdr`) and `submit_raw_inner` call it for `headers_raw`. Bodies keep today's code until t09.
- Bytes handed to the server are identical in every case.

## Test Matrix

New test `embedded_raw_submit_shares_static_json_header` in the `tests` module of `transport.rs`, under `lock_test_bridge()`:

| Case | Assertion |
| --- | --- |
| `submit_batch_raw` with the header read from `vertebra.server._responses._JSON_CONTENT_TYPE_COMPACT` | Delivered `headers_raw.as_ptr() == JSON_CONTENT_TYPE_COMPACT.as_ptr()` and bytes equal |
| `submit_response_raw` with the same Python constant | Same two assertions |
| `submit_batch_raw` with `b"\x0ccontent-type\x0a\x00text/plain"` | Bytes equal; pointer differs from the static's |
| `submit_batch_raw` with no header | `headers_raw.is_empty()` |

`submit_batch_raw_inprocess_delivers_mixed_containers_buffers_headers_and_handles_errors` passes unchanged.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- transport::tests asgi::finalize::)
```

Benchmark with the chapter's Measurement Procedure, five interleaved rounds per side:

```bash
"$PYO3_PYTHON" -c "from tools.benchmarks.micro import benchmark_dispatch_compiled_batch as b; print(b(iterations=20000))"
```

Record `median_ns` and `p99_ns` per side. Keep rule: the change stays only if the median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum. Otherwise restore both files from the parent commit (the new test asserts the shared pointer and leaves with the change) and put the numbers in the body of an empty commit (`git commit --allow-empty`).

## Acceptance Criteria

- Before the keep decision, the new test passes and the delivered header bytes are unchanged in every case.
- The commit body holds the micro table and whether the change was kept.

[^batch-raw]: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw
[^raw-inner]: repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter — `submit_raw_inner`
[^json-const]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::JSON_CONTENT_TYPE_COMPACT
[^py-const]: repo:src/py/vertebra/server/_responses.py::_JSON_CONTENT_TYPE_COMPACT
