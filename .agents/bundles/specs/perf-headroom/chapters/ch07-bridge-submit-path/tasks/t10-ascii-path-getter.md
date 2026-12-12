---
type: Task
id: "perf-headroom:ch07:t10"
chapter_id: ch07-bridge-submit-path
title: Request.path builds ASCII paths directly
description: The Request.path getter builds an ASCII path with wire_str from the raw path bytes and keeps today's decode and empty-string fallback for everything else.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t01"]
read_set:
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/headers.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/py/tests/unit/ffi/test_ffi.py
files:
  - src/rs/vertebra-py/src/request.rs
  - src/py/tests/unit/ffi/test_ffi.py
tests:
  - src/rs/vertebra-py/src/request.rs
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 60
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: request
    resource: repo:src/rs/vertebra-py/src/request.rs::Request
    title: "Request path getter"
  - id: wire-str
    resource: repo:src/rs/vertebra-py/src/headers.rs::wire_str
    title: "ASCII compact string builder"
  - id: snapshot-path
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
    title: "path_bytes and path"
tags: [pyo3, worker-bridge]
---

# ch07:t10 — Request.path Builds ASCII Paths Directly

## Objective & Scope Boundary

`Request.path` calls `BatchSnapshot::path`, which validates UTF-8 and returns `""` on failure; `PyString::new` then decodes the same bytes again.[^request][^snapshot-path] After this task ASCII paths go through `wire_str`, which copies bytes into a compact ASCII string.[^wire-str] Requirement R7.6.

Out of scope: `raw_path`, `query`, `BatchSnapshot` itself, and any `vertebra-core` change.

## Bounded Read Manifest

- `request.rs`: the `#[getter] fn path` in the `#[pymethods] impl Request` block, and the `tests` module.
- `headers.rs`: `wire_str`.
- `vertebra-core/src/transport/mod.rs`: `BatchSnapshot::new`, `BatchSnapshot::path_bytes`, `BatchSnapshot::path`, `TransportNode` (it derives `Default`).

## Contracts & Edge Cases

```rust
#[getter]
fn path<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>>;
```

- `let bytes = self.batch.path_bytes(self.index);` If `bytes.is_ascii()`, return `wire_str(py, bytes)`.
- Otherwise return `Ok(PyString::new(py, self.batch.path(self.index)))`, exactly today's result.
- Never pass non-ASCII bytes to `wire_str`: it decodes with replacement characters, while today's getter returns `""` for invalid UTF-8.
- The `.pyi` stub keeps `path: str`; `make stubtest` stays clean.

| Path bytes | Result |
| --- | --- |
| ASCII, including `%`-escapes | Same `str` as today |
| Valid non-ASCII UTF-8 | Same `str` as today |
| Invalid UTF-8 (slab or SHM backing) | `""`, as today |
| Empty | `""` |

## Test Matrix

| Test | Assertion |
| --- | --- |
| New Rust test `request_path_getter_keeps_utf8_and_empty_fallback` in `request.rs` | Build one snapshot over a hand-built slab, because `SyntheticRequest::build` takes `&str` and cannot carry invalid UTF-8. The slab is `b"/api/v1/users/caf\xc3\xa9/bad\xff"`. `BatchSnapshot::new(slab, nodes)` gets three nodes, each `TransportNode { path_offset, path_len, ..TransportNode::default() }`: offset 0 and length 13 (`/api/v1/users`), offset 13 and length 6 (`/café`), offset 19 and length 5 (`/bad\xff`). Every other offset and length stays 0. Wrap the snapshot in an `Arc` and build `Request::new(Arc::clone(&snapshot), i)` for `i` in 0 to 2. Reading `path` through `Bound::new(py, request)?.getattr("path")` gives `"/api/v1/users"`, `"/café"`, and `""`. |
| New Python test `test_request_path_round_trips_ascii_and_unicode` in `test_ffi.py` | `Request.from_parts("GET", "/a/b%20c").path == "/a/b%20c"` and `Request.from_parts("GET", "/café").path == "/café"` |

`test_ffi.py` has no `from __future__ import annotations`, so the annotation rule needs no edit.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- request::)
uv run --no-sync maturin develop --uv -r
sha256sum -c .tmp/bench/shared-venv-pth.sha256
uv run --no-sync ruff check src/py/tests/unit/ffi/test_ffi.py
uv run --no-sync ruff format --check src/py/tests/unit/ffi/test_ffi.py
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q --tb=short -k "path"
```

Benchmark with the chapter's Measurement Procedure, five interleaved rounds per side:

```bash
"$PYO3_PYTHON" -c "from tools.benchmarks.micro import benchmark_request_path_access as b; print(b(iterations=200000))"
```

Record `median_ns` per side. Keep rule: the change stays only if the median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum. Otherwise restore the getter in `request.rs` and keep both new tests, which hold for today's getter too.

## Acceptance Criteria

- Both tests pass, and invalid UTF-8 still yields `""`.
- The commit body holds the micro numbers and whether the change was kept.

[^request]: repo:src/rs/vertebra-py/src/request.rs::Request — `path` getter
[^wire-str]: repo:src/rs/vertebra-py/src/headers.rs::wire_str
[^snapshot-path]: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot — `path_bytes`, `path`
