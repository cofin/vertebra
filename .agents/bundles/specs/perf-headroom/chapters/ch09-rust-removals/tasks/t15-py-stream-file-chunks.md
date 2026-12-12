---
type: Task
id: "perf-headroom:ch09:t15"
chapter_id: ch09-rust-removals
title: Remove stream_file_chunks
description: Delete the unreferenced _vertebra.stream_file_chunks function, its registration and stub entry, and the unused FileRangeError enum in the same file.
status: stable
state: pending
priority: P3
verification_strategy: static_check
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-py/src/file_io.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
files:
  - src/rs/vertebra-py/src/file_io.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests: []
estimated_loc: 75
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-file-io
    resource: repo:src/rs/vertebra-py/src/file_io.rs
    title: "File range helpers"
  - id: py-lib
    resource: repo:src/rs/vertebra-py/src/lib.rs
    title: "_vertebra function registrations"
  - id: py-stub
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "_vertebra type stub"
tags: [cleanup, pyo3, stubs]
---

# ch09:t15 — Remove stream_file_chunks

## Objective & Scope Boundary

`_vertebra.stream_file_chunks` reads a file range into a list of chunks, but no Python module, test, tool, document, or extension looks it up (R9.4).[^py-file-io][^py-stub] The Rust file paths call `read_file_range_sync` instead, which stays. `FileRangeError` in the same file has no user at all and goes with it.

`_vertebra.pyi` has no `from __future__ import annotations` line, so the annotation rule needs no edit.

## Bounded Read Manifest

- `file_io.rs`: `FileRangeError`, `impl From<std::io::Error> for FileRangeError`, `read_file_range_sync`, `stream_file_chunks`, and the `use` lines.
- `lib.rs`: the `m.add_function(wrap_pyfunction!(file_io::stream_file_chunks, m)?)?;` line.[^py-lib]
- `_vertebra.pyi`: the `"stream_file_chunks"` entry in `__all__` and the `def stream_file_chunks(...)` stub.

## Contracts & Edge Cases

Removal search before the edit, from the repository root:

```bash
grep -rn --exclude-dir=target 'stream_file_chunks\|FileRangeError' src/rs src/py tools docs .agents/bundles/knowledge .agents/bundles/product
```

Allowed hits: the definitions in `file_io.rs`, the registration in `lib.rs`, the two stub lines, and the inventory line in `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, which ch09:t19 rewrites. A hit as a quoted string anywhere in `src/py` or `src/rs` outside these stops the task.

Edits:

- Delete `FileRangeError` with its `From` impl, and `stream_file_chunks`.
- Delete the registration line in `lib.rs`.
- Delete the `__all__` entry and the stub in `_vertebra.pyi`.
- Drop imports that become unused (`PyIOError`, `PyValueError`, `PyBytes`, `PyList`, `pyo3::prelude::*`).
- The module doc becomes "File range helpers for range responses."
- `read_file_range_sync` keeps its signature; `asgi/protocol.rs`, `rsgi/http.rs`, `response.rs`, and `wsgi/input.rs` call it.

## Test Matrix

No test calls the removed function. Stubtest is the test: it fails if the stub and the module disagree.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-py --all-targets -- -D warnings)
uv run --no-sync maturin develop --uv -r
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi
uv run --no-sync pytest src/py/tests/unit/server -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

## Acceptance Criteria

- Every Verification command passes.
- The removal search returns only the knowledge line.

[^py-file-io]: repo:src/rs/vertebra-py/src/file_io.rs
[^py-lib]: repo:src/rs/vertebra-py/src/lib.rs
[^py-stub]: repo:src/py/vertebra/_vertebra.pyi
