---
type: Task
id: "ch08-rust-runtime:t02"
chapter_id: ch08-rust-runtime
title: "Delete dead vertebra-http and vertebra-py pub items"
description: "Remove vertebra-http server builder methods and vertebra-py error converters that have no caller, plus any further zero-reference pub items in the listed files."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/server.rs::ServerState::with_http3_port"
  - "src/rs/vertebra-http/src/server.rs::ServerState::with_ws_config"
  - "src/rs/vertebra-py/src/errors.rs::db_error_to_py"
  - "src/rs/vertebra-py/src/errors.rs::transport_error_to_py"
  - "src/rs/vertebra-http/src/webtransport.rs::recv_chunk"
  - "src/rs/vertebra-http/src/compression.rs::ResponseCodec::as_header_str"
  - "src/rs/vertebra-py/src/file_io.rs::stat_file_range_sync"
files:
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/webtransport.rs
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-py/src/errors.rs
  - src/rs/vertebra-py/src/file_io.rs
tests:
  - src/rs/vertebra-http/tests/it/server.rs
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 2f7904ce
verification_evidence: "cargo check/test vertebra-http 204+20 passed + vertebra-py exit 0, stubtest _vertebra pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 2f7904ce
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 1)"
tags:
  - rust
  - dead-code
  - vertebra-http
  - pyo3
---

# Delete dead vertebra-http and vertebra-py pub items

## Objective & Scope Boundary

Delete pub items in vertebra-http and vertebra-py that have no caller [^scout-rust-runtime]. Class: `equivalent`. `dispatcher/shm.rs::dispatch_shm` belongs to `t04`; `sse.rs` items belong to `t05`. `server.rs::run_with_collector` is named in `domains/http/server-and-dispatch.md`, so `t23` owns it under PA-36.

## Bounded Read Manifest

- `server.rs`: `ServerState::with_http3_port`, `ServerState::with_ws_config`.
- vertebra-py `errors.rs`: `db_error_to_py`, `transport_error_to_py`.
- `webtransport.rs::recv_chunk`, `compression.rs::ResponseCodec::as_header_str`, vertebra-py `file_io.rs::stat_file_range_sync`.

## Contracts & Edge Cases

- Delete exactly these items. Each had only its definition as a hit for `git grep -n -w -F <name> -- src tools docs .agents` at plan time, across every `pub` item in `server.rs`, `webtransport.rs`, `routing.rs`, `compression.rs`, vertebra-py `errors.rs`, and `file_io.rs`: `with_http3_port`, `with_ws_config`, `db_error_to_py`, `transport_error_to_py`, `recv_chunk`, `as_header_str`, `stat_file_range_sync`.
- Re-run the grep for each item at start. If an item gained a caller, keep it and record it in `verification_evidence`.
- `run_with_collector` stays in this task; `t23` deletes it.
- Delete nothing beyond this list. A further dead item found during execution goes to `/flow:revise`, not into this task or `t23`.
- In vertebra-py, never delete a `#[pyfunction]`, `#[pyclass]`, or `#[pymethods]` member: those reach Python through `lib.rs` registrations and `_vertebra.pyi`.
- `routing.rs` has no dead `pub` item; its FNV-1a route hash and constants stay because `_router.py` mirrors them.
- vertebra-py is a PyO3 crate: run `make dev-ext EXT=core` and the `_vertebra` stubtest before any Python test.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Crates build | `cargo check -p vertebra-http --all-targets`, `cargo check -p vertebra-py` | Exit `0`. |
| Server tests | `cargo test -p vertebra-http --test it server` | Pass. |
| Stub unchanged | `mypy.stubtest vertebra._vertebra` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it server --quiet
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
```

## Acceptance Criteria

- The seven listed items are gone, and each had only its definition as a hit.
- `run_with_collector` still exists.
- No PyO3-exported symbol changes; stubtest passes.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 1).
