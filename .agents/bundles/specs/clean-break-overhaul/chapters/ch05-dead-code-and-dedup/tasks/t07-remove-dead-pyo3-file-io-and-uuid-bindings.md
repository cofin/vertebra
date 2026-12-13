---
type: Task
id: "ch05:t07"
chapter_id: ch05-dead-code-and-dedup
title: "Remove dead _vertebra bindings stream_file_chunks, FileRangeError, and UUID string wrappers"
description: "Delete uncalled PyO3 bindings stream_file_chunks, FileRangeError, uuid4_str, uuid4_hex, and uuid7_str from vertebra-py while preserving read_file_range_sync and vertebra-core::id."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch05:t02"
read_set:
  - "src/rs/vertebra-py/src/file_io.rs:1-89"
  - "src/rs/vertebra-py/src/text.rs:150-218"
  - "src/rs/vertebra-py/src/lib.rs:140-170"
files:
  - src/rs/vertebra-py/src/file_io.rs
  - src/rs/vertebra-py/src/text.rs
  - src/rs/vertebra-py/src/lib.rs
tests:
  - src/rs/vertebra-py/src/file_io.rs
estimated_loc: 90
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: d97f15e5
sources:
  - id: py-file-io
    resource: "repo:src/rs/vertebra-py/src/file_io.rs::stream_file_chunks"
    title: "Unused stream_file_chunks binding and FileRangeError"
  - id: py-text
    resource: "repo:src/rs/vertebra-py/src/text.rs::uuid4_str"
    title: "Unused UUID string PyO3 bindings"
  - id: py-lib
    resource: "repo:src/rs/vertebra-py/src/lib.rs::populate_vertebra_module"
    title: "PyO3 module registrations"
tags:
  - pyo3
  - dead-code
  - rust
---

# ch05:t07 — Remove Dead `_vertebra` Bindings `stream_file_chunks`, `FileRangeError`, and UUID String Wrappers

## Objective & Scope Boundary

Delete five dead PyO3 surfaces in `vertebra-py`: `file_io::stream_file_chunks`, `file_io::FileRangeError`, `text::uuid4_str`, `text::uuid4_hex`, and `text::uuid7_str` (and confirm `transport::submit_results` is already removed from `lib.rs` after `ch01:t19`)[^py-file-io][^py-text][^py-lib].

Preserve `file_io::read_file_range_sync` (called by `response.rs`, `asgi/protocol.rs`, `wsgi/input.rs`, and `rsgi/http.rs`), `text::{uuid4_u128, uuid7_u128, nanoid_generate}`, and `vertebra-core::id::{uuid4_str, uuid4_hex, uuid7_str}` (used by `vertebra-bigquery`). Stub updates and rebuild happen in `ch05:t08`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/file_io.rs:1-89` — `FileRangeError`, `read_file_range_sync`, and `stream_file_chunks`.
- `src/rs/vertebra-py/src/text.rs:150-218` — `uuid4_u128`, `uuid4_str`, `uuid4_hex`, `uuid7_u128`, `uuid7_str`, and `register`.
- `src/rs/vertebra-py/src/lib.rs:140-170` — `stream_file_chunks` and `submit_results` module registrations.

## Contracts & Edge Cases

- **`src/rs/vertebra-py/src/file_io.rs`**:
  - Delete `pub enum FileRangeError`, `impl From<std::io::Error> for FileRangeError`, `pub fn stream_file_chunks`, and unused `pyo3` imports.
  - Retain `pub fn read_file_range_sync(path: &str, start: Option<u64>, end: Option<u64>) -> std::io::Result<bytes::Bytes>` and add a unit test covering full-file and sub-range reads.
- **`src/rs/vertebra-py/src/text.rs`**:
  - Delete `uuid4_str`, `uuid4_hex`, `uuid7_str` functions and their three `m.add_function(wrap_pyfunction!(...))` lines in `register`.
  - Keep `uuid4_u128`, `uuid7_u128`, `nanoid_generate`, and all text helpers intact.
- **`src/rs/vertebra-py/src/lib.rs`**:
  - Remove `m.add_function(wrap_pyfunction!(file_io::stream_file_chunks, m)?)?;` and verify `transport::submit_results` is absent.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| `read_file_range_sync` behavior | `src/rs/vertebra-py/src/file_io.rs` | Full read and bounded `(Some(start), Some(end))` range read return exact bytes. |
| `vertebra-py` compile & tests | `src/rs/vertebra-py/` | `cargo test -p vertebra-py` and Clippy pass with zero dead-code warnings. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] `stream_file_chunks`, `FileRangeError`, `uuid4_str`, `uuid4_hex`, and `uuid7_str` are deleted from `vertebra-py`.
- [ ] `read_file_range_sync` and `vertebra-core::id` remain intact and tested.
- [ ] `cargo test -p vertebra-py` and Clippy pass cleanly.
