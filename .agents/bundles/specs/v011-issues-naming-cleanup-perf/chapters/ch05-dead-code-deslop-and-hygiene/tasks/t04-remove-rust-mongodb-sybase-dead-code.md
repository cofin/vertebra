---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t04"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Remove verified Rust dead code in mongodb and sybase crates"
description: "Delete unused raw_bson_ref_to_py, bson_to_py, open_sybase_shm_writer, and TokenStreamReader.packet_stream_mut."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-mongodb/src/bson_decode.rs:220-255"
  - "src/rs/vertebra-mongodb/src/bson_decode.rs:365-390"
  - "src/rs/vertebra-sybase/src/arrow_export.rs:415-455"
  - "src/rs/vertebra-sybase/src/tds/tokens.rs:285-315"
files:
  - src/rs/vertebra-mongodb/src/bson_decode.rs
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/tds/tokens.rs
tests: []
estimated_loc: 35
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-mongo-bson
    resource: src/rs/vertebra-mongodb/src/bson_decode.rs
    title: "MongoDB BSON-to-Python decoders"
  - id: src-sybase-arrow
    resource: src/rs/vertebra-sybase/src/arrow_export.rs
    title: "Sybase Arrow SHM exporter"
  - id: src-sybase-tokens
    resource: src/rs/vertebra-sybase/src/tds/tokens.rs
    title: "Sybase TDS 5.0 token stream reader"
tags:
  - dead-code
  - rust
  - mongodb
  - sybase
completed_at: 2026-12-09T23:33:43Z
blocked_reason: null
---

# Task t04: Remove Rust Dead Code in MongoDB and Sybase Crates

## Objective & Scope Boundary

Remove four verified unused Rust functions and methods from `REQ-13`: `raw_bson_ref_to_py` and `bson_to_py` [^src-mongo-bson], `open_sybase_shm_writer` [^src-sybase-arrow], and `packet_stream_mut` on `TokenStreamReader` [^src-sybase-tokens]. Preserve internal depth-limited helpers `raw_bson_ref_to_py_depth`, `bson_to_py_depth`, `raw_document_to_py_dict`, and `document_to_py_dict`.

## Bounded Read Manifest

- `src/rs/vertebra-mongodb/src/bson_decode.rs:220-255` — unused `raw_bson_ref_to_py` beside live `raw_document_to_py_dict` and `raw_bytes_to_py_dict`.
- `src/rs/vertebra-mongodb/src/bson_decode.rs:365-390` — unused `bson_to_py` beside live `document_to_py_dict`.
- `src/rs/vertebra-sybase/src/arrow_export.rs:415-455` — unused `open_sybase_shm_writer` above live `SybaseArrowStreamExporter`.
- `src/rs/vertebra-sybase/src/tds/tokens.rs:285-315` — `TokenStreamReader` methods including unused `packet_stream_mut`.

## Contracts & Edge Cases

- In `src/rs/vertebra-mongodb/src/bson_decode.rs`, delete `pub fn raw_bson_ref_to_py` (lines 225–232) and `pub fn bson_to_py` (lines 369–376). Keep all recursive `*_depth` and `*_to_py_dict` functions intact.
- In `src/rs/vertebra-sybase/src/arrow_export.rs`, delete `pub fn open_sybase_shm_writer` (lines 418–424). Keep `DEFAULT_SYBASE_ARROW_SHM_CAPACITY`, `SYBASE_SHM_PREFIX`, and `encode_schema_ipc_frame` because `SybaseArrowStreamExporter` uses them.
- In `src/rs/vertebra-sybase/src/tds/tokens.rs`, delete `pub fn packet_stream_mut` (lines 297–300).

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| MongoDB BSON decode intact | `cargo test -p vertebra-mongodb` | Document and raw bytes decode tests pass with zero dead-code warnings. |
| Sybase Arrow export and TDS tokens intact | `cargo test -p vertebra-sybase` | Arrow SHM exporter and TDS token reader tests pass with zero warnings. |

## Verification

Run targeted Rust tests and Clippy:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -p vertebra-sybase -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -p vertebra-sybase --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] `raw_bson_ref_to_py`, `bson_to_py`, `open_sybase_shm_writer`, and `packet_stream_mut` are deleted.
- [ ] Live BSON document decoders and Sybase Arrow SHM exporter remain unchanged.
- [ ] Targeted `cargo test` and `cargo clippy -- -D warnings` pass with zero warnings.

[^src-mongo-bson]: `src/rs/vertebra-mongodb/src/bson_decode.rs` — MongoDB BSON-to-Python decoders.
[^src-sybase-arrow]: `src/rs/vertebra-sybase/src/arrow_export.rs` — Sybase Arrow SHM exporter.
[^src-sybase-tokens]: `src/rs/vertebra-sybase/src/tds/tokens.rs` — Sybase TDS 5.0 token stream reader.
