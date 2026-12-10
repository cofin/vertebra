---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t03"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Remove verified Rust dead code in databricks, db2, and mssql crates"
description: "Delete unused BinaryWriter.write_set_begin, BinaryReader.read_set_begin, UpstreamRowStream.with_columns, and bulk_load_batches."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-databricks/src/thrift_proto.rs:176-195"
  - "src/rs/vertebra-databricks/src/thrift_proto.rs:334-355"
  - "src/rs/vertebra-db2/src/streaming.rs:77-115"
  - "src/rs/vertebra-mssql/src/transport.rs:1-20"
  - "src/rs/vertebra-mssql/src/transport.rs:452-485"
files:
  - src/rs/vertebra-databricks/src/thrift_proto.rs
  - src/rs/vertebra-db2/src/streaming.rs
  - src/rs/vertebra-mssql/src/transport.rs
tests: []
estimated_loc: 40
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-databricks-thrift
    resource: src/rs/vertebra-databricks/src/thrift_proto.rs
    title: "Databricks Thrift binary writer and reader"
  - id: src-db2-streaming
    resource: src/rs/vertebra-db2/src/streaming.rs
    title: "Db2 Arrow streaming adapter"
  - id: src-mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "MSSQL TDS transport and bulk load"
tags:
  - dead-code
  - rust
  - database
completed_at: 2026-12-09T23:36:30Z
blocked_reason: null
---

# Task t03: Remove Rust Dead Code in Databricks, DB2, and MSSQL Crates

## Objective & Scope Boundary

Remove four verified unused Rust methods across three database extension crates for `REQ-13`: `write_set_begin` and `read_set_begin` in `thrift_proto.rs` [^src-databricks-thrift], `with_columns` on `UpstreamRowStream` [^src-db2-streaming], and `bulk_load_batches` in `transport.rs` [^src-mssql-transport]. Keep `bulk_load_stream`, `write_list_begin`, `read_list_begin`, and `UpstreamRowStream` `new`/`open` unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_proto.rs:176-195` — `BinaryWriter` collection header methods including `write_set_begin`.
- `src/rs/vertebra-databricks/src/thrift_proto.rs:334-355` — `BinaryReader` collection header methods including `read_set_begin`.
- `src/rs/vertebra-db2/src/streaming.rs:77-115` — `UpstreamRowStream` constructors including unused `with_columns`.
- `src/rs/vertebra-mssql/src/transport.rs:1-20` — `RecordBatch` import used only by `bulk_load_batches`.
- `src/rs/vertebra-mssql/src/transport.rs:452-485` — unused `bulk_load_batches` wrapper above live `bulk_load_stream`.

## Contracts & Edge Cases

- In `src/rs/vertebra-databricks/src/thrift_proto.rs`, delete `BinaryWriter` method `write_set_begin` (lines 183–186) and `BinaryReader` method `read_set_begin` (lines 342–348). Note that `skip_value` already calls `read_list_begin` for both lists and sets.
- In `src/rs/vertebra-db2/src/streaming.rs`, delete `UpstreamRowStream` method `with_columns` (lines 93–103).
- In `src/rs/vertebra-mssql/src/transport.rs`, delete `bulk_load_batches` (lines 458–470) and remove the unused `RecordBatch` import at line 10. Update the doc comment on `bulk_load_stream` (line 473) to avoid a broken rustdoc intra-doc link to `RecordBatch`.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Databricks Thrift codec intact | `cargo test -p vertebra-databricks` | All Thrift binary codec and skip tests pass with zero warnings. |
| DB2 row stream intact | `cargo test -p vertebra-db2` | All streaming export tests pass with zero warnings. |
| MSSQL bulk load stream intact | `cargo test -p vertebra-mssql` | All TDS transport and bulk load tests pass with zero warnings. |

## Verification

Run targeted Rust tests and Clippy:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks -p vertebra-db2 -p vertebra-mssql -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-databricks -p vertebra-db2 -p vertebra-mssql --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] `write_set_begin`, `read_set_begin`, `with_columns`, and `bulk_load_batches` are deleted.
- [ ] Unused `RecordBatch` import and doc link in `vertebra-mssql/src/transport.rs` are cleaned up.
- [ ] Targeted `cargo test` and `cargo clippy -- -D warnings` pass with zero warnings.

[^src-databricks-thrift]: `src/rs/vertebra-databricks/src/thrift_proto.rs` — Databricks Thrift binary writer and reader.
[^src-db2-streaming]: `src/rs/vertebra-db2/src/streaming.rs` — Db2 Arrow streaming adapter.
[^src-mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs` — MSSQL TDS transport and bulk load.
