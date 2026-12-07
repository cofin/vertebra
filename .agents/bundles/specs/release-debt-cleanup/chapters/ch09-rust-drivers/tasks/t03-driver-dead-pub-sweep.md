---
type: Task
id: "ch09-rust-drivers:t03"
chapter_id: ch09-rust-drivers
title: "Delete dead pub items in five driver crates"
description: "Remove dead pub items in vertebra-mysql, vertebra-mssql, vertebra-oracle, vertebra-spanner, and vertebra-db, keeping the MySQL CAP_* constants."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-mysql/src/client.rs::decode_mysql_value"
  - "src/rs/vertebra-mssql/src/codecs.rs::first_row_to_py_dict"
  - "src/rs/vertebra-mssql/src/codecs.rs::query_result_to_py_envelope"
  - "src/rs/vertebra-mssql/src/codecs.rs::query_result_to_py_rows_and_cols"
  - "src/rs/vertebra-oracle/src/client.rs::rollback_with_timeout"
  - "src/rs/vertebra-mysql/src/protocol.rs"
  - "src/rs/vertebra-oracle/src/cursor.rs::OracleOutBindVar"
files:
  - "src/rs/vertebra-mysql/src/client.rs"
  - "src/rs/vertebra-mssql/src/arrow_export.rs"
  - "src/rs/vertebra-mssql/src/bulk_load.rs"
  - "src/rs/vertebra-mssql/src/client.rs"
  - "src/rs/vertebra-mssql/src/codecs.rs"
  - "src/rs/vertebra-mssql/src/config.rs"
  - "src/rs/vertebra-oracle/src/client.rs"
  - "src/rs/vertebra-oracle/src/config.rs"
  - "src/rs/vertebra-spanner/src/client.rs"
  - "src/rs/vertebra-db/src/postgres/mod.rs"
tests:
  - "src/rs/vertebra-mysql/tests/wire_conformance.rs"
  - "src/rs/vertebra-mssql/tests/tds_wire_loopback.rs"
  - "src/rs/vertebra-spanner/tests/spanner_wire_tests.rs"
estimated_loc: 320
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 00a03061
last_verified_commit: 19dc7258
verification_evidence: "cargo fmt/check/clippy + wire_conformance/tds_wire_loopback tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - mysql
  - mssql
  - oracle
  - dead-code
---

# Delete dead pub items in five driver crates

## Objective & Scope Boundary

Delete the dead `pub` items the scout found in mysql (11), mssql (7), oracle (4), spanner (1), and db (1) (finding 7) [^scout]. Class `equivalent`. The `files:` list holds every file with a confirmed dead item; a further find during execution goes to `/flow:revise`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/client.rs::decode_mysql_value`
- `src/rs/vertebra-mssql/src/codecs.rs::first_row_to_py_dict`
- `src/rs/vertebra-mssql/src/codecs.rs::query_result_to_py_envelope`
- `src/rs/vertebra-mssql/src/codecs.rs::query_result_to_py_rows_and_cols`
- `src/rs/vertebra-oracle/src/client.rs::rollback_with_timeout`
- `src/rs/vertebra-mysql/src/protocol.rs`

## Contracts & Edge Cases

- Delete these 13 items. Each had only its definition as a hit for `git grep -n -w -F <name> -- src tools docs .agents` at plan time, across every `pub` item in the five crates:
  - `vertebra-mysql/src/client.rs`: `decode_mysql_value` (callers use `decode_mysql_value_with_meta`), `DecodedResultSet::into_execute_with_description_py`.
  - `vertebra-mssql`: `codecs.rs::first_row_to_py_dict`, `query_result_to_py_envelope`, `query_result_to_py_rows_and_cols`; `arrow_export.rs::open_mssql_shm_stream_writer`; `bulk_load.rs::record_batch_to_param_rows`; `client.rs::MssqlClient::load_from_arrow_batches`; `config.rs::MssqlIsolationLevel::as_tsql`.
  - `vertebra-oracle`: `client.rs::OracleWorkerHandle::rollback_with_timeout`, `config.rs::NativeOracleConfig::connect_timeout_secs`.
  - `vertebra-spanner/src/client.rs::SpannerClientConfig::format_database_uri`.
  - `vertebra-db/src/postgres/mod.rs::PoolerMode::effective_statement_cache_capacity`.
- No dead item in these crates is named in `.agents/bundles/knowledge/**` or `docs/**`.
- Re-run the grep for each item at start and confirm a clean `--all-targets` compile; keep any item that gained a caller. Delete nothing beyond this list.
- `#[pyfunction]`, `#[pyclass]`, and `#[pymethods]` items are Python surface; keep them even with one Rust hit. The scan also matched the `OracleOutBindVar` setters `set_type_code` and `set_outconverter` in `vertebra-oracle/src/cursor.rs`; they stay.
- Keep the nine `CAP_*` constants in `vertebra-mysql/src/protocol.rs` as protocol documentation.
- Keep `_assert_client_send_sync` and `_assert_session_future_send` in `vertebra-mssql`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Crates compile | `cargo check --all-targets` on five crates | Exit `0`. |
| MySQL wire tests | `--test wire_conformance` | Pass. |
| Stubs | `stubtest` for `_mysql`, `_mssql`, `_oracle`, `_spanner` | Pass after `make dev-ext`. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mysql -p vertebra-mssql -p vertebra-oracle -p vertebra-spanner -p vertebra-db --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --test wire_conformance --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql --test tds_wire_loopback --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Every deleted item had one repo-wide hit before deletion.
- `CAP_*` constants and compile-time assertions remain.
- Stubtest passes for the four touched extensions.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
