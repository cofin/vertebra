---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch09-rust-drivers
parent_flow: release-debt-cleanup
title: "Rust Driver Crates"
description: "Remove dead items, boilerplate, and cross-crate copies from the twelve Rust driver crates, then split their oversize files along the scout seams."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch08-rust-runtime
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
current_task: null
last_verified_checkpoint: 663f8de1
last_reviewed_commit: 663f8de1
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T03:04:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
tags:
  - cleanup
  - rust
  - drivers
  - pyo3
  - postgres
  - resp
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification, requirements R1-R9, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and Makefile targets"
  - id: db-cargo
    resource: src/rs/vertebra-db/Cargo.toml
    title: "vertebra-db Cargo features that gate Arrow and PyO3 code"
  - id: pg-session
    resource: src/rs/vertebra-postgres/src/session/mod.rs
    title: "PostgresConnection and SessionHandle module root"
  - id: resp-client
    resource: src/rs/vertebra-resp/src/client.rs
    title: "RespEngine and the shared py_helpers module"
  - id: mysql-lib
    resource: src/rs/vertebra-mysql/src/lib.rs
    title: "vertebra._mysql module registration including MySQLWireTestServer"
  - id: makefile
    resource: Makefile
    title: "dev-ext, stubtest, and wheel-check targets"
---

# Rust Driver Crates (`ch09-rust-drivers`)

<!-- truth: start -->
- Scope is `src/rs/vertebra-{postgres,oracle,mysql,spanner,db,resp,mssql,bigquery,sqlite,duckdb,valkey,redis}/`: 12 crates, about 129K production and 55K test lines [^scout].
- Every Python-visible name, argument, and pyclass `name=` stays the same unless a register row covers the change [^root-spec].
- PA-22 (`t30`, poison recovery), PA-24 (`t31`–`t32`, shared Redis and Valkey bodies), and PA-25 (`t33`, MySQL test server feature) are approved (`state: pending`) [^root-spec].
- Shared code hoisted into `vertebra-db` sits behind its existing features: Arrow decode under `arrow-ffi`, Python helpers under `pyo3` [^db-cargo].
- On `vertebra-db`, Redis enables `pyo3` and `rustls-provider`, Valkey enables `pyo3`, and `vertebra-resp` enables `rustls-provider` plus `pyo3` through its own `pyo3` feature. None of the three enables `arrow-ffi` or `arrow-shm`, so they never compile Arrow [^db-cargo].
- Shared helpers on the Postgres row path stay generic and monomorphized; no `dyn` dispatch is added per row [^product-guidelines].
- File splits are pure moves and run after every logic cut on the same file [^root-spec].
- A shared dialect-aware SQL lexer is out of scope; only identical `strip_leading_sql_comments` bodies merge [^root-spec].
- Rust edits run `make dev-ext EXT=<name>` before Python tests and keep `mypy.stubtest` green for that module [^makefile].
- Each task runs a targeted `cargo test -p <crate>`; `make rs-test` and the `*-wheel-check` targets run at `/flow:finish` [^workflow].
<!-- truth: end -->

## 1. Specification, Context & Provenance

The driver crates grew one engine at a time. Each crate carries its own copy of Arrow decode, cursor glue, and small utilities, and the Postgres crate repeats one response loop four times [^scout]. This chapter removes dead items and copies, puts shared glue in `vertebra-db` and `vertebra-resp`, and splits files above 2,300 lines.

This chapter depends on `ch08-rust-runtime` (serializing `ch08:t07`'s import fix in `vertebra-postgres/src/cloud/material.rs` before `ch09:t02` and guaranteeing `ch01:t20`'s baseline precedes Rust driver edits). Chapter `ch08-rust-runtime` shares PA-22 and owns the runtime crates; this chapter applies PA-22 only inside `vertebra-postgres`.

### 1.1 Chapter Scope & Deliverables

- Dead `pub` items and compatibility aliases removed in `vertebra-{postgres,resp,mysql,mssql,oracle,spanner,db}`.
- One `mark_closed` error helper, one generic response loop, and cached `codec_ctx: Arc<CodecContext>` in `vertebra-postgres/src/session.rs` [^pg-session].
- Shared Arrow IPC decode, Python bytes extraction, small utilities, and cursor guard in `vertebra-db`.
- Shared Redis and Valkey command bodies next to `vertebra-resp/src/client.rs::py_helpers` (approved PA-24) [^resp-client].
- `MySQLWireTestServer` behind a Cargo feature in `vertebra-mysql/src/lib.rs` (approved PA-25) [^mysql-lib].
- Pure-move splits of `vertebra-postgres/src/{session,arrow,portal,copy}.rs`, `vertebra-oracle/src/{cursor,client}.rs`, `vertebra-duckdb/src/lib.rs`, `vertebra-sqlite/src/py_client.rs`, and the Spanner and MSSQL `lib.rs` files.

### 1.2 Relevant Knowledge

- [Product Guidelines](../../../../product/product-guidelines.md)[^product-guidelines] set the naming and hot-path rules.
- [Project Workflow](../../../../knowledge/workflow.md)[^workflow] defines the Fast Chapter Gate.
- Project skills `pyo3-bridge` and `review-*` apply. Rust `//` comments stay allowed.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Chapter Requirements

| ID | Requirement | Root |
| --- | --- | --- |
| C1 | Delete dead `pub` items, compatibility type aliases, and unneeded `#[allow(dead_code)]`. | R4 |
| C2 | Replace hand-written `mark_closed(); return Err(..)` blocks with one helper and collapse the four Postgres response loops. | R3 |
| C3 | Wrap every Postgres `SessionHandle` lock in one method; then apply PA-22 recovery. | R3, PA-22 |
| C4 | Remove `.unwrap()` on Python attribute reads in `python_values.rs`. | R1 |
| C5 | Hoist Arrow decode, bytes extraction, `civil_from_days`, shm names, identical comment strippers, `lock_state`, and the two identical cursor-guard pairs into `vertebra-db`. | R3 |
| C6 | Share non-I/O members of sync and async cursor twins through a core struct. | R3 |
| C7 | Share Redis and Valkey command bodies over `vertebra-resp` and keep each Python signature. | R3, PA-24 |
| C8 | Gate `MySQLWireTestServer` behind a Cargo feature enabled in dev builds. | PA-25 |
| C9 | Normalize Rust pyclass struct names and SQLite error construction. | R5 |
| C10 | Split oversize files along the scout seams as pure moves. | R6 |
| C11 | Audit the areas the scout did not reach and cut R1-R4 debt inside the keep list. | R1-R4 |
| C12 | Sync docs, knowledge chapters, and `CHANGELOG.md`. | R9 |

### 2.2 Shared Contracts

- `PostgresConnection::close_on_err` (new, `session.rs`): takes a `Result<T, PostgresError>`, calls `mark_closed` on `Err`, and returns the result unchanged. Marked `#[inline]`.
- `vertebra_db::arrow_ffi::decode_arrow_ipc` and `decode_arrow_ipc_or_vtbarrow` (new, feature `arrow-ffi`): return `Result<ArrowFfiInput, String>`. Empty input returns an empty schema. `arrow-ipc` becomes an optional dependency enabled by `arrow-ffi`.
- `vertebra_db::py_bytes` (new module, feature `pyo3`): `copy_bytes_like` reads `bytes` and `bytearray`; `copy_contiguous_buffer` reads a C-contiguous `PyBuffer<u8>`. No Arrow types.
- `vertebra_db::py_cursor` (feature `pyo3`, no Arrow types) gains `lock_state<S>`, `BufferedExecutingGuard` (MySQL and Oracle; non-attaching `Drop`), and `CursorResultState` plus `AttachingExecutingGuard<S>` (BigQuery and Spanner; `Drop` clears under `Python::attach`). DuckDB and SQLite keep local guards. Guards that can drop on a Tokio worker thread never attach.
- Each driver keeps its own error type, error messages, and source-type order at the call site.

### 2.3 Keep List

- `// SAFETY:` comments, error-code glosses, and all `unsafe` blocks at capsule and Arrow FFI boundaries.
- `mark_closed()` on protocol decode errors; only its spelling changes.
- RAII `.expect("… armed")` on `Option::take` in Postgres guards.
- `_assert_client_send_sync` and `_assert_session_future_send` with `allow(dead_code)` in `vertebra-mssql`.
- `#[allow(deprecated)]` in `vertebra-bigquery/src/arrow_ipc.rs`.
- Per-engine savepoint identifier rules and error-code mapping tables.
- `validate_set_options` in `vertebra-redis/src/py_client.rs`.
- One `*_COMPLETION_DRAINER_ATTR` constant per extension.
- The nine `CAP_*` constants in `vertebra-mysql/src/protocol.rs`.
- Existing shared `vertebra-db` pieces: `BufferedCursorState`, `build_description_7tuple`, `resolve_db_exceptions`, `BrokerPoolRegistry`, `next_shm_name`.

### Non-Goals / Out-of-Scope

- A dialect-aware SQL lexer (scout finding 14). Only identical `strip_leading_sql_comments` bodies merge in `t11`.
- Macro-generating `*_COMPLETION_DRAINER_ATTR`; one constant per cdylib reads clearer than a macro.
- Adding `validate_set_options` to Valkey; that is a parity feature.
- Merging `redis_hash_slot` and `valkey_hash_slot` Python signatures.
- Typed error enums replacing `Result<_, String>`.
- Cross-crate `macro_rules!` generators for sync and async twins; twins share core structs or crate-local helpers.
- Runtime crates `vertebra-{core,http,py,bundler,storage}`; they belong to `ch08-rust-runtime`.

### Failure Modes / Invariants

| Case | Required handling |
| --- | --- |
| A "dead" symbol is used only by a bench, macro, or `tests/` file | Keep it, or move the test onto a live symbol; compile with `--all-targets` before deleting. |
| A hoisted helper needs Arrow | Gate it on `arrow-ffi`; never on `pyo3` alone. |
| Two "duplicate" bodies differ in empty-input or source-type handling | Keep the difference at the call site so behavior is unchanged. |
| The shared Postgres loop adds a call per row | Make it generic over the sink; reject `&mut dyn` sinks. |
| A split creates a `pub(crate)` visibility gap | Widen to `pub(super)` or `pub(crate)` only; never to `pub`. |
| `make dev-ext` stubtest fails after a rename | The pyclass `name=` changed by mistake; restore it. |
| Postgres bench regresses beyond the `make bench-check` threshold | Revert the task commit and mark it `blocked` with the measurement. |

## 3. Documentation & OKF Knowledge Plan

`[4/4 targets documented]`

| Target | Task | Change |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/postgres-native-driver.md` and `postgres-limitations.md` | `t34` | Point to the new `session/`, `arrow/`, `portal/`, and `copy/` paths. |
| `.agents/bundles/knowledge/domains/data/{database-drivers-and-dialers,database-driver-limitations,sqlite-limitations}.md` and `decisions/adr-006-native-cursor-and-connection-scoped-leases.md` | `t34` | Point to the new Oracle, DuckDB, and SQLite paths and the shared `vertebra-db` helpers. |
| `CHANGELOG.md` | `t30`, `t31`, `t32`, `t33` | One entry per approved register row. |
| `CHANGELOG.md` | `t34` | One internal entry for the shared `vertebra-db` helpers. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| C1 | `t01`, `t02`, `t03` |
| C2 | `t04`, `t05`, `t06` |
| C3 | `t07`, `t30` |
| C4 | `t08` |
| C5 | `t09`, `t10`, `t11`, `t12` |
| C6 | `t13`, `t14`, `t15` |
| C7 | `t31`, `t32` |
| C8 | `t33` |
| C9 | `t16`, `t17`, `t18` |
| C10 | `t22` to `t29` |
| C11 | `t19`, `t20`, `t21` |
| C12 | `t34` |

## 5. Implementation Plan

- [x] [8a5b88ba] ch09-rust-drivers:t01 — Delete `Valkey*` aliases and dead `vertebra-resp` items (tasks/t01-resp-aliases-and-dead-items.md)
- [x] [db870ac4] ch09-rust-drivers:t02 — Delete Postgres compatibility aliases and dead items (tasks/t02-postgres-aliases-and-dead-items.md)
- [x] [00a03061] ch09-rust-drivers:t03 — Delete dead `pub` items in five driver crates (tasks/t03-driver-dead-pub-sweep.md)
- [x] [da2f301d] ch09-rust-drivers:t04 — Add `close_on_err` and use it in `session.rs` (tasks/t04-postgres-session-close-on-err.md)
- [x] [15b81ec6] ch09-rust-drivers:t05 — Use `close_on_err` in portal, copy, and pipeline (tasks/t05-postgres-close-on-err-portal-copy-pipeline.md)
- [x] [0fe78577] ch09-rust-drivers:t06 — Collapse the four Postgres response loops (tasks/t06-postgres-shared-response-loop.md)
- [x] [3e312b5d] ch09-rust-drivers:t07 — Route Postgres session and pool locks through one method (tasks/t07-postgres-lock-helpers.md)
- [x] [990c89a2] ch09-rust-drivers:t08 — Replace Python attribute unwraps in `python_values.rs` (tasks/t08-postgres-python-values-unwraps.md)
- [x] [fbcbbc75] ch09-rust-drivers:t09 — Hoist Arrow IPC and VTBARROW decode into `vertebra-db` (tasks/t09-db-arrow-ipc-decode.md)
- [x] [651a7ec1] ch09-rust-drivers:t10 — Hoist Python bytes and buffer extraction into `vertebra-db` (tasks/t10-db-python-bytes-helpers.md)
- [x] [434534c0] ch09-rust-drivers:t11 — Dedupe `civil_from_days`, shm names, and comment strippers (tasks/t11-db-small-utility-dedupe.md)
- [x] [67416efb] ch09-rust-drivers:t12 — Share `ExecutingGuard` and `lock_state` through `vertebra-db` (tasks/t12-db-cursor-executing-guard.md)
- [x] [99830720] ch09-rust-drivers:t13 — Share row conversion and PEP 249 getters across cursors (tasks/t13-cursor-rows-and-getters.md)
- [x] [a0d0e987] ch09-rust-drivers:t14 — Share Oracle sync and async cursor members (tasks/t14-oracle-cursor-twin-core.md)
- [x] [9a99b23a] ch09-rust-drivers:t15 — Share cursor twin members in four crates (tasks/t15-cursor-twin-core-four-crates.md)
- [x] [aec55738] ch09-rust-drivers:t16 — Add `SqliteClientError` constructors (tasks/t16-sqlite-error-constructors.md)
- [x] [69aa100e] ch09-rust-drivers:t17 — Drop the `Py` struct prefix in Spanner, MSSQL, BigQuery (tasks/t17-pyclass-naming-gcp-mssql.md)
- [x] [915ae06f] ch09-rust-drivers:t18 — Drop the `Py` struct prefix in Postgres (tasks/t18-pyclass-naming-postgres.md)
- [x] [fc46353d] ch09-rust-drivers:t19 — Deduplicate Postgres sync and async client twin helpers (tasks/t19-audit-postgres-client-twins.md)
- [x] [68691d16] ch09-rust-drivers:t20 — Cut `vertebra-db` connection, dialer, capsule, and cursor debt (tasks/t20-audit-db-internals.md)
- [x] [699993c1] ch09-rust-drivers:t21 — Cut driver clones, argument allows, and Spanner/BigQuery twin duplication (tasks/t21-audit-clone-allow-docs.md)
- [x] [780ed7ca] ch09-rust-drivers:t22 — Split Postgres `session.rs` into `session/` (tasks/t22-split-postgres-session.md)
- [x] [0350f49f] ch09-rust-drivers:t23 — Split Postgres `arrow.rs` into `arrow/` (tasks/t23-split-postgres-arrow.md)
- [x] [b3d2dfb0] ch09-rust-drivers:t24 — Split Postgres `portal.rs` and `copy.rs` (tasks/t24-split-postgres-portal-copy.md)
- [x] [312d598a] ch09-rust-drivers:t25 — Split Oracle `cursor.rs` into `cursor/` (tasks/t25-split-oracle-cursor.md)
- [x] [8ce9fee2] ch09-rust-drivers:t26 — Split Oracle `client.rs` into `client/` (tasks/t26-split-oracle-client.md)
- [x] [0601d1b8] ch09-rust-drivers:t27 — Split DuckDB `lib.rs` into modules (tasks/t27-split-duckdb-lib.md)
- [x] [56d989d3] ch09-rust-drivers:t28 — Split SQLite `py_client.rs` into modules (tasks/t28-split-sqlite-py-client.md)
- [x] [89f80390] ch09-rust-drivers:t29 — Move Spanner and MSSQL pyclasses out of `lib.rs` (tasks/t29-move-spanner-mssql-pyclasses.md)
- [x] [fc96cdb3] ch09-rust-drivers:t30 — Recover from mutex poison across Postgres (PA-22) (tasks/t30-postgres-poison-recovery.md)
- [x] [1cd0d2d7] ch09-rust-drivers:t31 — Share RESP command bodies and move Redis onto them (PA-24) (tasks/t31-resp-shared-bindings-redis.md)
- [x] [19dc7258] ch09-rust-drivers:t32 — Move Valkey onto the shared RESP bodies (PA-24) (tasks/t32-valkey-shared-bindings.md)
- [x] [c35466e5] ch09-rust-drivers:t33 — Gate `MySQLWireTestServer` behind a Cargo feature (PA-25) (tasks/t33-mysql-test-server-feature.md)
- [x] [99598eb2] ch09-rust-drivers:t34 — Sync knowledge chapters and `CHANGELOG.md` (tasks/t34-docs-and-knowledge-sync.md)

### Dependency Order

- `t01`, `t02`, `t03` start in parallel.
- Postgres chain: `t02` -> `t04` -> {`t05`, `t06`}; `t06` -> `t07`; `t02` -> `t08`; `t02` -> `t18` -> `t19`.
- Shared `vertebra-db` chain: `t03` -> `t09` -> `t10` -> `t11` -> `t12` -> `t13` -> {`t14`, `t15`, `t20`}; `t12` -> `t16`; {`t10`, `t15`} -> `t17`.
- `t21` runs after every logic cut. Splits `t22`-`t29` run after `t21`.
- `t34` runs after the splits.
- Approved public-change tasks sit at the end of their same-file chains and share `CHANGELOG.md`, so they run in one chain after `t34`: `t30` (also after `t07`, `t22`, `t24`), `t31` (also after `t01`, `t21`), `t32`, `t33` (also after `t03`, `t21`).

### Fast Chapter Gate

Run only the lines for crates the batch touched. Each line finishes under 60 seconds on a warm `src/rs/target`.

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test query_protocol --test portal_protocol --test postgres_copy_wire_tests --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-ffi,arrow-shm,pyo3 --lib --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey --all-targets --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-mysql -p vertebra-sqlite -p vertebra-duckdb --all-targets --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-spanner -p vertebra-bigquery -p vertebra-mssql --all-targets --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p <touched crate> --all-targets --quiet -- -D warnings
```

Finish-time checks, never per task: `make rs-test`, `make postgres-bench-check`, and `make {postgres,oracle,mysql,mssql,sqlite,duckdb,redis,valkey,bigquery,spanner}-wheel-check`.

## 6. Current State & Remaining Plan Snapshot

All 34 tasks are `completed` and reviewed (`plan_revision: 2`, `last_verified_checkpoint: 663f8de1`, `last_reviewed_commit: 663f8de1`). All 10 touched PyO3 driver extensions rebuilt cleanly, 13-extension `mypy.stubtest` passed (`no issues found in 13 modules`), workspace Clippy (`--all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -D warnings`) passed with zero warnings, 6,425 Python DB/packaging tests + 759 post-remediation tests passed, and `baseline check --baseline pre-cleanup` PASSED (`code-reviewer` PASS; `quality-reviewer` `Q-01`–`Q-05` remediated and verified).

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification, requirements R1-R9, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^db-cargo]: `src/rs/vertebra-db/Cargo.toml` — vertebra-db Cargo features that gate Arrow and PyO3 code.
[^pg-session]: `src/rs/vertebra-postgres/src/session/mod.rs` — PostgresConnection and SessionHandle module root.
[^resp-client]: `src/rs/vertebra-resp/src/client.rs` — RespEngine and the shared py_helpers module.
[^mysql-lib]: `src/rs/vertebra-mysql/src/lib.rs` — vertebra._mysql module registration including MySQLWireTestServer.
[^makefile]: `Makefile` — dev-ext, stubtest, and wheel-check targets.
