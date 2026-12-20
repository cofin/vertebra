---
type: Spec
parent_flow: polyglot-test-suite-overhaul
chapter_id: ch03-rust-binary-consolidation
title: "Chapter 03: Rust Integration Binary Consolidation and vertebra-test-support"
description: "Consolidate 71 Cargo integration test binaries into 17, create workspace dev-only crate vertebra-test-support with a generic broker-pinning conformance macro, and align local rs-test with cargo nextest."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: 35816640
last_reviewed_commit: 35816640
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
  - by: agent:chapter-reviewer
    at: "2026-12-20T01:59:00Z"
    commit: 35816640
sources:
  - id: root-spec
    resource: ../../spec.md
    title: "Polyglot test suite overhaul root specification"
  - id: test-audit
    resource: ../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: ws-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Rust workspace members, shared dependencies, and lint configuration"
  - id: db-cargo
    resource: repo:src/rs/vertebra-db/Cargo.toml
    title: "Feature-gated vertebra-db Cargo integration test binaries"
  - id: dbrpc-codec
    resource: repo:src/rs/vertebra-db/src/dbrpc_test_codec.rs
    title: "Existing DBRPC v2 test codec and broker contract helpers"
  - id: pg-support
    resource: repo:src/rs/vertebra-postgres/tests/support/mod.rs
    title: "PostgreSQL loopback wire test support helpers"
  - id: mysql-cargo
    resource: repo:src/rs/vertebra-mysql/Cargo.toml
    title: "MySQL feature-gated wire_conformance integration binary"
  - id: core-outbound
    resource: repo:src/rs/vertebra-core/tests/outbound_policy.rs
    title: "Feature-gated outbound-http proxy env integration test"
  - id: makefile
    resource: repo:Makefile
    title: "Local WORKSPACE_EXCLUDES and rs-test target definition"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI cargo-nextest workspace execution and doctest invocation"
  - id: pyproject
    resource: repo:pyproject.toml
    title: "Maturin sdist and wheel packaging boundaries"
tags:
  - rust
  - cargo
  - testing
  - nextest
  - broker-pinning
  - consolidation
---

# Chapter 03: Rust Integration Binary Consolidation and vertebra-test-support

<!-- truth: start -->
- **Scope**: Merge 71 Cargo integration test binaries into 17 across 11 crates (`-54` link steps), add dev-only `src/rs/vertebra-test-support/`, collapse 7,283 LOC of duplicated broker-pinning suites by 4,500–5,500 LOC, and add `cargo nextest` auto-detection to `Makefile` `rs-test`.
- **Dependencies**: Independent chapter (`depends_on_chapters: []`), running in parallel with `ch01` and `ch02`.
- **Binary consolidation**: `vertebra-postgres` (`39 -> 1`), `vertebra-databricks` (`5 -> 1`), `vertebra-db` (`5 -> 1`), and 8 two-binary crates (`core`, `http`, `db2`, `mssql`, `mysql`, `sqlite`, `sybase`, `valkey`: `16 -> 8`); 6 single-binary crates (`bigquery`, `duckdb`, `oracle`, `redis`, `spanner`, `storage`) remain at 1 each.
- **Cycle-free DAG**: `vertebra-core` and `vertebra-db` never depend on `vertebra-test-support`; downstream crates depend on `vertebra-test-support` solely in `[dev-dependencies]`.
- **Packaging**: `vertebra-test-support` sets `publish = false`, omits `pyproject.toml`, adds `test-support` to `Makefile::WORKSPACE_EXCLUDES` so `make dev` and `make build` skip `vertebra-test-support`, and never ships in compiled wheels.
- **Task DAG**: `t01` (`vertebra-test-support`) and `t02` (`db`/`databricks`/`core`/`http`) run in parallel; `t03` (`postgres`), `t04` (`db2`/`mssql`/`mysql`/`sybase`), and `t05` (`sqlite`/`valkey`/`duckdb`/`oracle`) fan out after `t01`; `t06` (`Makefile` + `Cargo.lock` + 17-binary check) closes the chapter.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Every `cargo test --workspace` invocation currently links 71 separate integration test binaries totaling 82,622 LOC, led by 39 standalone binaries in `vertebra-postgres`[^test-audit]. Eight `broker_pinning_tests.rs` files also duplicate 7,283 LOC of TCP loopback server lifecycles, fault injection, dirty-connection discard checks, and per-lease cancellation assertions[^root-spec]. Local `make rs-test` runs plain `cargo test` instead of matching CI's `cargo nextest` runner[^makefile][^ci-yml].

Objectives:
1. Consolidate 71 integration test binaries into 17 (`tests/it/main.rs` per consolidated crate) while preserving every `#[cfg(feature = "...")]` guard and observable assertion.
2. Introduce `src/rs/vertebra-test-support/` as a workspace dev-dependency crate sharing wire frame builders, loopback TCP/TLS servers, `proptest` generators, and a generic `broker_pinning_suite!` macro.
3. Add automatic `cargo nextest` detection with `cargo test` fallback (and doctest parity) in `Makefile` `rs-test`[^makefile][^ci-yml].

### 1.2 Consolidation Inventory

| Crate Group | Before | After | Key Structural Changes |
|---|---:|---:|---|
| `vertebra-postgres` | 39 | 1 | Merge 39 targets + `common` + `support` into `tests/it/main.rs`[^pg-support] |
| `vertebra-databricks` | 5 | 1 | Merge 5 targets + `common` into `tests/it/main.rs` |
| `vertebra-db` | 5 | 1 | Replace 5 `[[test]]` entries with feature-gated submodules in `tests/it/main.rs`[^db-cargo] |
| `vertebra-core`, `vertebra-http` | 4 | 2 | Fold `outbound_policy` behind `#[cfg(feature = "outbound-http")]` + env lock[^core-outbound]; fold `jwks_ingress` into `tests/it/main.rs` |
| `db2`, `mssql`, `mysql`, `sybase` | 8 | 4 | Fold each crate into `tests/it/main.rs`; keep `mysql` `wire_conformance` gated by `#[cfg(feature = "test-server")]`[^mysql-cargo] |
| `sqlite`, `valkey` | 4 | 2 | Fold each crate into `tests/it/main.rs`; migrate `sqlite` broker pinning to macro |
| `bigquery`, `duckdb`, `oracle`, `redis`, `spanner`, `storage` | 6 | 6 | Already 1 binary each; migrate `duckdb` and `oracle` broker pinning to macro |
| **Total** | **71** | **17** | **54 link steps removed; 0 integration binaries in `vertebra-test-support`** |

### 1.3 Relevant OKF Knowledge Chapters & Skills

- Knowledge: `knowledge/testing/polyglot-test-matrix.md`, `knowledge/workflow.md`.
- Domain skills: `runtime-ipc`, `review-tests`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R3.1 — Dev-Only `vertebra-test-support` Crate (`ch03:t01`)**: Add `src/rs/vertebra-test-support/` to `src/rs/Cargo.toml` `[workspace] members` with `publish = false`, `crate-type = ["rlib"]`, and opt-in features (`tls`, `loopback`, `proptest`, `broker`)[^ws-cargo]. Host shared wire frame builders (`pg`, `scram`, `tds`, `drda`, `tns`), ephemeral TLS/mTLS fixtures, loopback TCP server lifecycle + event log, `proptest` generators, and the `broker_pinning_suite!` macro layered over `vertebra_db::dbrpc_test_codec`[^dbrpc-codec].
- **R3.2 — Non-Broker Crate Binary Consolidation (`ch03:t02`)**: Merge `vertebra-db` (5 -> 1, removing all 5 `[[test]]` entries from `src/rs/vertebra-db/Cargo.toml`[^db-cargo]), `vertebra-databricks` (5 -> 1), `vertebra-core` (2 -> 1 with `ENV_LOCK` + RAII proxy env restoration for `outbound_policy`[^core-outbound]), and `vertebra-http` (2 -> 1 preserving `--test it` reachability for `src/rs/vertebra-http/tests/it/server.rs::test_run_with_listener_fails_loud_without_http3_feature`).
- **R3.3 — `vertebra-postgres` Consolidation & Migration (`ch03:t03`)**: Merge all 39 integration binaries into `src/rs/vertebra-postgres/tests/it/main.rs` with single root `mod common;` and `mod support;` declarations[^pg-support]; migrate Postgres wire builders and `broker_pinning` onto `vertebra-test-support`.
- **R3.4 — Wire-DB Consolidation & Broker Macro Adoption (`ch03:t04`)**: Merge `vertebra-db2`, `vertebra-mssql`, `vertebra-mysql` (removing `[[test]] name = "wire_conformance"` and keeping `#[cfg(feature = "test-server")]`[^mysql-cargo]), and `vertebra-sybase` (`mod loopback_wire;`) into one `tests/it/main.rs` each, collapsing their 4 broker-pinning suites onto `vertebra-test-support`.
- **R3.5 — Embedded/Valkey Consolidation & Remaining Broker Macro Adoption (`ch03:t05`)**: Merge `vertebra-sqlite` and `vertebra-valkey` into one `tests/it/main.rs` each, and migrate `sqlite`, `duckdb`, and `oracle` broker-pinning suites onto `vertebra-test-support` to achieve the 4,500–5,500 LOC reduction across all 8 suites.
- **R3.6 — `Makefile` `nextest` Parity & 17-Binary Gate (`ch03:t06`)**: Add `test-support` to `Makefile::WORKSPACE_EXCLUDES` so `make dev`/`build` skip `vertebra-test-support`, update `Makefile::rs-test` to auto-detect `cargo nextest` (running `--doc` via `cargo test --doc` to match `.github/workflows/ci.yml::test-rust`[^ci-yml]) with `cargo test` fallback and `RS_TEST_RUNNER=auto|nextest|cargo` override[^makefile], reconcile `src/rs/Cargo.lock`, and assert exactly 17 workspace integration binaries via fast `cargo metadata` (reserving full workspace `--no-run` for `/flow finish`).

### Shared Contracts & Interfaces

- **`vertebra-test-support` Cargo features (`src/rs/vertebra-test-support/Cargo.toml`)**:
  - `default = []` (zero internal crate deps).
  - `tls = ["dep:rcgen", "dep:rustls", "dep:rustls-pemfile", "dep:tokio-rustls"]`.
  - `loopback = ["dep:tokio", "dep:bytes", "dep:sha2", "dep:hmac", "dep:base64"]`.
  - `proptest = ["dep:proptest"]`.
  - `broker = ["dep:vertebra-core", "dep:vertebra-db"]` (enables `vertebra-db/broker` and `vertebra-db/test-support`).
- **Public module surface (`vertebra_test_support`)**:
  - `env`: `ENV_LOCK: LazyLock<Mutex<()>>`, `EnvGuard::set(pairs)` / `EnvGuard::remove(keys)` restoring previous values on `Drop`.
  - `tls` (`feature = "tls"`): `TestTlsBundle` (CA PEM/DER, server cert/key, optional client mTLS cert/key), `build_tls_acceptor()`, `build_mtls_acceptor()`.
  - `loopback` (`feature = "loopback"`): `LoopbackServer` (ephemeral `127.0.0.1:0`, dedicated Tokio runtime, `Notify` shutdown, `Drop` join, `EventLog`, `FaultController` with `fail_commit`, `fail_rollback`, `block_query` atomics/barriers).
  - `wire::{pg, scram, tds, drda, tns}` (`feature = "loopback"`): pure protocol frame builders and SCRAM-SHA-256 server verifier.
  - `proptest_gen` (`feature = "proptest"`): `arb_sql_identifier()`, `arb_savepoint_name()`, `arb_invalid_savepoint_name()`, `arb_utf8_text()`, `arb_wire_payload_bytes()`.
  - `broker` (`feature = "broker"`): `BrokerPinningFixture` trait (`type Backend: BrokerPoolBackend + Sync`, `fn open() -> Self`, `fn backend(&self) -> &Self::Backend`, `fn pool_id(&self) -> u64`, `fn options(&self) -> BrokerContractOptions`), optional `FaultInjectableFixture` and `CancellableFixture` traits, contract runners (`assert_broker_full_pinning_contract`, `assert_broker_dirty_conn_discard`, `assert_broker_per_lease_cancel_and_fencing`, `assert_broker_offline_fencing`), and `broker_pinning_suite!` macro generating standardized `#[test]` functions.
- **`Makefile` `rs-test` runner contract**:
  - Variable `RS_TEST_RUNNER ?= auto` (`auto | nextest | cargo`).
  - Under `nextest`: executes `cargo nextest run --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --no-fail-fast`, `cargo test --doc --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server`, and both non-http3 fail-loud `vertebra-http` checks via `cargo nextest run`.
  - Under `cargo` (or fallback when `cargo-nextest` is absent): executes the equivalent `cargo test` commands.

### Non-Goals / Out-of-Scope

- No changes to production database driver, HTTP server, or IPC runtime behavior (`src/rs/*/src/` outside `vertebra-test-support/`).
- No Python or TypeScript test edits (owned by `ch01`, `ch02`, and `ch04`).
- No edits to `pyproject.toml` (owned by `ch04`); sdist/wheel isolation is preserved via `publish = false`, zero `pyproject.toml` in `vertebra-test-support/`, and `[dev-dependencies]`-only usage[^pyproject].
- No edits to `.github/workflows/ci.yml` unless a test filter name changed; `--test it` already matches `.github/workflows/ci.yml::test-rust`[^ci-yml].

### Failure Modes / Invariants

- **Zero Cargo workspace dependency cycles**: `vertebra-core` and `vertebra-db` MUST NEVER depend on `vertebra-test-support` (even in `[dev-dependencies]`), because workspace feature unification activates `vertebra-test-support/broker -> vertebra-core, vertebra-db` and would break `cargo test --workspace`.
- **Feature-gate preservation**: Never drop `#[cfg(feature = "...")]` when folding `vertebra-db` (5 feature flags), `vertebra-mysql` (`test-server`), or `vertebra-core` (`outbound-http`); `cargo test -p vertebra-db` with `--no-default-features` and `cargo test -p vertebra-mysql` without `test-server` must still compile cleanly.
- **In-process thread safety under `cargo test` fallback**: `vertebra-core/tests/it/outbound_policy.rs` mutates proxy environment variables and must acquire a shared `ENV_LOCK` with RAII restoration alongside `gcp_auth.rs` so fallback `cargo test` never races.
- **Wheel and sdist boundary**: `vertebra-test-support` must never appear in `[dependencies]` of any crate or ship inside any compiled wheel; adding `test-support` to `Makefile::WORKSPACE_EXCLUDES` ensures `make dev` and `make build` skip `vertebra-test-support`. Root `pyproject.toml::[tool.maturin]` globs `src/rs/vertebra-*/**/*` into `vertebra-core`'s sdist to satisfy `src/rs/Cargo.toml` workspace membership; full wheel/sdist checks run at `/flow finish`[^pyproject].
- **Assertion preservation**: Every test migrated into `broker_pinning_suite!` must retain all existing negative-path, fencing, dirty-conn, and cancellation assertions; zero tests may be weakened or silently dropped.

### Acceptance Scenarios

1. `cargo metadata --manifest-path src/rs/Cargo.toml --no-deps --locked --format-version 1` reports exactly 17 integration test targets (`target.kind == ["test"]`) in `< 1s`, and full `/flow finish` verification (`cargo test --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --no-run`) compiles those 17 integration binaries cleanly.
2. `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --no-default-features --no-run` and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --no-run` compile without error when optional features are disabled.
3. `RS_TEST_RUNNER=cargo make -n rs-test` emits `cargo test` commands and `RS_TEST_RUNNER=nextest make -n rs-test` emits `cargo nextest run` plus `cargo test --doc`.
4. Total LOC across all 8 `broker_pinning` modules drops by 4,500–5,500 LOC from the 7,283 LOC baseline while all broker-pinning tests pass.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/2 files documented]` (deferred to chapter completion / archive sync; tracked at root `spec.md`):

- [ ] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Document the 17 consolidated Cargo integration binaries, `vertebra-test-support` dev-dependency crate, and `broker_pinning_suite!` harness.
- [ ] `.agents/bundles/knowledge/workflow.md` — Document `RS_TEST_RUNNER` / automatic `cargo nextest` detection with doctest parity in `make rs-test`.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Acceptance Proof |
|---|---|---|---|
| R3.1 | `ch03:t01` | `behavior_tdd` | `cargo test -p vertebra-test-support --all-features` passes unit tests for wire, TLS, loopback, proptest, and macro |
| R3.2 | `ch03:t02` | `characterization` | `vertebra-db`, `vertebra-databricks`, `vertebra-core`, `vertebra-http` each compile 1 integration binary (`it`) and pass tests |
| R3.3 | `ch03:t03` | `characterization` | `vertebra-postgres` compiles 1 integration binary (`it`) and passes wire, codec, arrow, and broker-pinning tests |
| R3.4 | `ch03:t04` | `characterization` | `db2`, `mssql`, `mysql` (with/without `test-server`), and `sybase` each compile 1 binary (`it`) and pass broker/wire suites |
| R3.5 | `ch03:t05` | `characterization` | `sqlite` and `valkey` compile 1 binary (`it`); `sqlite`, `duckdb`, and `oracle` pass `broker_pinning_suite!` with target LOC drop |
| R3.6 | `ch03:t06` | `static_validation` | `Makefile` `rs-test` dispatches `nextest`+`--doc` or `cargo test`; workspace emits exactly 17 integration binaries |

## 5. Implementation Plan

- [x] [2e4ec70e] `ch03:t01` — Create `src/rs/vertebra-test-support/` dev-only crate with wire builders, TLS/loopback harness, `proptest` generators, and `broker_pinning_suite!` macro (`tasks/t01-vertebra-test-support-crate.md`)
- [x] [324e3a13] `ch03:t02` — Consolidate `vertebra-db` (5->1), `vertebra-databricks` (5->1), `vertebra-core` (2->1), and `vertebra-http` (2->1) into `tests/it/main.rs` (`tasks/t02-consolidate-db-databricks-core-http.md`)
- [x] [dcffdbef] `ch03:t03` — Consolidate `vertebra-postgres` (39->1) into `tests/it/main.rs` and migrate wire/broker helpers to `vertebra-test-support` (`tasks/t03-consolidate-postgres-binaries.md`)
- [x] [6f4823bf] `ch03:t04` — Consolidate `db2`, `mssql`, `mysql`, and `sybase` (8->4) into `tests/it/main.rs` and adopt `broker_pinning_suite!` (`tasks/t04-consolidate-wire-db-crates.md`)
- [x] [7e69539e] `ch03:t05` — Consolidate `sqlite` and `valkey` (4->2) into `tests/it/main.rs` and migrate `sqlite`, `duckdb`, and `oracle` broker pinning to `vertebra-test-support` (`tasks/t05-consolidate-sqlite-valkey-and-broker-suites.md`)
- [x] [16f5a19b] `ch03:t06` — Add `cargo nextest` auto-detection to `Makefile::rs-test`, add `test-support` to `Makefile::WORKSPACE_EXCLUDES`, reconcile `Cargo.lock`, and assert 17 integration binaries via `cargo metadata` (`tasks/t06-makefile-nextest-and-binary-gate.md`)

### Fast Chapter Gate (`< 60s`)

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-test-support --all-features --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-postgres --no-run
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_reviewed_commit: 35816640`).
- **Completed**: `6 / 6` tasks completed and independently reviewed (`ch03:t01` through `ch03:t06`; 17 integration binaries, `-3,196` broker-pinning LOC / `-3,517` LOC including `pg/support`).
- **Next step**: Complete `ch04-contracts-monoliths-and-coverage`.

[^root-spec]: `../../spec.md`
[^test-audit]: `../../research/polyglot-test-suite-overhaul_20261219.md`
[^ws-cargo]: `src/rs/Cargo.toml`
[^db-cargo]: `src/rs/vertebra-db/Cargo.toml`
[^dbrpc-codec]: `src/rs/vertebra-db/src/dbrpc_test_codec.rs`
[^pg-support]: `src/rs/vertebra-postgres/tests/support/mod.rs`
[^mysql-cargo]: `src/rs/vertebra-mysql/Cargo.toml`
[^core-outbound]: `src/rs/vertebra-core/tests/outbound_policy.rs`
[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
[^pyproject]: `pyproject.toml`
