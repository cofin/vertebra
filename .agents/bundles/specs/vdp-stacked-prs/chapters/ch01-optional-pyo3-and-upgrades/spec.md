---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch01-optional-pyo3-and-upgrades
title: "Chapter 1: Dependency Upgrades & Optional PyO3 (#718)"
description: "Upgrade Python, Rust, and TypeScript workspace dependencies first, extract pure-Rust vertebra_core::runtime, migrate next_shm_name, and make pyo3 optional across vertebra-storage and all 14 database driver crates."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "b28f0f11b"
last_reviewed_commit: "b28f0f11b"
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T00:43:00Z"
    commit: "b28f0f11b"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace crate pins and Arrow 60.3.0 dependency declarations"
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Python package extras, dependency groups, and tool config"
  - id: ts-package
    resource: repo:js/vertebra-client/package.json
    title: "TypeScript SDK dependencies and build scripts"
  - id: core-cargo
    resource: repo:crates/vertebra-core/Cargo.toml
    title: "vertebra-core feature table and optional pyo3 dependency"
  - id: core-build
    resource: repo:crates/vertebra-core/build.rs
    title: "Reference CARGO_FEATURE_PYO3 and CARGO_CFG_UNIX build script"
  - id: core-runtime
    resource: repo:crates/vertebra-core/src/runtime.rs::RuntimeConfig
    title: "Pure-Rust Tokio runtime holder under feature = runtime"
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db feature definitions and optional pyo3"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::next_shm_name
    title: "Pure-Rust POSIX SHM naming helper in vertebra-db"
  - id: db-py-cursor
    resource: repo:crates/vertebra-db/src/plan_cache.rs::PlanLruCache
    title: "Pure-Rust PlanLruCache and ShardedPlanCache module in vertebra-db"
  - id: db-py-errors
    resource: repo:crates/vertebra-db/src/errors.rs::DbErrorClass
    title: "Pure-Rust DbErrorClass and classify_sqlstate module in vertebra-db"
  - id: http-main
    resource: repo:crates/vertebra-http/src/main.rs
    title: "Server runtime startup calling set_embedded_runtime_handle"
  - id: storage-cargo
    resource: repo:crates/vertebra-storage/Cargo.toml
    title: "vertebra-storage crate manifest with optional pyo3"
  - id: test-support-cargo
    resource: repo:crates/vertebra-test-support/Cargo.toml
    title: "Dev-only test support crate excluded from production wheels"
  - id: tech-stack
    resource: repo:.agents/bundles/product/tech-stack.md
    title: "OKF stack inventory tracking dependency versions and crate features"
tags:
  - optional-pyo3
  - dependency-upgrades
  - pure-rust
  - runtime
  - storage
  - drivers
---

# Chapter 1: Dependency Upgrades & Optional PyO3 (`#718`)

<!-- truth: start -->
- Upgrades Python (`uv`), Rust (`cargo`), and TypeScript (`bun`) packages and database/storage driver pins before feature chapters build on them, probing upgraded `oracledb` and `google-cloud-bigquery` capabilities for `ch09` and `ch10`.
- Extracts `crates/vertebra-core/src/py_async/runtime.rs` to `crates/vertebra-core/src/runtime.rs` (owning `format_runtime_thread_name_and_worker_resolution`) behind `feature = "runtime"` (`tokio/rt`, `tokio/rt-multi-thread`), re-exported by `vertebra_core::py_async` (when `pyo3`) and `vertebra_db::runtime`.
- Lifts pure-Rust `PlanLruCache`/`DEFAULT_PLAN_CACHE_CAPACITY` (`plan_cache.rs`), `lock_state` (`sync_util.rs`), and `DbErrorClass`/`SqlStateCategory`/`classify_sqlstate` (`errors.rs`) out of `#[cfg(feature = "pyo3")]` `py_cursor.rs`/`py_errors.rs` into unconditional `vertebra-db` modules (re-exported when `pyo3` is enabled), migrates imports across `duckdb`, `sqlite`, `db2`, `oracle`, `sybase`, `postgres`, `mssql` (and `mysql`), and migrates all `vertebra_db::py_broker::next_shm_name` imports across 11 driver crates (13 files) to `vertebra_db::arrow_shm::next_shm_name`.
- Makes `pyo3` optional (`default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]`, `extension-module = ["pyo3", "pyo3/extension-module"]`) across `vertebra-storage` and all 14 database driver crates, strips `"pyo3"` from `[dev-dependencies]` `vertebra-resp` in `redis`/`valkey`, and gates `build.rs` on `CARGO_FEATURE_PYO3` and `CARGO_CFG_UNIX`.
- Verifies zero `libpython` dynamic symbols (`otool -L` / `ldd`) and zero `PyInit__native` symbol collisions in a single pure-Rust integration test binary linking `vertebra-storage` and all 14 driver crates with `default-features = false`.
- Preserves 100% Python wheel build compatibility (`maturin` `features = ["extension-module"]`, `FREE_THREADED`, `gil_used = false`) and updates `.agents/bundles/product/tech-stack.md`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Goal & Upstream Baseline

Downstream pure-Rust consumers, protocol servers (`ch07`, `ch08`), and the lakehouse engine (`ch13`) cannot link `vertebra-storage` or Vertebra database driver crates without pulling `pyo3`, `PyInit__native`, and `libpython` into the binary. This chapter resolves root roadmap requirements `R01` (dependency upgrades) and `R02` (`#718`, optional `pyo3`) from [`spec.md`](../../spec.md) on top of `main` @ `34d532ea0` (`feat/vdp-plan` @ `9e85026a8`).

First, `ch01:t01` upgrades workspace Python, Rust, and TypeScript packages and checks upstream capabilities in upgraded `oracledb` and `google-cloud-bigquery` / `google-cloud-gax` for downstream `ch09` and `ch10`. Next, `ch01:t02` lifts the pure-Rust Tokio runtime out of `py_async` and migrates pure-Rust SHM naming off `py_broker`. Then `ch01:t03` adds optional `pyo3` gating across `vertebra-storage` and all 14 driver crates. Finally, `ch01:t04` proves zero `libpython` dynamic linkage in a single pure-Rust test binary and synchronizes [`tech-stack.md`](../../../../product/tech-stack.md).

### 1.2 Scoped Source Surface

- **Workspace Manifests**: [`Cargo.toml`](../../../../../../Cargo.toml)[^root-cargo], [`pyproject.toml`](../../../../../../pyproject.toml)[^root-pyproject], [`js/vertebra-client/package.json`](../../../../../../js/vertebra-client/package.json)[^ts-package].
- **Core Runtime & Shared DB**: [`crates/vertebra-core/Cargo.toml`](../../../../../../crates/vertebra-core/Cargo.toml)[^core-cargo], [`crates/vertebra-core/build.rs`](../../../../../../crates/vertebra-core/build.rs)[^core-build], [`crates/vertebra-core/src/runtime.rs`](../../../../../../crates/vertebra-core/src/runtime.rs)[^core-runtime], [`crates/vertebra-db/Cargo.toml`](../../../../../../crates/vertebra-db/Cargo.toml)[^db-cargo], [`crates/vertebra-db/src/arrow_shm.rs`](../../../../../../crates/vertebra-db/src/arrow_shm.rs)[^db-arrow-shm], [`crates/vertebra-db/src/plan_cache.rs`](../../../../../../crates/vertebra-db/src/plan_cache.rs)[^db-py-cursor], [`crates/vertebra-db/src/errors.rs`](../../../../../../crates/vertebra-db/src/errors.rs)[^db-py-errors], [`crates/vertebra-http/src/main.rs`](../../../../../../crates/vertebra-http/src/main.rs)[^http-main].
- **Optional-PyO3 Crates (15)**: [`crates/vertebra-storage`](../../../../../../crates/vertebra-storage/Cargo.toml)[^storage-cargo] plus all 14 database driver crates (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `sybase`, `valkey`).
- **Verification & OKF Docs**: [`crates/vertebra-test-support/Cargo.toml`](../../../../../../crates/vertebra-test-support/Cargo.toml)[^test-support-cargo] and [`.agents/bundles/product/tech-stack.md`](../../../../product/tech-stack.md)[^tech-stack].

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **CH01-R01 (`R01`)**: Upgrade workspace Python (`uv lock --upgrade`), Rust (`cargo update` plus compatible driver crate bumps for `oracledb`, `google-cloud-bigquery`, `google-cloud-spanner`, `duckdb`, `tiberius`, `object_store`, `arrow-*`, `datafusion`, `pyarrow`, `sqlspec`), and TypeScript (`bun update`) dependencies, keeping all builds green and documenting upgraded versions plus `oracledb` / `google-cloud-bigquery` capabilities.
- **CH01-R02 (`R02`)**: Move `crates/vertebra-core/src/py_async/runtime.rs` to `crates/vertebra-core/src/runtime.rs` (owning `format_runtime_thread_name_and_worker_resolution`) behind `feature = "runtime"` (`tokio/rt`, `tokio/rt-multi-thread`), re-export in `vertebra_core::py_async` (when `pyo3`) and `vertebra_db::runtime`, wire `vertebra-http/src/main.rs` and pure-Rust driver/storage callers onto `runtime`, lift pure-Rust `PlanLruCache`/`DEFAULT_PLAN_CACHE_CAPACITY` (`plan_cache.rs`), `lock_state` (`sync_util.rs`), and `DbErrorClass`/`SqlStateCategory`/`classify_sqlstate` (`errors.rs`) out of `#[cfg(feature = "pyo3")]` `py_cursor.rs`/`py_errors.rs` into unconditional `vertebra-db` modules (re-exported from `py_cursor`/`py_errors` when `pyo3` is enabled) while migrating imports across `duckdb`, `sqlite`, `db2`, `oracle`, `sybase`, `postgres`, `mssql` (and `mysql`), and migrate all `vertebra_db::py_broker::next_shm_name` usages across 11 driver crates to `vertebra_db::arrow_shm::next_shm_name`.
- **CH01-R03 (`R02`)**: Add `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]`, and `extension-module = ["pyo3", "pyo3/extension-module"]` across `vertebra-storage` and all 14 driver crates, remove `"pyo3"` from `[dev-dependencies]` `vertebra-resp` in `vertebra-redis` and `vertebra-valkey` (keeping `features = ["test-support"]`), gate every crate's `build.rs` on `CARGO_FEATURE_PYO3` and `CARGO_CFG_UNIX`, and gate `#[pymodule(name = "_native")]`, `FREE_THREADED`, PyO3 wrappers, and PyO3-only tests on `#[cfg(feature = "pyo3")]`.
- **CH01-R04 (`R02`)**: Verify in a pure-Rust integration test binary linking `vertebra-storage` and all 14 driver crates (`default-features = false`) that `otool -L` / `ldd` reports zero `libpython` or `Python.framework` dynamic links, `set_embedded_runtime_handle` works without `pyo3`, and `tech-stack.md` reflects upgraded versions and optional `pyo3`.

### 2.2 Concrete Module & Feature Contracts

#### Pure-Rust Runtime Contract (`vertebra-core` & `vertebra-db`)
- `crates/vertebra-core/Cargo.toml`:
  - `runtime = ["tokio/rt", "tokio/rt-multi-thread"]`
  - `pyo3 = ["dep:pyo3", "runtime"]`
- `crates/vertebra-core/src/runtime.rs` (exported at `vertebra_core::runtime` under `#[cfg(feature = "runtime")]`, and owning the relocated `format_runtime_thread_name_and_worker_resolution` unit test):
  - `RuntimeConfig { pub label: &'static str, pub default_workers: Option<usize>, pub max_blocking_threads: Option<usize> }`
  - `pub fn configure_runtime(config: RuntimeConfig)`
  - `pub fn set_embedded_runtime_handle(handle: tokio::runtime::Handle)`
  - `pub fn runtime_handle() -> &'static tokio::runtime::Handle`
  - `pub fn block_on_runtime<F: Future + Send>(fut: F) -> F::Output where F::Output: Send`
- `crates/vertebra-db/Cargo.toml`, `crates/vertebra-db/src/runtime.rs`, and unconditional pure-Rust helper modules:
  - `runtime = ["vertebra-core/runtime"]`
  - `pyo3 = ["dep:pyo3", "dep:tokio", "runtime", "vertebra-core/pyo3"]`
  - Re-exports `RuntimeConfig`, `configure_runtime`, `set_embedded_runtime_handle`, `runtime_handle`, `block_on_runtime`, plus aliases `db_runtime_handle` and `block_on_db` under `vertebra_db::runtime`.
  - Unconditional `crates/vertebra-db/src/plan_cache.rs` (`PlanLruCache`, `ShardedPlanCache`, `DEFAULT_PLAN_CACHE_CAPACITY`), `crates/vertebra-db/src/sync_util.rs` (`lock_state`), and `crates/vertebra-db/src/errors.rs` (`DbErrorClass`, `SqlStateCategory`, `classify_sqlstate`), each re-exported from `#[cfg(feature = "pyo3")]` `py_cursor.rs` / `py_errors.rs` when `pyo3` is enabled; pure-Rust driver modules in `duckdb`, `sqlite`, `db2`, `oracle`, `sybase`, `postgres`, `mssql`, and `mysql` import directly from these unconditional modules.
- `crates/vertebra-http/Cargo.toml` & `src/main.rs`:
  - `vertebra-core` dependency includes `"runtime"`; `main.rs` invokes `vertebra_core::runtime::set_embedded_runtime_handle(rt.handle().clone())` when `config.worker_threads > 1` regardless of `feature = "python"`.

#### Optional-PyO3 Crate Feature & `build.rs` Contract (15 Crates)
- Every target crate (`vertebra-storage` + 14 driver crates) declares:
  - `pyo3 = { workspace = true, optional = true }` in `[dependencies]`.
  - Unconditional `vertebra-core` / `vertebra-db` / `vertebra-resp` dependencies remove `"pyo3"` and add `"runtime"` where pure-Rust code calls runtime helpers.
  - `[features]`: `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]` (forwarding `vertebra-db/pyo3`, `vertebra-core/pyo3`, `vertebra-resp/pyo3` only as used by that crate), and `extension-module = ["pyo3", "pyo3/extension-module"]`.
- Every target crate's `build.rs` emits `cargo:rerun-if-env-changed=PYO3_PYTHON` and `cargo::rustc-check-cfg=cfg(Py_GIL_DISABLED)` unconditionally, and invokes `pyo3_build_config::*` only inside `if std::env::var_os("CARGO_FEATURE_PYO3").is_some()`, gating Unix rpath/linker flags on `std::env::var_os("CARGO_CFG_UNIX").is_some()`.
- Each crate's `#[pymodule(name = "_native", gil_used = false)]`, `FREE_THREADED`, `#[pyclass]`/`#[pymethods]`/`#[pyfunction]`, `PyErr` conversions, `LeaseGuard` fields, and PyO3 tests are guarded by `#[cfg(feature = "pyo3")]`; pure-Rust `DecodeOptions` and `parse_uuid_representation` lift from `crates/vertebra-mongodb/src/bson_decode.rs` into `config.rs` (re-exported under `#[cfg(feature = "pyo3")]`), and mixed files (`oracle/client/worker/handle.rs`, `postgres/arrow/ipc_writer.rs`, `sybase/codecs/temporal.rs`, `mysql/loopback.rs`, `postgres/{wire_encode.rs,pipeline_guard.rs}`) gate only their PyO3 items and test modules.

### Non-Goals / Out-of-Scope

- Making `vertebra-py` or `vertebra-bundler` PyO3-free (those two crates are inherently Python extension bindings).
- Implementing `ArrowStreamSource` or Arrow C Data Interface (`ch02`), or implementing downstream `oracledb`/`google-cloud-bigquery` feature changes (`ch09`, `ch10`).
- Creating new companion wheels (`ch07`, `ch12`, `ch13`) or bumping package version `0.14.0`.

### Failure Modes & Invariants

- **Zero `libpython` dynamic linkage**: Linking `vertebra-storage` and all 14 driver crates with `default-features = false` must produce zero `libpython` / `Python.framework` entries in `otool -L` / `ldd` and zero duplicate `PyInit__native` symbols.
- **No build-time Python probe without `pyo3`**: Compiling with `--no-default-features` must succeed even when `PYO3_PYTHON` is unset or points to a non-existent path because `build.rs` skips `pyo3_build_config` when `CARGO_FEATURE_PYO3` is absent.
- **Zero Python surface regression**: Default features (`default = ["pyo3"]`) and `maturin` (`features = ["extension-module"]`) must keep every existing Python class, method, `FREE_THREADED` flag, `gil_used = false`, and `.pyi` stub signature intact.
- **Cargo feature-unification awareness**: Workspace-wide `cargo test --workspace` unifies default `pyo3` across members; the pure-Rust zero-`libpython` link check therefore runs via an isolated single-package invocation (`cargo test -p vertebra-test-support --no-default-features --features pure-rust-verify --test pure_rust_link`).

## 3. Documentation & OKF Knowledge Plan

Status: [2/2 files documented]

| Target File | Kind | Owning Task | Update Summary |
| --- | --- | --- | --- |
| `.agents/bundles/product/tech-stack.md` | OKF | `ch01:t04` | Record upgraded Python, Rust, and TypeScript versions, `vertebra-core`/`vertebra-db` `runtime` features, and `default = ["pyo3"]` optional PyO3 across `vertebra-storage` and all 14 driver crates. |
| `.agents/bundles/specs/vdp-stacked-prs/chapters/ch01-optional-pyo3-and-upgrades/planner-notes.md` | Notes | `ch01:t01` | Record upstream capability probe results for upgraded `oracledb` (`ch09`) and `google-cloud-bigquery` / `google-cloud-gax` (`ch10`). |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Roadmap Ref | Task ID | Verification Seam |
| --- | --- | --- | --- |
| `CH01-R01` | `R01` | `ch01:t01` | Lockfile upgrades (`uv`, `cargo`, `bun`), build smoke, and upstream driver capability notes |
| `CH01-R02` | `R02` (`#718`) | `ch01:t02` | `cargo check -p vertebra-core --no-default-features --features runtime --lib` + `cargo test -p vertebra-core --no-default-features --features runtime` + `vertebra-db` unconditional `plan_cache`/`sync_util`/`errors` tests + grep zero `py_broker::next_shm_name` in driver crates |
| `CH01-R03` | `R02` (`#718`) | `ch01:t03` | Per-crate `cargo check -p <crate> --no-default-features --lib` across all 15 crates + default `pyo3` builds |
| `CH01-R04` | `R02` (`#718`) | `ch01:t04` | `pure_rust_link` binary `otool -L`/`ldd` zero-`libpython` check + `set_embedded_runtime_handle` + OKF validation |

## 5. Implementation Plan

- [x] [ae5c93073] `ch01:t01` — Upgrade Python, Rust, and TypeScript dependencies and probe upstream driver capabilities (`tasks/t01-upgrade-workspace-dependencies.md`)
- [x] [254749142] `ch01:t02` — Extract pure-Rust `vertebra_core::runtime`, `vertebra_db::{plan_cache,sync_util,errors}`, and migrate `next_shm_name` call sites (`tasks/t02-extract-pure-rust-runtime-and-shm-names.md`)
- [x] [284454710] `ch01:t03` — Make `pyo3` optional across `vertebra-storage` and all 14 database driver crates (`tasks/t03-make-pyo3-optional-in-drivers-and-storage.md`)
- [x] [5bbd4fffe] `ch01:t04` — Add pure-Rust zero-`libpython` integration verification and update `tech-stack.md` (`tasks/t04-pure-rust-link-verification-and-docs.md`)

### Fast Chapter Gate (`< 60s`)

Run one focused check covering pure-Rust compilation, zero-`libpython` link verification, formatting, and OKF/review validation:

```bash
cargo fmt --all -- --check && cargo check -p vertebra-core --no-default-features --features runtime --lib && cargo test -p vertebra-core --no-default-features --features runtime --quiet && cargo test -p vertebra-test-support --no-default-features --features pure-rust-verify --test pure_rust_link --quiet && flow okf validate --strict --json && make review-check
```

Reserve slow PR-closeout verification (full workspace lint/tests, all companion wheel isolation checks, free-threaded GIL tests, and database conformance runs) for PR closeout and CI per [`knowledge/workflow.md`](../../../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "b28f0f11b"`, `last_reviewed_commit: "b28f0f11b"`).
- **Progress**: `4/4` tasks implemented, verified, and independently reviewed (`ch01:t01` through `ch01:t04`); `2/2` documentation targets updated (`tech-stack.md`, `planner-notes.md`).
- **Next Action**: Wave 2 chapters (`ch02`, `ch05`, `ch06`, `ch09`) are unblocked; proceed to `/flow implement vdp-stacked-prs`.

[^root-cargo]: `Cargo.toml` — Workspace crate pins and Arrow 60.3.0 dependency declarations.
[^root-pyproject]: `pyproject.toml` — Python package extras, dependency groups, and tool config.
[^ts-package]: `js/vertebra-client/package.json` — TypeScript SDK dependencies and build scripts.
[^core-cargo]: `crates/vertebra-core/Cargo.toml` — `vertebra-core` feature table and optional `pyo3` dependency.
[^core-build]: `crates/vertebra-core/build.rs` — Reference `CARGO_FEATURE_PYO3` and `CARGO_CFG_UNIX` build script.
[^core-runtime]: `crates/vertebra-core/src/runtime.rs::RuntimeConfig` — Pure-Rust Tokio runtime holder under `feature = "runtime"`.
[^db-cargo]: `crates/vertebra-db/Cargo.toml` — `vertebra-db` feature definitions and optional `pyo3`.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::next_shm_name` — Pure-Rust POSIX SHM naming helper in `vertebra-db`.
[^db-py-cursor]: `crates/vertebra-db/src/plan_cache.rs::PlanLruCache` — Pure-Rust `PlanLruCache` and `ShardedPlanCache` module in `vertebra-db`.
[^db-py-errors]: `crates/vertebra-db/src/errors.rs::DbErrorClass` — Pure-Rust `DbErrorClass` and `classify_sqlstate` module in `vertebra-db`.
[^http-main]: `crates/vertebra-http/src/main.rs` — Server runtime startup calling `set_embedded_runtime_handle`.
[^storage-cargo]: `crates/vertebra-storage/Cargo.toml` — `vertebra-storage` crate manifest with optional `pyo3`.
[^test-support-cargo]: `crates/vertebra-test-support/Cargo.toml` — Dev-only test support crate excluded from production wheels.
[^tech-stack]: `.agents/bundles/product/tech-stack.md` — OKF stack inventory tracking dependency versions and crate features.
