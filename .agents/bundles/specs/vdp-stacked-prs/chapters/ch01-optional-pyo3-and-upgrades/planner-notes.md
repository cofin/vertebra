# Planner Notes: `ch01-optional-pyo3-and-upgrades`

## Files Written

- `chapters/ch01-optional-pyo3-and-upgrades/spec.md`
- `chapters/ch01-optional-pyo3-and-upgrades/tasks/t01-upgrade-workspace-dependencies.md`
- `chapters/ch01-optional-pyo3-and-upgrades/tasks/t02-extract-pure-rust-runtime-and-shm-names.md`
- `chapters/ch01-optional-pyo3-and-upgrades/tasks/t03-make-pyo3-optional-in-drivers-and-storage.md`
- `chapters/ch01-optional-pyo3-and-upgrades/tasks/t04-pure-rust-link-verification-and-docs.md`
- `chapters/ch01-optional-pyo3-and-upgrades/planner-notes.md`

## Task Summaries

- `ch01:t01`: Upgrade Python (`uv`), Rust (`cargo`), and TypeScript (`bun`) dependencies plus pinned driver crates, adapt any minor API drift, and probe upgraded `oracledb` and `google-cloud-bigquery` capabilities for `ch09` and `ch10`.
- `ch01:t02`: Extract `crates/vertebra-core/src/py_async/runtime.rs` to `crates/vertebra-core/src/runtime.rs` (owning `format_runtime_thread_name_and_worker_resolution`) behind `feature = "runtime"`, re-export via `vertebra_core::py_async` and `vertebra_db::runtime`, lift pure-Rust `PlanLruCache`/`DEFAULT_PLAN_CACHE_CAPACITY` (`plan_cache.rs`), `lock_state` (`sync_util.rs`), and `DbErrorClass`/`SqlStateCategory`/`classify_sqlstate` (`errors.rs`) out of `py_cursor.rs`/`py_errors.rs` into unconditional `vertebra-db` modules (re-exported when `pyo3` is enabled), migrate pure-Rust callers across `vertebra-http`, `vertebra-storage`, and the driver crates (`duckdb`, `sqlite`, `db2`, `oracle`, `sybase`, `postgres`, `mssql`, `mysql`), and migrate all 13 driver files across 11 crates from `vertebra_db::py_broker::next_shm_name` to `vertebra_db::arrow_shm::next_shm_name`.
- `ch01:t03`: Add `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]`, and `extension-module = ["pyo3", "pyo3/extension-module"]` across `vertebra-storage` and all 14 driver crates, remove `"pyo3"` from `[dev-dependencies]` `vertebra-resp` in `redis`/`valkey` (keeping `features = ["test-support"]`), gate `build.rs` on `CARGO_FEATURE_PYO3` and `CARGO_CFG_UNIX` (including `vertebra-db` and `vertebra-resp`), and gate `#[pymodule]`, `FREE_THREADED`, PyO3 wrappers, and PyO3 integration tests.
- `ch01:t04`: Add opt-in `pure-rust-verify` integration test (`crates/vertebra-test-support/tests/pure_rust_link.rs`) linking `vertebra-storage` and all 14 driver crates with `default-features = false` to verify zero `libpython` dynamic symbols (`otool -L` / `ldd`) and `set_embedded_runtime_handle` without `pyo3`, and update `.agents/bundles/product/tech-stack.md`.

## Root Spec Issues

- Minor wording precision in root `spec.md` §2.1 `R02`: there are 13 driver source files (19 call expressions) importing `vertebra_db::py_broker::next_shm_name` across 11 crates (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `sqlite`, `sybase`), plus the definition in `crates/vertebra-db/src/py_broker.rs` (14 files total). `ch01:t02` lists all 13 driver files explicitly.
- Also note that `crates/vertebra-db/build.rs` and `crates/vertebra-resp/build.rs` currently check host `#[cfg(unix)]` instead of target `CARGO_CFG_UNIX`; `ch01:t03` aligns them alongside the 15 extension crates.

## Open Questions

- Empirical upstream capability checks deferred until `ch01:t01` executes: record whether upgraded `oracledb` exposes `Connection::set_ecid`, in-memory wallet loading, and custom `rustls::ClientConfig` (`ch09`), and whether upgraded `google-cloud-bigquery` / `google-cloud-gax` supports custom `rustls::ClientConfig` (`ch10`).
