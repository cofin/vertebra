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

- None remaining for Chapter 1.

## Upstream Capability Probe Results (`ch01:t01`)

- **Upgraded Ecosystem Versions**:
  - **Rust (`Cargo.lock`)**: `arrow-*` `=60.3.0`, `oracledb` `=26.0.0-beta.7`, `google-cloud-bigquery` `=0.21.0`, `google-cloud-gax` `1.16.0` (with `google-cloud-gax-internal` `0.7.23`), `google-cloud-spanner` `=0.36.0`, `google-cloud-auth` `1.20.0`, `duckdb` `=1.20001.0`, `tiberius` `=0.13.0`, `object_store` `0.14.3`, `mysql_async` `=0.37.1`, `mongodb` `=3.11.0`, `bson` `=3.1.0`, `rusqlite` `=0.44.0`, `justybase-db2` `=0.1.0-alpha.3`, `postgres-protocol` `=0.6.13`, `pyo3` `0.30.1`, `tonic` `0.14.11`, `reqwest` `0.13.6`, plus 28 compatible lockfile updates (`jiff` `1.1.1 -> 1.2.0`, `thiserror` `2.0.27 -> 2.0.31`, `uuid` `1.30.0 -> 1.30.1`, `lru` `0.19.3 -> 0.19.4`, `syn` `3.0.14 -> 3.0.15`, `smallvec` `1.16.7 -> 1.16.8`, `anyhow` `1.0.105 -> 1.0.106`, etc.).
  - **Python (`uv.lock`)**: `datafusion` `56.0.0`, `pyarrow` `26.0.1`, `sqlspec` `0.78.0`, `advanced-alchemy` `1.13.0rc1`, `msgspec` `0.23.0`, `attrs` `26.2.0`, `fastapi` `0.170.9`, `mypy` `2.5.0`, `ruff` `0.17.8`, `maturin` `1.17.3`, `vacpack` `0.3.0`.
  - **TypeScript (`js/vertebra-client/bun.lock`)**: `vue` `3.5.48 -> 3.5.49`; all 33 Vitest files (`590` tests) pass.
- **Oracle (`oracledb 26.0.0-beta.7`, latest on crates.io — feeds `ch09`)**:
  - Supported natively: `Config::set_proxy_user` / `PoolConfig::set_proxy_user`, `Connection::{set_action,set_client_identifier,set_module}`, `Statement` `parse_only: bool` (`Describe`), and `set_wallet_location` / `set_wallet_password`.
  - **Upstream Blocker Review Note (`#719` ECID)**: `oracledb::Connection` still exposes no `set_ecid` / wire ECID API; `ch09` must stage `ecid` locally + clear on pool return and record the upstream blocker note rather than claiming wire propagation.
  - **Upstream Blocker Review Note (`#732` In-Memory Wallet & `tls_profile="strict"`)**: `oracledb/src/transport.rs` reads `Path::new(wallet_location).join("ewallet.pem")` from disk (no in-memory PEM wallet bytes API) and constructs `rustls::ClientConfig` privately with no public custom TLS hook; `ch09` uses zeroized mode-`0600` ephemeral temp dir for in-memory wallets and keeps `tls_profile="strict"` fail-closed with an upstream blocker note.
- **BigQuery (`google-cloud-bigquery 0.21.0`, `google-cloud-gax 1.16.0`, `google-cloud-gax-internal 0.7.23`, latest on crates.io — feeds `ch10`)**:
  - Supported natively: `google_cloud_gax::client_builder::ClientBuilder::with_extension<T: Send + Sync + 'static>` is public (`client_builder.rs:504`) and `google-cloud-gax-internal/src/grpc.rs:623` forwards `tonic::transport::ClientTlsConfig` into `endpoint.tls_config(...)`, enabling `ca_pem` on BigQuery gRPC clients.
  - **Upstream Blocker Review Note (`#721` gRPC `tls_profile="strict"`)**: `tonic::transport::ClientTlsConfig` (`tonic 0.14.11`) still accepts no custom `rustls::ClientConfig`; `ch10` keeps `tls_profile="strict"` fail-closed on BigQuery gRPC with an upstream blocker note.
