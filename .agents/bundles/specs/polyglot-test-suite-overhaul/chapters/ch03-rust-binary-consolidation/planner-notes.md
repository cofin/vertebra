# Planner Notes — ch03-rust-binary-consolidation

## Files Written

- `chapters/ch03-rust-binary-consolidation/spec.md`
- `chapters/ch03-rust-binary-consolidation/tasks/t01-vertebra-test-support-crate.md`
- `chapters/ch03-rust-binary-consolidation/tasks/t02-consolidate-db-databricks-core-http.md`
- `chapters/ch03-rust-binary-consolidation/tasks/t03-consolidate-postgres-binaries.md`
- `chapters/ch03-rust-binary-consolidation/tasks/t04-consolidate-wire-db-crates.md`
- `chapters/ch03-rust-binary-consolidation/tasks/t05-consolidate-sqlite-valkey-and-broker-suites.md`
- `chapters/ch03-rust-binary-consolidation/tasks/t06-makefile-nextest-and-binary-gate.md`
- `chapters/ch03-rust-binary-consolidation/planner-notes.md`

## Task Summaries

- `ch03:t01`: Create workspace dev-only crate `src/rs/vertebra-test-support/` (`publish = false`, opt-in `tls`/`loopback`/`proptest`/`broker` features, 0 integration binaries) with wire frame builders, loopback/TLS harnesses, `proptest` generators, and `broker_pinning_suite!` macro.
- `ch03:t02`: Consolidate `vertebra-db` (5->1, removing 5 `[[test]]` blocks), `vertebra-databricks` (5->1), `vertebra-core` (2->1, adding shared `ENV_LOCK` + RAII guard for `outbound_policy`), and `vertebra-http` (2->1) into `tests/it/main.rs` in parallel with `t01`.
- `ch03:t03`: Consolidate `vertebra-postgres` (39->1) into `tests/it/main.rs` with single root `mod common;` / `mod support;` declarations and migrate wire/TLS/broker helpers to `vertebra-test-support`.
- `ch03:t04`: Consolidate `vertebra-db2`, `vertebra-mssql`, `vertebra-mysql` (preserving `#[cfg(feature = "test-server")]` without `[[test]]`), and `vertebra-sybase` (8->4) into `tests/it/main.rs` and collapse their 4 broker-pinning suites onto `broker_pinning_suite!`.
- `ch03:t05`: Consolidate `vertebra-sqlite` and `vertebra-valkey` (4->2) into `tests/it/main.rs` and migrate `sqlite`, `duckdb`, and `oracle` broker-pinning suites onto `vertebra-test-support` (completing the 4,500–5,500 LOC reduction across all 8 suites).
- `ch03:t06`: Add `test-support` to `Makefile::WORKSPACE_EXCLUDES` so `make dev`/`build` skip `vertebra-test-support`, add `RS_TEST_RUNNER=auto|nextest|cargo` auto-detection (with `cargo test --doc` parity) to `Makefile::rs-test`, reconcile `src/rs/Cargo.lock`, and assert exactly 17 workspace integration binaries via `cargo metadata`.

## Root Spec Issues

- **Sdist glob note (`pyproject.toml::[tool.maturin]`)**: Because root `pyproject.toml::[tool.maturin]` includes `src/rs/Cargo.toml` verbatim alongside `{ path = "src/rs/vertebra-*/**/*", format = "sdist" }`, listing `vertebra-test-support` in `src/rs/Cargo.toml` `[workspace] members` keeps `vertebra-core` sdist Cargo workspace parsing valid (and keeps `cargo fmt`/`clippy`/`test --workspace` covering it), while `publish = false`, zero `pyproject.toml`, `WORKSPACE_EXCLUDES`, and `[dev-dependencies]`-only usage guarantee zero wheel inclusion. Verify companion sdist handling (`make postgres-wheel-check`, `make core-wheel-check`) during `/flow finish`.
- **Cross-chapter `Makefile` hunk coordination**: `ch02` (`py-test` and unified `%-test`), `ch03:t06` (`Makefile::WORKSPACE_EXCLUDES` and `Makefile::rs-test`), and `ch04:t10` (`rs-coverage`/`ts-coverage`, depending on `ch03:t06`) touch separate hunks of `Makefile` cleanly.

## Open Questions

None.
