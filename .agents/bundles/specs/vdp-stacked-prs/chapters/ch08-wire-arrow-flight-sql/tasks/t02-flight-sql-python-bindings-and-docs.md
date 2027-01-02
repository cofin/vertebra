---
type: Task
id: "ch08:t02"
chapter_id: ch08-wire-arrow-flight-sql
title: "Implement Flight SQL Commands, Python Wiring, Interop Tests, and Docs"
description: "Implement all 7 Flight SQL commands behind a pluggable FlightSqlService trait, expose Python Flight and Flight SQL server wiring in python/vertebra/extensions/wire/, verify pure-Rust plus PyArrow Flight and ADBC Flight SQL TLS/h2c round-trips, and update wire-protocols docs."
status: stable
state: completed
priority: P2
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch08:t01"
read_set:
  - Cargo.toml
  - Makefile
  - pyproject.toml
  - tools/scripts/verify_wheels.py
  - .github/workflows/release.yaml
  - tests/unit/test_freethreaded_gil.py
  - crates/vertebra-http/src/tls.rs
  - crates/vertebra-http/src/jwks.rs
  - crates/vertebra-http/src/grpc.rs
files:
  - Makefile
  - crates/vertebra-wire/src/flight/mod.rs
  - crates/vertebra-wire/src/flight/sql.rs
  - crates/vertebra-wire/src/py.rs
  - crates/vertebra-wire/src/py_flight.rs
  - crates/vertebra-wire/pyproject.toml
  - python/vertebra/extensions/wire/__init__.py
  - python/vertebra/extensions/wire/_native.pyi
  - python/vertebra/extensions/wire/flight.py
  - tools/scripts/verify_wheels.py
  - .github/workflows/release.yaml
  - .agents/bundles/knowledge/domains/extensions/wire-protocols.md
  - docs/usage/wire-protocols.md
tests:
  - crates/vertebra-wire/tests/flight_integration.rs
  - tests/unit/extensions/test_wire_flight.py
  - tests/unit/test_freethreaded_gil.py
estimated_loc: 1100
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "75203c46c"
last_verified_commit: "75203c46c"
last_verified_at: "2027-01-02T17:04:00Z"
verification_evidence: "cargo test --offline -p vertebra-wire --no-default-features --features flight (24/24) and pgwire,delta-sharing (25/25); vertebra-wire wheel & sdist verified; stubtest 0 issues; pytest test_wire_flight.py (5/5 passed, 1 optional ADBC skipped) + test_wire.py + test_freethreaded_gil.py + test_optional_driver_wheels.py + test_extension_wheels.py (61/61); ruff, mypy, pyright, check_extras, check_package_metadata, flow okf validate (192/0/0), gmake review-check"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace crate and arrow-flight dependency configuration"
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Test dependency groups including pyarrow"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel export checks for wire"
  - id: release-workflow
    resource: repo:.github/workflows/release.yaml
    title: "CI wheel export checks for vertebra-wire"
  - id: gil-test
    resource: repo:tests/unit/test_freethreaded_gil.py
    title: "Free-threaded GIL-exempt module and class list verification"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "TLS and mTLS acceptor shared with Flight SQL server"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical Rust lint and test feature lists"
tags:
  - vertebra-wire
  - flight-sql
  - pyo3
  - pyarrow
  - adbc
  - documentation
---

# `ch08:t02` — Implement Flight SQL Commands, Python Wiring, Interop Tests, and Docs

## Objective & Scope Boundary

Implement the 7 Flight SQL commands (`CommandStatementQuery`, `CommandPreparedStatementQuery`, `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, `CommandGetSqlInfo`) behind a pluggable `FlightSqlService` trait in `crates/vertebra-wire/src/flight/sql.rs`.

Expose Python `FlightServer` and `FlightSqlServer` facades in `python/vertebra/extensions/wire/`, enable `flight` in `crates/vertebra-wire/pyproject.toml`, verify pure-Rust (`--no-default-features --features flight`) plus PyArrow Flight and ADBC Flight SQL TLS/`h2c` integration round-trips, and update OKF and user documentation.

Out of scope: SQL parsing/planning engines (implemented by callers or `ch16` DataFusion) and adding `adbc-driver-flightsql` as a mandatory project dependency.

## Bounded Read Manifest

- `Cargo.toml` [^root-cargo], `Makefile` [^makefile], `pyproject.toml` [^root-pyproject], `tools/scripts/verify_wheels.py` [^wheel-verify], `.github/workflows/release.yaml` [^release-workflow], `tests/unit/test_freethreaded_gil.py` [^gil-test]
- `crates/vertebra-http/src/{tls.rs,jwks.rs,grpc.rs}` [^http-tls]
- Stacked `ch07` and `ch08:t01` files: `crates/vertebra-wire/{Cargo.toml,pyproject.toml,src/py.rs,src/flight/*}`, `python/vertebra/extensions/wire/{__init__.py,_native.pyi}`, `.agents/bundles/knowledge/domains/extensions/wire-protocols.md`, `docs/usage/wire-protocols.md`

## Symbol & Signature Contracts

Reference chapter [`spec.md`](../spec.md) §2.2 for `FlightSqlService`, `PreparedStatementRegistry`, and Python `FlightConfig` / `FlightServer` / `FlightSqlServer`.

- `crates/vertebra-wire/src/flight/sql.rs` (`#[cfg(feature = "flight")]`):
  - `FlightSqlService` trait covering:
    - `CommandStatementQuery` (`get_flight_info_statement` -> `FlightInfo` with serialized `TicketStatementQuery` + result schema; `do_get_statement` -> `Box<dyn ArrowStreamSource>`).
    - `CommandPreparedStatementQuery` (`do_action_create_prepared_statement` -> opaque CSPRNG handle + dataset/parameter IPC schemas; `do_put_prepared_statement_query` -> parameter `RecordBatch` binding; `get_flight_info_prepared_statement` + `do_get_prepared_statement`; `do_action_close_prepared_statement`).
    - `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables` (supporting `catalog`, `db_schema_filter_pattern`, `table_name_filter_pattern`, `table_types`, and `include_schema`), `CommandGetTableTypes`, and `CommandGetSqlInfo` (populating `SqlInfoDataBuilder` with server name, version, and SQL dialect flags).
  - `VertebraFlightSqlAdapter<S: FlightSqlService>` implementing `arrow_flight::sql::server::FlightSqlService` with `FlightAuthProvider`, `PreparedStatementRegistry` (`max_prepared_statements`, `prepared_statement_ttl`), and `arrow_stream_to_flight_data` backpressure + cancellation.
- Python bindings (`crates/vertebra-wire/src/py.rs`, `crates/vertebra-wire/pyproject.toml`, `python/vertebra/extensions/wire/`):
  - Enable `flight` in `crates/vertebra-wire/pyproject.toml` `[tool.maturin].features = ["extension-module", "pgwire", "delta-sharing", "flight"]`.
  - Export `FlightServerHandle` and `FlightSqlServerHandle` from `vertebra.extensions.wire._native` (gated on `#[cfg(all(feature = "pyo3", feature = "flight"))]`), releasing the GIL via `py.detach(...)` on all network/await boundaries and consuming Python Arrow C Streams (`__arrow_c_stream__`) without extra copies.
  - Add `python/vertebra/extensions/wire/flight.py` (`FlightConfig`, `FlightTlsConfig`, `FlightAuthConfig`, `FlightServer`, `FlightSqlServer`), export from `__init__.py`, and document exact signatures in `_native.pyi`.
  - Update `tools/scripts/verify_wheels.py` (`COMPANION_SPECS["wire"].exports`), `.github/workflows/release.yaml` (`wire-platform` `p1_exports`, `test_wheels` exports dict, and `assert not hasattr(_vertebra, ...)` leak checks), `Makefile` (add `vertebra-wire/flight` to `lint-rs` / `_lint-fix` and `rs-test` / `rs-coverage` `--features` lists), and `tests/unit/test_freethreaded_gil.py` (add `("vertebra.extensions.wire._native", "FlightServerHandle")` and `("vertebra.extensions.wire._native", "FlightSqlServerHandle")` to `_IMMUTABLE_PYCLASSES`).
- Documentation sync:
  - Update `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` (truth block + Arrow Flight / Flight SQL architecture, `FlightSqlService`, HTTP/2 pass-through, and Python facades).
  - Update `docs/usage/wire-protocols.md` with Arrow Flight and Flight SQL server guides plus PyArrow Flight (`grpc+tls://`, `grpc+tcp://`) and ADBC Flight SQL client examples.

## Edge Cases & Error Semantics

- Prepared statement limits and security: reject handle creation once `max_prepared_statements` is reached with `Status::resource_exhausted`; reject unknown, expired, or cross-principal handles with `Status::not_found` / `Status::permission_denied`; closing a handle removes it idempotently.
- Catalog metadata schemas: `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, and `CommandGetSqlInfo` MUST emit the exact Arrow Flight SQL specification column names, nullability, and `DataType`s (including optional `table_schema: Binary` IPC column when `include_schema == true`).
- Unknown `Any` Flight SQL command payloads: return `Status::unimplemented` or `Status::invalid_argument` cleanly without panicking.
- Free-threaded safety (3.14t/3.15t): `FlightServerHandle` and `FlightSqlServerHandle` hold `Arc`-wrapped Rust state with `gil_used = false` and never hold the GIL across Tokio I/O.

## Public-Seam Test Blueprint

- Pure-Rust integration tests in `crates/vertebra-wire/tests/flight_integration.rs`:
  - Connect with `arrow_flight::sql::client::FlightSqlServiceClient` over both TLS (`h2`) and cleartext (`h2c`), exercising all 7 Flight SQL commands (`CommandStatementQuery`, `CommandPreparedStatementQuery` with bound parameters + close + use-after-close rejection, `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables` with `include_schema = true/false`, `CommandGetTableTypes`, `CommandGetSqlInfo`), plus `JwksVerifier` Bearer auth accept/reject and `max_prepared_statements` bound.
- Python integration tests in `tests/unit/extensions/test_wire_flight.py`:
  - `pyarrow.flight.FlightClient` round-trips against Python `FlightServer` and `FlightSqlServer` over both `grpc+tls://` (with self-signed test CA) and `grpc+tcp://` (`h2c`), verifying Arrow batches, `DoPut`, `DoExchange`, `DoAction`, Bearer auth headers, and Flight SQL statement + prepared statement + catalog tickets.
  - Optional ADBC Flight SQL interop test (`pytest.importorskip("adbc_driver_flightsql")`) connecting over both TLS and `h2c` to execute parameterized SQL queries and inspect catalog metadata when `adbc-driver-flightsql` is installed.
- Existing free-threaded & stub checks: `tests/unit/test_freethreaded_gil.py`, `mypy`, `pyright`, and `stubtest` for `vertebra.extensions.wire._native`.

## Verification

Build the native extension once as a pre-step after Rust edits:

```bash
uv run --no-sync maturin develop --uv -m crates/vertebra-wire/Cargo.toml
```

Then run verification:

```bash
cargo test -p vertebra-wire --no-default-features --features flight && uv run --no-sync python -m mypy.stubtest vertebra.extensions.wire._native && uv run --no-sync pytest tests/unit/extensions/test_wire_flight.py tests/unit/test_freethreaded_gil.py -q --tb=short && uv run --no-sync ruff check python/vertebra/extensions/wire tests/unit/extensions/test_wire_flight.py && uv run --no-sync mypy --python-version 3.12 python/vertebra/extensions/wire && flow okf validate --strict --json && make review-check
```

Run `make wire-wheel-check`, `make docs`, and full `make test` during PR closeout.

## Acceptance Criteria

- `cargo test -p vertebra-wire --no-default-features --features flight` passes all core Flight and Flight SQL tests with zero `libpython` linkage, and `Makefile` `lint-rs`/`rs-test` include `vertebra-wire/flight`.
- All 7 Flight SQL commands conform to Arrow Flight SQL schemas and pass `FlightSqlServiceClient` and `pyarrow.flight` TLS and `h2c` round-trips (plus ADBC Flight SQL interop when installed).
- Python `FlightServer` and `FlightSqlServer` pass typing (`mypy`, `pyright`, `stubtest`), `test_freethreaded_gil.py` (`FlightServerHandle`/`FlightSqlServerHandle` in `_IMMUTABLE_PYCLASSES`), and wheel-export checks.
- `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` and `docs/usage/wire-protocols.md` document Arrow Flight and Flight SQL accurately in present tense.

## Notes & Discoveries

- `pyarrow` is installed in the `test-data` dependency group (`pyproject.toml`), making `pyarrow.flight` unconditionally available in unit/integration CI, whereas `adbc-driver-flightsql` is optional and guarded via `pytest.importorskip("adbc_driver_flightsql")` while Rust `FlightSqlServiceClient` provides unconditional wire-level Flight SQL CI coverage.

[^root-cargo]: `Cargo.toml` — Workspace crate and `arrow-flight` dependency configuration.
[^root-pyproject]: `pyproject.toml` — Test dependency groups including `pyarrow`.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel export checks for `wire`.
[^release-workflow]: `.github/workflows/release.yaml` — CI wheel export checks for `vertebra-wire`.
[^gil-test]: `tests/unit/test_freethreaded_gil.py` — Free-threaded GIL-exempt module and class list verification.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — TLS and mTLS acceptor shared with Flight SQL server.
[^makefile]: `Makefile` — Canonical Rust lint and test feature lists.
