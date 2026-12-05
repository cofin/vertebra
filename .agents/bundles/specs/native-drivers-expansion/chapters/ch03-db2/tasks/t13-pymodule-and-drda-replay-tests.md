---
type: Task
id: "ch03-db2:t13"
chapter_id: ch03-db2
title: "Wire pymodule _db2, package README, and offline DRDA replay tests"
description: "Create src/lib.rs with #[pymodule(gil_used = false)] pub fn _db2, README.md for PyPI metadata, and offline DRDA loopback replay tests."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t11"
  - "ch03-db2:t12"
read_set:
  - "src/rs/vertebra-oracle/src/lib.rs:384-413"
  - "src/rs/vertebra-oracle/README.md:1-40"
files:
  - src/rs/vertebra-db2/src/lib.rs
  - src/rs/vertebra-db2/README.md
tests:
  - src/rs/vertebra-db2/tests/drda_replay.rs
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: oracle-lib
    resource: src/rs/vertebra-oracle/src/lib.rs
    title: "Reference pymodule gil_used = false exports"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-02 and REQ-34"
tags:
  - db2
  - rust
  - pyo3
  - drda
  - tests
---

# Wire `#[pymodule(gil_used = false)] _db2` and offline DRDA replay tests

## Objective & Scope Boundary

Create `src/rs/vertebra-db2/src/lib.rs` assembling all modules and exporting `#[pymodule(gil_used = false)] pub fn _db2`, add PyPI-ready `src/rs/vertebra-db2/README.md`, and write offline DRDA/DDM loopback replay tests in `src/rs/vertebra-db2/tests/drda_replay.rs` [^oracle-lib] [^root-spec]. Do not edit `src/rs/Cargo.toml` here (`t22` registers the workspace member).

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/lib.rs:384-413`
- `src/rs/vertebra-oracle/README.md:1-40`

## Symbol & Signature Contracts

```rust
pub mod arrow_export;
pub mod async_client;
pub mod broker;
pub mod codecs;
pub mod config;
pub mod cursor;
pub mod errors;
pub mod pool;
pub mod runner;
pub mod sync_client;
pub mod transport;

pub use vertebra_db::py_broker::FREE_THREADED;
pub const GIL_USED: bool = false;

#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(Db2BrokerBackend::new_capsule_backend()))
}

#[pymodule(gil_used = false)]
pub fn _db2(m: &Bound<'_, PyModule>) -> PyResult<()>;
```

- `_db2` exports: `__version__` (from Cargo package version `CARGO_PKG_VERSION`), `FREE_THREADED`, `GIL_USED`, `broker_engine_capsule`, `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2LobReader`, `AsyncDb2LobReader`, and calls `cursor::register(m)?` (`SyncDb2Cursor`, `AsyncDb2Cursor`).
- `README.md` documents package name (`vertebra-db2`), install command (`pip install "vertebra-core[db2]"`), supported IBM Db2 LUW versions (`11.5`, `12.1`), pure-Rust DRDA/DDM note, isolated `ring` TLS note, and MIT license so `check_package_metadata.py` passes.
- `tests/drda_replay.rs` starts ephemeral loopback `tokio::net::TcpListener` responders (plus `rcgen` + `tokio-rustls` TLS responder) returning captured/constructed DRDA/DDM DSS frames.

## Edge Cases & Error Semantics

- Offline loopback server binds to `127.0.0.1:0` so parallel `cargo test` runs never collide on fixed ports.
- Replay test for fail-closed GSSAPI verifies the client closes the socket after `SECCHKRM` security failure and sends zero follow-up `SECCHK` password frames.
- Replay test for TLS custom CA verifies handshake succeeds with matching `rcgen` CA PEM and fails with untrusted self-signed cert when `trust_server_certificate = false`.
- Replay test for streaming rows verifies `> 32 MiB` logical payload streams through `Db2RowReader` into `ShmArrowStreamWriter` without hitting any `32 MiB` buffer cap.
- Replay test for DRDA SQL interrupt asserts the server observes an interrupt frame when `Db2CancelHandle::cancel()` fires on a stalled query.

## Public-Seam Test Blueprint

In `src/rs/vertebra-db2/tests/drda_replay.rs`:
- `replay_secmec_auto_negotiation_selects_encrypted_mechanism`.
- `replay_tls_custom_ca_accepts_trusted_and_rejects_untrusted`.
- `replay_gssapi_token_rejected_fails_closed_without_password_retry`.
- `replay_streaming_query_exceeds_32_mib_via_shm_arrow`.
- `replay_progressive_lob_streaming_reads_all_chunks`.
- `replay_sql_interrupt_cancels_in_flight_statement`.
- `pymodule_exports_gil_used_false_and_all_classes`.

## Verification

Run the full crate unit and offline DRDA replay test suite directly (`t01` already registered `"vertebra-db2"` in `src/rs/Cargo.toml`):

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --locked --quiet
```

## Acceptance Criteria

- `vertebra._db2` declares `gil_used = false` and registers every public class, constant, and `broker_engine_capsule`.
- `src/rs/vertebra-db2/README.md` is non-empty and passes `check_package_metadata.py`.
- All 7 offline DRDA replay tests pass without Docker or external network access.

## Notes & Discoveries

- Note: do not use exclamation marks in `README.md` or test assertion prose.

[^oracle-lib]: `src/rs/vertebra-oracle/src/lib.rs` — Reference `#[pymodule(gil_used = false)]` registration.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02 and REQ-34 requirements.
