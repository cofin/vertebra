---
type: Task
id: "ch09:t01"
chapter_id: ch09-oracle-ecid-describe-wallet
title: "Forward Oracle ECID onto oracledb::Connection and reset on pool return"
description: "Propagate attrs.ecid and cfg.ecid through dial_oracledb_inner and WorkerSession::ensure_connected_and_flush_attrs, including clearing on pool return, with unit and Oracle SYS_CONTEXT('USERENV', 'ECID') conformance tests."
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-oracle/src/client/worker/tests.rs
  - tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py
  - tests/integration/db/test_oracle_native.py
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
files:
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests:
  - crates/vertebra-oracle/src/client/worker/tests.rs
  - tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py
  - tests/integration/db/test_oracle_native.py
estimated_loc: 140
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "9ffab3f05"
sources:
  - id: oracle-session
    resource: repo:crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession
    title: "WorkerSession::ensure_connected_and_flush_attrs attribute flush loop"
  - id: oracle-dialer
    resource: repo:crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner
    title: "Physical Oracle dialer initial session attribute forwarding"
  - id: oracle-handle
    resource: repo:crates/vertebra-oracle/src/client/worker/handle.rs::OracleWorkerHandle
    title: "ECID staging and pool reset helpers reset_untagged_session_attrs and reset_for_new_purity"
  - id: oracle-native-tests
    resource: repo:tests/integration/db/test_oracle_native.py
    title: "Live Oracle native conformance tests"
  - id: driver-limitations
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "OKF database driver limitations chapter for Upstream Blocker Review Notes"
tags:
  - oracle
  - ecid
  - tracing
  - pooling
---

# `ch09:t01` — Forward Oracle ECID onto `oracledb::Connection` and Reset on Pool Return

## Objective & Scope Boundary

Close `#719` by forwarding `ecid` onto `oracledb::Connection` in `dial_oracledb_inner`[^oracle-dialer] and `WorkerSession::ensure_connected_and_flush_attrs`[^oracle-session], matching `client_identifier`, `module`, and `action` dirty tracking and pool return clearing (`reset_untagged_session_attrs` and `reset_for_new_purity`)[^oracle-handle].

Follow the Upstream Honesty Policy from [`../spec.md`](../spec.md): inspect the `oracledb` release installed by `ch01:t01` first. Wire the native `oracledb` ECID setter (`conn.set_ecid(...)` or equivalent) if present; if upgraded `oracledb` still omits `set_ecid`, wire ECID propagation stays documented unambiguously as **local-only diagnostic staging** (preserving pool-reset clearing of local staged `ecid` via `reset_untagged_session_attrs` and `reset_for_new_purity`) paired with an explicit **Upstream Blocker Review Note** here and in [`database-driver-limitations.md`](../../../../../knowledge/domains/data/database-driver-limitations.md)[^driver-limitations] rather than silently claiming wire propagation.

Out of scope: `Describe` (`ch09:t02`), `proxy_user`, `session_timezone`, wallet material, and `tls_profile` (`ch09:t03`).

## Bounded Read Manifest

- `crates/vertebra-oracle/Cargo.toml` — verify exact `oracledb` version upgraded by `ch01:t01`.
- `crates/vertebra-oracle/src/dialer.rs` — initial `client_identifier`/`module`/`action` forwarding after `oracledb::connect`.
- `crates/vertebra-oracle/src/client/worker/session.rs` — `ensure_connected_and_flush_attrs` attribute flushing and `active_session_attrs` update.
- `crates/vertebra-oracle/src/client/worker/handle.rs` — `stage_session_attrs`, `reset_untagged_session_attrs`, and `reset_for_new_purity`.
- `crates/vertebra-oracle/src/client/worker/tests.rs` — existing worker unit tests.
- `tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py` — existing `ecid` session-attribute unit assertions.
- `tests/integration/db/test_oracle_native.py` — existing live Oracle VPD and session-context integration tests.
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` — Oracle session caveats section.

## Contracts & Edge Cases

- **Connect path (`dial_oracledb_inner`)**: When `cfg.ecid` is `Some(ref ecid)`, forward `ecid` onto `oracledb::Connection` right after `client_identifier`, `module`, and `action` using the upgraded `oracledb` API, mapping errors via `OracleError::from_oracledb`.
- **Statement flush path (`WorkerSession::ensure_connected_and_flush_attrs`)**: When `attrs.ecid` is `Some(ref ecid)`, forward `ecid` onto `conn` alongside `client_identifier`, `module`, and `action` before updating `last_piggyback_frame` and `active_session_attrs`.
- **Pool return & `purity="NEW"` reset**: `reset_untagged_session_attrs` stages `ecid: Some(self.config.ecid.clone().unwrap_or_default())` and `reset_for_new_purity` stages `ecid: Some(String::new())`[^oracle-handle]. Forwarding empty string `""` must clear `SYS_CONTEXT('USERENV', 'ECID')` on the server on the next checkout statement and clear `active_session_attrs.ecid` to `None`.
- **Error atomicity**: If setting `ecid` fails on `oracledb::Connection`, return `Err(...)` before mutating `active_session_attrs` or `last_piggyback_frame` (matching existing behavior for `client_identifier`/`module`/`action`).
- **Upstream blocker branch**: If upgraded `oracledb` still omits `set_ecid`, wire ECID propagation stays documented unambiguously as **local-only diagnostic staging** (preserving `reset_untagged_session_attrs` and `reset_for_new_purity` clearing of local staged `ecid` on pool reset), paired with an explicit **Upstream Blocker Review Note** (exact crate version and missing API) in [`database-driver-limitations.md`](../../../../../knowledge/domains/data/database-driver-limitations.md) rather than silently claiming wire propagation, while keeping existing `test_driver_sessionless_and_context.py` staging tests green.
- **Pure-Rust parity**: All `dialer.rs`, `session.rs`, and `handle.rs` changes compile cleanly under `--no-default-features`.

## Test Matrix

| Scenario | Layer | Target File | Expected Assertion |
| --- | --- | --- | --- |
| Stage, overwrite, and clear `ecid` via `reset_untagged_session_attrs` and `reset_for_new_purity` | Rust unit | `crates/vertebra-oracle/src/client/worker/tests.rs` | `pending_session_attrs().ecid` stages `Some("")` or config default when dirty and skips staging when clean. |
| Driver/pool `set_session_attrs(ecid=...)` and checkout override lifecycle | Python unit | `tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py` | `ecid` propagates through client/pool staging and clears on untagged release without mutating unrelated attributes. |
| End-to-end `SYS_CONTEXT('USERENV', 'ECID')` set, update, and pool return reset | Live Oracle conformance | `tests/integration/db/test_oracle_native.py`[^oracle-native-tests] | `SELECT SYS_CONTEXT('USERENV', 'ECID') FROM dual` returns configured/staged ECID and resets to `NULL` (or pool default) on next untagged checkout (skipped with blocker marker only if upstream lacks `set_ecid`). |

## Verification

```bash
cargo test -p vertebra-oracle --lib && cargo check -p vertebra-oracle --no-default-features && cargo clippy -p vertebra-oracle --all-targets -- -D warnings && uv run --no-sync pytest tests/unit/db/adapters/oracle/test_driver_sessionless_and_context.py -q --tb=short
```

## Acceptance Criteria

- [x] Upgraded `oracledb` API inspected; if `set_ecid` (or equivalent wire setter) exists, `dial_oracledb_inner` and `WorkerSession::ensure_connected_and_flush_attrs` forward `ecid` including `""` clearing on pool return.
- [x] If upgraded `oracledb` still omits `set_ecid`, ECID remains documented as local-only diagnostic staging (clearing local staging on pool reset via `reset_untagged_session_attrs` / `reset_for_new_purity`) with an explicit Upstream Blocker Review Note (exact crate version and missing API) recorded in `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` rather than silently claiming wire propagation.
- [x] Rust unit tests cover `ecid` dirty tracking, untagged pool reset, and `purity="NEW"` reset.
- [x] Live Oracle conformance test in `tests/integration/db/test_oracle_native.py` asserts `SYS_CONTEXT('USERENV', 'ECID')` propagation and pool reset when `set_ecid` is supported.
- [x] `cargo check -p vertebra-oracle --no-default-features`, `cargo test -p vertebra-oracle --lib`, and scoped Oracle pytest checks pass.

## Upstream Blocker Review Note

- `oracledb = "=26.0.0-beta.7"` does not expose a `Connection::set_ecid` (or equivalent wire ECID) API. ECID remains explicitly documented as local-only diagnostic staging that clears local state on untagged pool return (`reset_untagged_session_attrs`) and `purity="NEW"` (`reset_for_new_purity`), recorded in `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`.

[^oracle-session]: `crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession`
[^oracle-dialer]: `crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner`
[^oracle-handle]: `crates/vertebra-oracle/src/client/worker/handle.rs::OracleWorkerHandle`
[^oracle-native-tests]: `tests/integration/db/test_oracle_native.py`
[^driver-limitations]: `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`
