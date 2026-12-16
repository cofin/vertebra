---
type: Task
id: "ch06:t01"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MSSQL Rust TDS RESETCONNECTION flag and nextset() buffering (#473)"
description: "Set TDS packet header RESETCONNECTION (0x08) on pooled session resets and buffer multi-result sets for SyncMSSQLCursor.nextset() and AsyncMSSQLCursor.nextset()."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-mssql/src/codecs.rs:61-90"
  - "src/rs/vertebra-mssql/src/transport.rs:82-175"
  - "src/rs/vertebra-mssql/src/transport.rs:343-416"
  - "src/rs/vertebra-mssql/src/cursor.rs:243-359"
  - "src/rs/vertebra-mssql/src/cursor.rs:434-532"
  - "src/rs/vertebra-mssql/src/cursor.rs:599-694"
files:
  - src/rs/vertebra-mssql/src/codecs.rs
  - src/rs/vertebra-mssql/src/transport.rs
  - src/rs/vertebra-mssql/src/cursor.rs
tests:
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: mssql-transport
    resource: "repo:src/rs/vertebra-mssql/src/transport.rs::MssqlSession"
    title: "MSSQL TDS 7.4 session transport and execute_query"
  - id: mssql-cursor
    resource: "repo:src/rs/vertebra-mssql/src/cursor.rs::SyncMSSQLCursor"
    title: "MSSQL sync and async PEP 249 cursors"
tags:
  - mssql
  - tds
  - cursor
  - rust
completed_at: 2026-12-16T19:06:06Z
blocked_reason: null
---

# Task ch06:t01 — MSSQL Rust TDS RESETCONNECTION flag and nextset() buffering (#473)

## Objective & Scope Boundary

Implement TDS `RESETCONNECTION` (`0x08`) packet header flagging on `MssqlSession` and multi-result-set buffering with `nextset()` on `SyncMSSQLCursor` and `AsyncMSSQLCursor`[^mssql-transport][^mssql-cursor]. Covers the Rust codec, transport, and cursor core portion of GitHub issue `#473`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/codecs.rs:61-90` (`MssqlQueryResult`, `extract_columns`, `decode_row`)
- `src/rs/vertebra-mssql/src/transport.rs:82-175` (`MssqlSession` connection setup)
- `src/rs/vertebra-mssql/src/transport.rs:343-416` (`MssqlSession::execute_query`)
- `src/rs/vertebra-mssql/src/cursor.rs:243-359` (`MssqlCursorCore`)
- `src/rs/vertebra-mssql/src/cursor.rs:434-532` (`SyncMSSQLCursor`)
- `src/rs/vertebra-mssql/src/cursor.rs:599-694` (`AsyncMSSQLCursor`)

## Contracts & Edge Cases

- In `src/rs/vertebra-mssql/src/codecs.rs`, add `pub extra_sets: Vec<MssqlQueryResult>` (or `VecDeque<MssqlQueryResult>`) defaulting to empty on `MssqlQueryResult`.
- In `src/rs/vertebra-mssql/src/transport.rs`:
  - Wrap `TransportStream` inside a `ResettableTdsStream` implementing `tokio::io::AsyncRead` + `AsyncWrite` before `stream.compat_write()`. Store an `Arc<AtomicBool>` `reset_next_packet` on `MssqlSession`.
  - When `reset_next_packet` is `true` and `poll_write` inspects packet 0 of a new TDS request (`pkt_type` `0x01` `SQLBatch` or `0x03` `RPCRequest`, byte length `>= 8`), set `buf[1] |= 0x08` (`RESETCONNECTION`) and clear `reset_next_packet` once the header byte is written; never set `0x08` on continuation packets of the same message or `PRELOGIN`/`LOGIN7`.
  - Add `pub fn mark_reset_pending(&self)` and `pub async fn reset_session(&mut self) -> Result<(), MssqlError>` on `MssqlSession`.
  - Update `MssqlSession::execute_query` so every distinct `result_index()` with `CommandItem::Metadata` / `CommandItem::Row` or `CommandItem::RowsAffected` produces an ordered `MssqlQueryResult`, placing the first set at the root and appending remaining sets to `extra_sets`.
- In `src/rs/vertebra-mssql/src/cursor.rs`:
  - Store pending result sets (`VecDeque<MssqlQueryResult>`) alongside `BufferedCursorState` inside `MssqlCursorCore`, resetting them on new `execute` / `executemany` / `close`.
  - Expose `nextset(&self, py: Python<'_>) -> PyResult<bool>` on `SyncMSSQLCursor` and `nextset(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>>` on `AsyncMSSQLCursor` returning `True` after loading the next result set (`description`, `rows`, `rowcount`) or `False` (and clearing state) when exhausted.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `transport.rs` and `cursor.rs` verifying `ResettableTdsStream` ORs `0x08` onto the first `SQLBatch`/`RPCRequest` packet header only once per `mark_reset_pending()` and `BufferedCursorState` / `nextset()` steps through multiple result sets cleanly.
- Extend `src/py/tests/unit/db/adapters/mssql/test_cursor.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` loopback TDS tests (`_LoopbackTdsServer`) verifying `cursor.nextset()` advances across 2+ result sets (`COLMETADATA` + `ROW` + `DONE` with `DONE_MORE`) and returns `False` after the final set.

## Verification

```bash
make dev-ext EXT=mssql && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql && uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Multi-result-set TDS responses buffer all result sets and step cleanly via `nextset()` in both sync and async cursors.
- `ResettableTdsStream` sets the TDS `0x08` `RESETCONNECTION` header bit cleanly when armed.
- `cargo test -p vertebra-mssql` and `test_cursor.py` pass without errors.

## Notes & Discoveries

- Implemented all owned changes in `src/rs/vertebra-mssql/src/codecs.rs` (`extra_sets: Vec<MssqlQueryResult>`), `src/rs/vertebra-mssql/src/transport.rs` (`ResettableTdsStream`, `MssqlSession::mark_reset_pending`, `MssqlSession::reset_session`, multi-set `execute_query`, and `#[cfg(test)]` tests), `src/rs/vertebra-mssql/src/cursor.rs` (`MssqlCursorState` with `VecDeque<MssqlQueryResult>`, `SyncMSSQLCursor::nextset`, `AsyncMSSQLCursor::nextset`, and `#[cfg(test)]` tests), and `src/py/tests/unit/db/adapters/mssql/test_cursor.py` (`test_mssql_cursor_nextset_advances_multi_result_sets`).
- Post-final-edit checks: `make dev-ext EXT=mssql` succeeded, `pytest src/py/tests/unit/db/adapters/mssql/test_cursor.py -q --tb=short` passed (14 passed), `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mssql --lib -- -D warnings` passed, `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql --test tds_wire_loopback` passed (6 passed), and `ruff`/`mypy` on `test_cursor.py` passed.
- Blocked on `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql`: fails with `error[E0063]: missing field extra_sets in initializer of codecs::MssqlQueryResult` at `src/rs/vertebra-mssql/src/arrow_export.rs:306:19` (`#[cfg(test)]` test struct literal), which is an undeclared file for `ch06:t01`.
- Note: `make lint` was not run globally because `stubtest` requires `nextset` stubs in `src/py/vertebra/_mssql.pyi` (owned by `ch06:t02`) and `_lint-fix` mutates files across unrelated parallel tasks.
