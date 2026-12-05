---
type: Task
id: "ch04-sybase:t10"
chapter_id: ch04-sybase
title: "Implement SybaseSession transport, bootstrap, and ATTENTION cancel"
description: "Create transport.rs managing TransportStream TCP/TLS connections, TDS 5.0 login with RSA auth, autocommit session bootstrap, transactions, and ATTENTION cancellation."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t08"
  - "ch04-sybase:t09"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:30-90"
  - "src/rs/vertebra-db/src/connection.rs:475-495"
  - "src/rs/vertebra-sybase/src/tds/auth.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/transport.rs
tests:
  - src/rs/vertebra-sybase/src/transport.rs
estimated_loc: 250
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
  - id: mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "Reference CancelState and CancelHandle pattern"
  - id: db-connection
    resource: src/rs/vertebra-db/src/connection.rs
    title: "Shared TransportStream::connect supporting aws-lc-rs TLS"
tags:
  - sybase
  - rust
  - transport
  - tls
  - cancel
---

# Implement `SybaseSession` transport, bootstrap, and `ATTENTION` cancel

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/transport.rs` driving live TDS `5.0` sessions over a local `SybaseStream` enum (`Plain(TcpStream)` / `Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>)`) backed by `vertebra_core::tls::TlsProfile` (`aws_lc_rs`, avoiding `vertebra-db/transport` so `rcgen`/`ring` stays out of normal deps), RSA login negotiation, mandatory autocommit bootstrap, explicit transaction commands, and out-of-band `ATTENTION` cancellation. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:30-90`
- `src/rs/vertebra-db/src/connection.rs:475-495`
- `src/rs/vertebra-sybase/src/tds/auth.rs:1-80`

## Contracts & Edge Cases

- Constant: `SESSION_BOOTSTRAP_SQL: &str = "SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;";`.
- `SybaseCancelState` & `SybaseCancelHandle`: mirror `MssqlCancelState` / `MssqlCancelHandle` implementing `vertebra_db::CancelHandle` (`trigger`, `trigger_now`, `take_armed`, `notified`).
- `pub struct SybaseSession`: wraps `stream: SybaseStream`, `reader: TdsPacketStream`, `packet_size: usize`, `database: String`, `caps: NegotiatedCapabilities`, `cancel_state: Arc<SybaseCancelState>`, `in_transaction: bool`, `broken: bool`, `query_timeout: Duration`.
- `connect(config: &SybaseClientConfig, cancel_state: Arc<SybaseCancelState>) -> Result<Self, SybaseError>`:
  - Call `vertebra_db::install_rustls_provider()` first.
  - Validate `config`, open `TcpStream::connect((config.host.as_str(), config.port))` inside `tokio::time::timeout(config.connect_timeout, ...)`, and wrap with `tokio_rustls::TlsConnector` from `config.build_rustls_client_config()?` whenever `tls_mode` requires TLS (honoring `server_name` SNI override when present).
  - Send `PacketType::Login` carrying `encode_login_payload(config)`.
  - Read reply tokens until final `TDS_DONE` (`!status.more()`):
    - Update `packet_size` and `database` on `EnvChange`.
    - When `TDS_LOGINACK` carries `TDS_LOG_NEGOTIATE` (`7`) with `TDS_MSG_SEC_ENCRYPT4` (`35` / `0x23`), `TDS_MSG_SEC_ENCRYPT3` (`30` / `0x1E`), or `TDS_MSG_SEC_ENCRYPT2` (`14` / `0x0E`) and parameter challenge, call `encrypt_rsa_password` and send `encode_encrypted_login_reply` via `PacketType::Normal`, then continue reading final `TDS_LOGINACK` + `TDS_DONE`.
    - If `password_encryption == Required` and server succeeds without `TDS_LOG_NEGOTIATE`, close stream and return `SybaseError::auth("server did not negotiate RSA password encryption")`.
    - If `password_encryption == Auto` and server returns `TDS_LOG_FAIL` without `TDS_LOG_NEGOTIATE`, redial once sending plaintext `lpassword`.
  - If `config.database` is non-empty and differs from `self.database`, run `USE [<escaped_db>]` (rejecting `]`/`NUL`/control chars).
  - Run `execute_language(SESSION_BOOTSTRAP_SQL).await` so every new session begins in unchained autocommit mode.
- Statement and transaction operations:
  - `execute_language(&mut self, sql: &str) -> Result<SybaseQueryResult, SybaseError>`
  - `execute_language_streaming<F>(&mut self, sql: &str, on_schema: ..., on_row: F)` supporting chunked Arrow batch collection without holding full large result sets in memory.
  - `prepare_dynamic(&mut self, id: &str, sql: &str) -> Result<(), SybaseError>`
  - `execute_dynamic(&mut self, id: &str, params: &[SybaseParam]) -> Result<SybaseQueryResult, SybaseError>`
  - `dealloc_dynamic(&mut self, id: &str) -> Result<(), SybaseError>`
  - `begin(&mut self, isolation: Option<SybaseIsolationLevel>)`, `commit`, `rollback`, `savepoint(name)`, `rollback_to_savepoint(name)`: emit explicit `BEGIN TRANSACTION`, `COMMIT TRANSACTION`, `ROLLBACK TRANSACTION`, `SAVE TRANSACTION <name>`, `ROLLBACK TRANSACTION <name>` and update `in_transaction` from both command state and `DoneStatus::INXACT`.
- Out-of-band `ATTENTION` cancel:
  - Race reply token reads against `cancel_state.notified()` and `query_timeout`.
  - On cancel or timeout, write `encode_attention_packet()` (`0x06`, `status = 0x01`, 8 bytes), flush, and drain tokens until a `TDS_DONE` carries `DoneStatus::ATTN` (`0x0020`) (bounded by a 5-second drain timeout).
  - On drain timeout or IO failure, set `self.broken = true`.
  - Return `SybaseError::cancelled("SAP ASE query cancelled")` (SQLSTATE `57014`).
- Capture `TDS_EED` tokens with `severity <= 10` in `result.warnings`; retain the first `severity >= 11` error and return it after draining the remaining stream to final `TDS_DONE` so the wire stream stays synchronized.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Bootstrap SQL literal | `SESSION_BOOTSTRAP_SQL` | Exact 4 `SET` directives starting with `SET CHAINED OFF` |
| `CancelState` trigger/reset | `trigger()` then `take_armed()` | Returns `true`, subsequent call returns `false` |
| Error drain sync | Error `TDS_EED` followed by `TDS_DONE` | Stream drains to final `DONE`, session stays `broken == false` |
| Warning retention | `TDS_EED` severity `10` | Appended to `warnings`, returns `Ok` |
| `Required` without negotiate | Plain `TDS_LOG_SUCCEED` | Aborts with `OperationalError` auth rejection |
| Identifier escape guard | `database = "bad]name"` | `Err(InterfaceError)` before sending `USE` |

## Verification

Check Rust 2024 formatting. Compiled session tests run in `t15` (full loopback coverage in `t17`).

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/transport.rs
```

## Acceptance Criteria

- [ ] Every session runs `SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;` after login.
- [ ] `Required` password encryption fails closed when the server omits RSA negotiation.
- [ ] `ATTENTION` cancel writes `[0x06, 0x01, 0x00, 0x08, 0, 0, 0, 0]`, drains until `ATTN` ack, and marks `broken = true` on timeout.
- [ ] Fatal `TDS_EED` errors drain to the final `TDS_DONE` so the connection remains usable.
