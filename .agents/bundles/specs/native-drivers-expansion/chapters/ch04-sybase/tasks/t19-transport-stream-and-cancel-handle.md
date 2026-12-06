---
type: Task
id: "ch04-sybase:t19"
chapter_id: ch04-sybase
title: "Implement the TCP/TLS stream and SybaseCancelHandle"
description: "Create transport.rs with SybaseStream over tokio TcpStream and tokio-rustls, timed dialing, and a local SybaseCancelState and SybaseCancelHandle."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t07"
  - "ch04-sybase:t08"
  - "ch04-sybase:t13"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:30-90"
  - "src/rs/vertebra-sybase/src/tls.rs::build_rustls_client_config"
files:
  - src/rs/vertebra-sybase/src/transport.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/transport.rs
estimated_loc: 230
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "Reference cancel state, cancel handle, and session loop"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Feature-gated vertebra-db modules and install_rustls_provider"
tags:
  - sybase
  - rust
  - transport
  - cancel
---

# Implement the TCP/TLS stream and SybaseCancelHandle

## Objective & Scope Boundary

Provide the byte stream and cancellation primitives the session uses, with inline tests. Add `mod transport;` to `lib.rs`. Nothing here references `vertebra_db::CancelHandle` or `TransportStream`, which live in the uncompiled `connection` module. [^mssql-transport] [^db-lib]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:30-90`
- `src/rs/vertebra-sybase/src/tls.rs::build_rustls_client_config`

## Contracts & Edge Cases

- `pub enum SybaseStream { Plain(TcpStream), Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>) }` implementing `AsyncRead` and `AsyncWrite`.
- `pub async fn dial(config: &SybaseClientConfig) -> Result<SybaseStream, SybaseError>` connects inside `tokio::time::timeout(config.connect_timeout, ...)`, sets `TCP_NODELAY`, and wraps with `TlsConnector` when `build_rustls_client_config` returns a config. Timeouts return `SybaseError::connection_failure`.
- `pub struct SybaseCancelState` (atomic armed flag plus `tokio::sync::Notify`) with `trigger()`, `take_armed() -> bool`, and `notified()`.
- `pub struct SybaseCancelHandle(Arc<SybaseCancelState>)` with `cancel()`; `Clone`, `Send`, and `Sync`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Cancel flag | `trigger()` then `take_armed()` twice | `true` then `false` |
| Notify wakes | Waiter on `notified()`, then `trigger()` | Waiter completes |
| Plain dial | Local `TcpListener` | `SybaseStream::Plain` |
| Dial timeout | Non-routable address, 50 ms | `Err(ConnectionFailure)` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib transport:: --quiet
```

## Acceptance Criteria

- [ ] `SybaseCancelHandle` is local to the crate.
- [ ] `cargo test --lib transport::` passes with all four matrix rows.

[^mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs` — Reference cancel state, cancel handle, and session loop.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Feature-gated vertebra-db modules and install_rustls_provider.
