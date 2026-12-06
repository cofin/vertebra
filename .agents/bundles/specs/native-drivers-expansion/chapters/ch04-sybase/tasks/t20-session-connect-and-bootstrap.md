---
type: Task
id: "ch04-sybase:t20"
chapter_id: ch04-sybase
title: "Connect a SybaseSession with ENCRYPT4 login and autocommit bootstrap"
description: "Create session.rs running the login exchange, ENCRYPT4 negotiation, the Required and Auto password policies, USE database, and the SET CHAINED OFF bootstrap."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t16"
  - "ch04-sybase:t18"
  - "ch04-sybase:t19"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:84-200"
  - "src/rs/vertebra-sybase/src/tds/login.rs::encode_login_packet"
  - "src/rs/vertebra-sybase/src/tds/auth.rs::encode_encrypt4_reply"
files:
  - src/rs/vertebra-sybase/src/session.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/session.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "Reference cancel state, cancel handle, and session loop"
  - id: go-dblib-auth
    resource: https://github.com/SAP/go-dblib/blob/main/tds/login.go
    title: "Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies"
tags:
  - sybase
  - rust
  - session
  - auth
---

# Connect a SybaseSession with ENCRYPT4 login and autocommit bootstrap

## Objective & Scope Boundary

Open a ready-to-query session, with inline tests against an in-test socket peer. Add `mod session;` to `lib.rs`. Statement execution lands in `t21`. [^mssql-transport] [^go-dblib-auth]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:84-200`
- `src/rs/vertebra-sybase/src/tds/login.rs::encode_login_packet`
- `src/rs/vertebra-sybase/src/tds/auth.rs::encode_encrypt4_reply`

## Contracts & Edge Cases

- `pub const SESSION_BOOTSTRAP_SQL: &str = "SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;";`
- `pub struct SybaseSession { stream: SybaseStream, reader: TokenStreamReader, packet_size: usize, database: String, cancel: Arc<SybaseCancelState>, in_transaction: bool, broken: bool, query_timeout: Duration }`.
- `pub async fn connect(config: &SybaseClientConfig, cancel: Arc<SybaseCancelState>) -> Result<SybaseSession, SybaseError>`:
  - Validates, dials with `transport::dial`, and sends `PacketType::Login` carrying `encode_login_packet(config, request_encryption)`, where `request_encryption` is `true` unless `password_encryption == Disabled`.
  - On `LoginAck` status `7` (`TDS_LOG_NEGOTIATE`): `check_negotiation_msg`, read `ParamFmt` and `Params`, `parse_encrypt4_params`, send `encode_encrypt4_reply` as `PacketType::Normal`, then read until `LoginAck` status `5`, `Capability`, and the final `Done`.
  - `Required` with a server that answers status `5` without negotiation closes the stream and returns `SybaseError::auth("server did not negotiate password encryption")`.
  - `Auto` with a server that answers status `6` without negotiation redials once with `request_encryption = false`.
  - Applies `EnvChange` packet size and database values.
  - Runs `USE <database>` with bracket quoting when `config.database` differs from the server database; names with `]`, `NUL`, or control characters fail with `SybaseError::config` before sending.
  - Runs `SESSION_BOOTSTRAP_SQL` through a minimal language-batch round trip so every session starts unchained in autocommit mode.
- `is_broken()`, `in_transaction()`, `packet_size()`, and `database()` accessors.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Bootstrap literal | `SESSION_BOOTSTRAP_SQL` | Four `SET` statements starting with `SET CHAINED OFF` |
| Golden plain login | Peer replays `login_plain_server.bin` | Session opens with the fixture packet size and database |
| ENCRYPT4 login | Peer sends status `7`, id `35`, three params | Client replies with ids `31`, `32`, `34` in that order; session opens |
| Required without negotiation | Peer answers status `5` | `Err(Operational)` |
| Older level offered | Peer sends id `30` | `Err(Operational)` |
| Identifier guard | `database = "bad]name"` | `Err(Interface)` before `USE` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib session:: --quiet
```

## Acceptance Criteria

- [ ] Every session runs `SESSION_BOOTSTRAP_SQL` after login.
- [ ] `Required` fails closed when the server skips negotiation; only ENCRYPT4 is accepted.
- [ ] `cargo test --lib session::` passes with all six matrix rows.

[^mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs` — Reference cancel state, cancel handle, and session loop.
[^go-dblib-auth]: `https://github.com/SAP/go-dblib/blob/main/tds/login.go` — Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies.
