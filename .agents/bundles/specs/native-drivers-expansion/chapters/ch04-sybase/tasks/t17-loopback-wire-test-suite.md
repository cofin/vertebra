---
type: Task
id: "ch04-sybase:t17"
chapter_id: ch04-sybase
title: "Build offline loopback TDS 5.0 wire server and Rust tests"
description: "Create an async Tokio loopback TDS 5.0 test server and integration tests covering login, RSA ENCRYPT3/ENCRYPT2, TLS 1.3, bootstrap, dynamic SQL, codecs, Arrow, and cancel."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t15"
read_set:
  - "src/rs/vertebra-sybase/src/transport.rs:1-80"
  - "src/rs/vertebra-sybase/src/client.rs:1-80"
  - "src/rs/vertebra-mysql/src/loopback.rs:410-445"
files:
  - src/rs/vertebra-sybase/tests/common/mod.rs
tests:
  - src/rs/vertebra-sybase/tests/loopback_wire.rs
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
  - id: mysql-loopback
    resource: src/rs/vertebra-mysql/src/loopback.rs
    title: "Reference RSA OAEP loopback server verification pattern"
  - id: research-dossier
    resource: .agents/bundles/research/native-drivers-for-remaining-engines_20261205.md
    title: "SAP ASE offline wire verification scope"
tags:
  - sybase
  - rust
  - testing
  - tds5
  - loopback
---

# Build offline loopback TDS `5.0` wire server and Rust tests

## Objective & Scope Boundary

Create an in-process Tokio loopback TDS `5.0` server in `src/rs/vertebra-sybase/tests/common/mod.rs` and end-to-end Rust wire tests in `src/rs/vertebra-sybase/tests/loopback_wire.rs` exercising `SybaseClient` over real TCP and TLS sockets without Docker.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/transport.rs:1-80`
- `src/rs/vertebra-sybase/src/client.rs:1-80`
- `src/rs/vertebra-mysql/src/loopback.rs:410-445`

## Contracts & Edge Cases

- `tests/common/mod.rs`:
  - `pub enum MockAuthMode { Plain, RsaEncrypt3Sha256, RsaEncrypt2Sha1, RejectPlainNoNegotiate }`.
  - `pub struct LoopbackServerConfig { pub auth_mode: MockAuthMode, pub tls: bool, pub expected_user: String, pub expected_password: String, pub delay_query_ms: u64, pub simulate_error_2762_when_chained: bool }`.
  - `LoopbackSybaseServer::start(cfg)` binds `127.0.0.1:0`, optionally generates a self-signed certificate via `rcgen` returning `ca_pem: Option<Vec<u8>>` for `tokio-rustls` TLS `1.3` connections, records all received SQL batches and dynamic operations in `Arc<Mutex<Vec<String>>>`, and spawns an accept task aborted on `Drop`.
  - Supports multi-packet `TDS_REPLY` fragmentation (`packet_size = 512` before `ENVCHANGE` `4096`), `TDS_ROWFMT` and `TDS_ROWFMT2`, `TDS_EED` error tokens (`2762`, `2601`, `1205`, `4002`), `TDS_RETURNSTATUS`, `TDS_DYNAMIC` prepare/exec/dealloc, and `ATTENTION` (`0x06`) packet reply with `TDS_DONE` (`ATTN = 0x0020`).
- `tests/loopback_wire.rs` test cases:
  - Plain login plus assertion that the very first SQL batch after login equals `SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;`.
  - RSA `TDS_MSG_SEC_ENCRYPT3` (OAEP-SHA256) login decrypting `nonce || password` and asserting raw password never appeared in the initial `TDS_LOGIN` packet.
  - RSA `TDS_MSG_SEC_ENCRYPT2` (OAEP-SHA1) login success and wrong-password `OperationalError` rejection.
  - Fail-closed rejection when client sets `password_encryption = Required` against a plain server (`MockAuthMode::Plain`).
  - TLS `1.3` loopback connection with `rcgen` `ca_pem` under `TlsMode::VerifyFull` and `TlsProfile::Strict` (plus verification failure when `ca_pem` is omitted).
  - Language batch returning every core ASE datatype (`INT4`, `NUMERICN` positive and negative, `MONEY`, `VARCHAR`, `UNICHAR`, `TEXT`, `UNITEXT`, `IMAGE`, `DATE`, `BIGTIME`, `BIGDATETIME`, `BIT`, `NULL`).
  - Zero-row `select_to_arrow` and `stream_arrow_batches` returning a valid `VTBARROW` IPC stream preserving explicit Arrow column schema (`0` rows).
  - Parameterized `TDS_DYNAMIC` prepare, cached reuse on second execution, LRU eviction sending `TDS_DYN_DEALLOC`, and `use_database` resetting the cache.
  - Explicit `BEGIN TRANSACTION` / `COMMIT` / `ROLLBACK` / `SAVE TRANSACTION` commands plus ASE Error `2762` mapping.
  - Out-of-band `ATTENTION` cancel interrupting a delayed query, receiving `QueryCancelledError` (SQLSTATE `57014`), and keeping the session synchronized for the next `SELECT 1`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Bootstrap ordering | Connect + `SELECT 1` | First recorded batch is exact 4-statement `SET CHAINED OFF; ...` |
| RSA `ENCRYPT3` login | `password_encryption = Required` | Decrypted `nonce \|\| pw` matches; no plaintext in `TDS_LOGIN` |
| RSA fail-closed | `Required` vs plain server | `Err(Operational)` auth error |
| Strict TLS `1.3` | `sybases://` + `rcgen` CA | Connects cleanly; fails without CA |
| Zero-row Arrow | `SELECT` with `0` rows | Valid IPC stream with explicit field names and types |
| Dynamic SQL LRU | Capacity `1`, 2 queries | Sends `PREPARE`, `EXEC`, `DEALLOC`, `PREPARE`, `EXEC` |
| `ATTENTION` cancel | `delay_query_ms = 5000`, trigger cancel | Returns `QueryCancelled` (`57014`), subsequent query succeeds |

## Verification

Check Rust 2024 formatting and run the compiled loopback TDS `5.0` wire integration test suite directly (`t01` registered the crate and `t15` wired `src/lib.rs`).

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/tests/common/mod.rs src/rs/vertebra-sybase/tests/loopback_wire.rs
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test loopback_wire --locked --quiet
```

## Acceptance Criteria

- [ ] Loopback server tests real TCP and `tokio-rustls` sockets on `127.0.0.1:0` with clean drop shutdown.
- [ ] All ten integration scenarios pass with zero sleeps longer than necessary for cancellation handoff.
- [ ] Zero LGPL code or hardcoded ports are used.
