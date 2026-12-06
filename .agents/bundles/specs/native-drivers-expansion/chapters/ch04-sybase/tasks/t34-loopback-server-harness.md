---
type: Task
id: "ch04-sybase:t34"
chapter_id: ch04-sybase
title: "Build the offline loopback TDS 5.0 server harness"
description: "Create the loopback_wire test target with an in-process Tokio TDS 5.0 server that replays golden fixtures and scripted token streams over real TCP and TLS sockets."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t04"
  - "ch04-sybase:t24"
read_set:
  - "src/rs/vertebra-mysql/src/loopback.rs:410-445"
  - "src/rs/vertebra-sybase/src/client.rs::SybaseClient"
  - "src/rs/vertebra-sybase/tests/fixtures/README.md"
files:
  - src/rs/vertebra-sybase/tests/loopback_wire/main.rs
  - src/rs/vertebra-sybase/tests/loopback_wire/server.rs
tests:
  - src/rs/vertebra-sybase/tests/loopback_wire/main.rs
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
  - id: mysql-loopback
    resource: src/rs/vertebra-mysql/src/loopback.rs
    title: "Reference in-process loopback wire server pattern"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - testing
  - loopback
---

# Build the offline loopback TDS 5.0 server harness

## Objective & Scope Boundary

Provide the server half of the loopback tests. `tests/loopback_wire/main.rs` declares `mod server;` and one smoke test; `t35` and `t36` add their scenario modules. [^mysql-loopback] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/loopback.rs:410-445`
- `src/rs/vertebra-sybase/src/client.rs::SybaseClient`
- `src/rs/vertebra-sybase/tests/fixtures/README.md`

## Contracts & Edge Cases

- `pub enum MockAuthMode { Plain, Encrypt4, OfferEncrypt3, RejectPlain }`.
- `pub struct LoopbackConfig { auth_mode, tls: bool, expected_user, expected_password, delay_query_ms: u64, chained_ddl_error: bool }`.
- `LoopbackServer::start(cfg)` binds `127.0.0.1:0`, optionally builds an `rcgen` self-signed certificate (exposing `ca_pem`) for `tokio-rustls` TLS 1.3, records received SQL batches and dynamic operations in `Arc<Mutex<Vec<String>>>` (every `std::sync::Mutex` lock recovers from poison via `.unwrap_or_else(PoisonError::into_inner)` or `vertebra_db::py_cursor::lock_state` per PA-22), and aborts its accept task on `Drop`.
- Plain login replays `login_plain_server.bin`; the golden SELECT replays `select_types_server.bin` when the received batch matches `select_types_client.bin`.
- `Encrypt4` generates an RSA key, sends `LoginAck` status `7`, `Msg` id `35`, `ParamFmt` (`INT4`, `LONGBINARY`, `LONGBINARY`), `Params` (`1`, PKCS#1 PEM, nonce), and `Done`, then decrypts the `LOGPWD3`, `REMPWD3`, and `SYMKEY` blocks and records the plaintexts.
- Scripted replies support multi-packet fragmentation (512 bytes before the packet size `EnvChange`), `EED` errors (`2762`, `2601`, `1205`, `4002`), `ReturnStatus`, dynamic prepare, execute, and deallocate acknowledgements, and `ATTENTION` acknowledgement with `Done` `ATTN`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Smoke | Plain login plus `SELECT 1` | Connects; first recorded batch is `SESSION_BOOTSTRAP_SQL` |
| Clean shutdown | Drop the server | Accept task stops; port released |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test loopback_wire --quiet
```

## Acceptance Criteria

- [ ] The harness uses real sockets on `127.0.0.1:0` and replays the golden fixtures.
- [ ] `cargo test --test loopback_wire` passes.

[^mysql-loopback]: `src/rs/vertebra-mysql/src/loopback.rs` — Reference in-process loopback wire server pattern.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
