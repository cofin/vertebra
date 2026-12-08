---
type: Task
id: "ch04-sybase:t35"
chapter_id: ch04-sybase
title: "Add loopback login, ENCRYPT4, and TLS scenarios"
description: "Create loopback_wire/auth_tls.rs covering plain login, ENCRYPT4 login, fail-closed policies, older encryption levels, and strict TLS 1.3."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t34"
read_set:
  - "src/rs/vertebra-sybase/tests/loopback_wire/server.rs::LoopbackServer"
files:
  - src/rs/vertebra-sybase/tests/loopback_wire/auth_tls.rs
  - src/rs/vertebra-sybase/tests/loopback_wire/main.rs
tests:
  - src/rs/vertebra-sybase/tests/loopback_wire/auth_tls.rs
estimated_loc: 260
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
  - id: go-dblib-auth
    resource: https://github.com/SAP/go-dblib/blob/main/tds/login.go
    title: "Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies"
tags:
  - sybase
  - rust
  - testing
  - auth
  - tls
---

# Add loopback login, ENCRYPT4, and TLS scenarios

## Objective & Scope Boundary

Exercise the login paths end to end. Add `mod auth_tls;` to `main.rs`. [^mysql-loopback] [^go-dblib-auth]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/tests/loopback_wire/server.rs::LoopbackServer`

## Contracts & Edge Cases

- Plain login asserts the first batch after login equals `SESSION_BOOTSTRAP_SQL`.
- ENCRYPT4 login asserts the server decrypted `nonce || password`, received a 32-byte session key, and never saw the password in the `TDS_LOGIN` packet.
- `OfferEncrypt3` returns `OperationalError`.
- `password_encryption = Required` against `MockAuthMode::Plain` returns `OperationalError`.
- Wrong password under ENCRYPT4 returns `OperationalError` from `EED` `4002`.
- TLS 1.3 with the `rcgen` CA under `VerifyFull` and `TlsProfile::Strict` connects; without the CA it fails.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| ENCRYPT4 | `Encrypt4`, `Required` | Decrypted `nonce || password` matches; no plaintext in `TDS_LOGIN` |
| Older level | `OfferEncrypt3` | `Err(Operational)` |
| Fail closed | `Required` vs `Plain` | `Err(Operational)` |
| Strict TLS | `sybases://` with CA | Connects; fails without CA |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test loopback_wire --quiet
```

## Acceptance Criteria

- [ ] All login and TLS scenarios pass over real sockets.
- [ ] `cargo test --test loopback_wire` passes.

[^mysql-loopback]: `src/rs/vertebra-mysql/src/loopback.rs` — Reference in-process loopback wire server pattern.
[^go-dblib-auth]: `https://github.com/SAP/go-dblib/blob/main/tds/login.go` — Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies.
