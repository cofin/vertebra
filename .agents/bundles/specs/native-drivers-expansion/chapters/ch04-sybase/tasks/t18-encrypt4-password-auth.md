---
type: Task
id: "ch04-sybase:t18"
chapter_id: ch04-sybase
title: "Implement ENCRYPT4 RSA password encryption"
description: "Create tds/auth.rs parsing the ENCRYPT4 challenge, encrypting nonce||password and a session key with RSA-OAEP-SHA1, and encoding LOGPWD3, REMPWD3, and SYMKEY replies."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t14"
  - "ch04-sybase:t17"
read_set:
  - "src/rs/vertebra-mysql/src/protocol.rs:267-296"
  - "src/rs/vertebra-sybase/src/tds/requests.rs::encode_param_block"
  - "src/rs/vertebra-sybase/tests/fixtures/README.md"
files:
  - src/rs/vertebra-sybase/src/tds/auth.rs
  - src/rs/vertebra-sybase/src/tds/mod.rs
tests:
  - src/rs/vertebra-sybase/src/tds/auth.rs
estimated_loc: 240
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
  - id: go-dblib-auth
    resource: https://github.com/SAP/go-dblib/blob/main/tds/login.go
    title: "Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies"
  - id: go-dblib-crypto
    resource: https://github.com/SAP/go-dblib/blob/main/tds/crypto.go
    title: "Apache-2.0 RSA-OAEP-SHA1 and symmetric key generation"
  - id: go-dblib-msg
    resource: https://github.com/SAP/go-dblib/blob/main/tds/packageMsg.go
    title: "Apache-2.0 TDS_MSG identifier table"
  - id: mysql-protocol
    resource: src/rs/vertebra-mysql/src/protocol.rs::encrypt_caching_sha2_rsa
    title: "Reference rsa crate OAEP-SHA1 public key encryption"
tags:
  - sybase
  - rust
  - tds5
  - auth
  - rsa
---

# Implement ENCRYPT4 RSA password encryption

## Objective & Scope Boundary

Implement the ENCRYPT4 password exchange as go-dblib does, with inline tests. Add `pub mod auth;` to `tds/mod.rs`. ENCRYPT, ENCRYPT2, and ENCRYPT3 are not implemented. [^go-dblib-auth] [^go-dblib-crypto] [^go-dblib-msg] [^mysql-protocol]

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/protocol.rs:267-296`
- `src/rs/vertebra-sybase/src/tds/requests.rs::encode_param_block`
- `src/rs/vertebra-sybase/tests/fixtures/README.md`

## Contracts & Edge Cases

- Message ids: `TDS_MSG_SEC_ENCRYPT = 1`, `TDS_MSG_SEC_ENCRYPT2 = 14`, `TDS_MSG_SEC_ENCRYPT3 = 30`, `TDS_MSG_SEC_LOGPWD3 = 31`, `TDS_MSG_SEC_REMPWD3 = 32`, `TDS_MSG_SEC_SYMKEY = 34`, `TDS_MSG_SEC_ENCRYPT4 = 35`. `CIPHER_RSA_OAEP_SHA1: i64 = 1` is the only accepted cipher suite.
- `pub struct Encrypt4Challenge { pub public_key_pem: Vec<u8>, pub nonce: Vec<u8> }`.
- `pub fn check_negotiation_msg(msg_id: u16) -> Result<(), SybaseError>` accepts `35`; ids `1`, `14`, and `30` return `SybaseError::auth` (`OperationalError`) naming the unsupported level.
- `pub fn parse_encrypt4_params(values: &[SybaseCellValue]) -> Result<Encrypt4Challenge, SybaseError>` requires exactly three values: `Int64` cipher suite equal to `1` (any other value is `OperationalError`), `Bytes` public key, `Bytes` nonce.
- `pub fn parse_rsa_public_key(pem: &[u8]) -> Result<RsaPublicKey, SybaseError>` trims trailing `NUL` and whitespace and parses PKCS#1 only (`RsaPublicKey::from_pkcs1_pem`).
- `pub fn rsa_encrypt(key: &RsaPublicKey, nonce: &[u8], secret: &[u8]) -> Result<Vec<u8>, SybaseError>` encrypts `nonce || secret` with `Oaep::new::<Sha1>()` (empty label) and zeroes the temporary plaintext buffer before it drops.
- `pub fn encode_encrypt4_reply(challenge: &Encrypt4Challenge, password: &str) -> Result<Vec<u8>, SybaseError>`:
  - `TDS_MSG` (`0x65`, status `1` has-args, id `31`) then `encode_param_block` with one `LONGBINARY` encrypted password.
  - `TDS_MSG` (id `32`, `REMPWD3`) then `encode_param_block` with one name/password pair: `VARCHAR` empty server name and `LONGBINARY` RSA-encrypted password. go-dblib sends this entry on every ENCRYPT4 login as the current-server credential.
  - `TDS_MSG` (id `34`, `SYMKEY`) then one `LONGBINARY` holding the RSA-OAEP-SHA1 encryption of `nonce || 32-byte session key`, the key drawn from `getrandom` (AES-256-CBC key length, as go-dblib generates).
  - The three blocks go out in this order: `LOGPWD3` (`31`), `REMPWD3` (`32`), `SYMKEY` (`34`).
- The SYMKEY key generation and wrapping follow go-dblib source; the `login_encrypt_*.bin` fixtures verify them against the server.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Round-trip | Ephemeral 2048-bit key, ENCRYPT4 | Private key decrypts `nonce || password` |
| Remote password | Second reply block | Empty `VARCHAR` name; `LONGBINARY` decrypts to `nonce || password` |
| Session key | Third reply block | `LONGBINARY` decrypts to `nonce || 32-byte session key` |
| Reply ids | `encode_encrypt4_reply` | `TDS_MSG` ids `31`, `32`, `34` in that order |
| PKCS#1 with NUL | `-----BEGIN RSA PUBLIC KEY-----...\0` | Parses |
| PKCS#8 key | `-----BEGIN PUBLIC KEY-----` | `Err(Operational)` |
| Older levels | `msg_id` `14` or `30` | `Err(Operational)` |
| Cipher suite 2 | `[Int64(2), Bytes, Bytes]` | `Err(Operational)` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tds::auth:: --quiet
```

## Acceptance Criteria

- [ ] Only ENCRYPT4 with cipher suite `1` succeeds; other levels and suites fail with `OperationalError`.
- [ ] No SHA-256 OAEP branch exists.
- [ ] `cargo test --lib tds::auth::` passes with all seven matrix rows.

[^go-dblib-auth]: `https://github.com/SAP/go-dblib/blob/main/tds/login.go` — Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies.
[^go-dblib-crypto]: `https://github.com/SAP/go-dblib/blob/main/tds/crypto.go` — Apache-2.0 RSA-OAEP-SHA1 and symmetric key generation.
[^go-dblib-msg]: `https://github.com/SAP/go-dblib/blob/main/tds/packageMsg.go` — Apache-2.0 TDS_MSG identifier table.
[^mysql-protocol]: `src/rs/vertebra-mysql/src/protocol.rs::encrypt_caching_sha2_rsa` — Reference rsa crate OAEP-SHA1 public key encryption.
