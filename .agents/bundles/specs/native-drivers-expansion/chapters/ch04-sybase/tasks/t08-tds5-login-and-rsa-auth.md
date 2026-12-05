---
type: Task
id: "ch04-sybase:t08"
chapter_id: ch04-sybase
title: "Implement TDS 5.0 login, capabilities, and RSA password encryption"
description: "Create tds/login.rs and tds/auth.rs encoding 512-byte TDS_LOGIN packets, TDS_CAPABILITY tokens, and RSA OAEP password replies for TDS_MSG_SEC_ENCRYPT3 and ENCRYPT2."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t03"
  - "ch04-sybase:t04"
read_set:
  - "src/rs/vertebra-mysql/src/protocol.rs:285-320"
  - "src/rs/vertebra-sybase/src/config.rs:1-80"
  - "src/rs/vertebra-sybase/src/tds/packet.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/tds/login.rs
  - src/rs/vertebra-sybase/src/tds/auth.rs
tests:
  - src/rs/vertebra-sybase/src/tds/auth.rs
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
  - id: mysql-protocol
    resource: src/rs/vertebra-mysql/src/protocol.rs
    title: "Reference rsa crate OAEP PEM public key encryption"
tags:
  - sybase
  - rust
  - tds5
  - auth
  - rsa
---

# Implement TDS `5.0` login, capabilities, and RSA password encryption

## Objective & Scope Boundary

Implement clean-room TDS `5.0` `TDS_LOGIN` encoding, `TDS_CAPABILITY` (`0xE2`) negotiation masks, and RSA asymmetric password encryption (`TDS_MSG_SEC_ENCRYPT3` and `TDS_MSG_SEC_ENCRYPT2`) using workspace `rsa` `0.9`. Copy zero LGPL code. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/protocol.rs:285-320`
- `src/rs/vertebra-sybase/src/config.rs:1-80`
- `src/rs/vertebra-sybase/src/tds/packet.rs:1-80`

## Contracts & Edge Cases

- `tds/login.rs`:
  - Constants (verified against Apache-2.0 `SAP/go-dblib`): `TDS_LOGIN_FIXED_LEN: usize = 512`, `TDS_TOKEN_CAPABILITY: u8 = 0xE2`, `TDS_SEC_LOG_ENCRYPT: u8 = 0x01`, `TDS_SEC_LOG_ENCRYPT2: u8 = 0x20`, `TDS_SEC_LOG_ENCRYPT3: u8 = 0x80` (`0x40` is `TDS_SEC_LOG_NONCE`), `TDS_LOG_SUCCEED: u8 = 5`, `TDS_LOG_FAIL: u8 = 6`, `TDS_LOG_NEGOTIATE: u8 = 7`.
  - Helper `write_fixed_ascii(buf: &mut [u8], field_len: usize, value: &str)` copies up to `field_len` UTF-8 bytes, zero-pads remaining bytes, and writes actual length in trailing byte.
  - `pub fn encode_capability_token() -> Vec<u8>` appends `TDS_CAPABILITY` (`0xE2`), LE length, `TDS_CAP_REQUEST` (`0x01`) bitmask (enabling language, dynamic, wide `TDS_ROWFMT2`, `utf8`, date/time, bigdatetime/bigtime, exact numeric/decimal, unsigned ints, `unichar`/`unitext`, `longchar`/`longbinary`, `TDS_MSG`, `TDS_EED`, `TDS_DYNAMIC2`), and `TDS_CAP_RESPONSE` (`0x02`) bitmask (declining unsupported bulk/RPC callbacks).
  - `pub fn encode_login_payload(config: &SybaseClientConfig) -> Vec<u8>`:
    - Set little-endian descriptors: `lint2 = 3`, `lint4 = 1`, `lchar = 6`, `lflt = 10`, `ldate = 9`, `lflt4 = 13`, `ldate4 = 17`.
    - Set TDS version `[5, 0, 0, 0]`, `lcharset = config.charset`, `lpacketsize = config.packet_size.to_string()`.
    - When `password_encryption` is `Auto` or `Required`, set `lseclogin = TDS_SEC_LOG_ENCRYPT | TDS_SEC_LOG_ENCRYPT2 | TDS_SEC_LOG_ENCRYPT3` (`0xA1`) and leave `lpassword` empty for the RSA key challenge. For `Auto` on servers without `net password encryption reqd`, `transport.rs` retries once with plaintext `lpassword` only when the server returns `TDS_LOG_FAIL` without `TDS_LOG_NEGOTIATE`. When `password_encryption == Required`, never send plaintext `lpassword`.
    - Append `encode_capability_token()` immediately after byte `512`.
  - `pub struct NegotiatedCapabilities { pub wide_rowfmt: bool, pub wide_dynamic: bool, pub bigdatetime: bool }`.
- `tds/auth.rs`:
  - Message ID constants (verified against Apache-2.0 `SAP/go-dblib/tds/packageMsg.go`): `TDS_MSG_SEC_ENCRYPT2: u16 = 14` (`0x0E`), `TDS_MSG_SEC_LOGPWD2: u16 = 15` (`0x0F`), `TDS_MSG_SEC_ENCRYPT3: u16 = 30` (`0x1E`), `TDS_MSG_SEC_LOGPWD3: u16 = 31` (`0x1F`), `TDS_MSG_SEC_ENCRYPT4: u16 = 35` (`0x23`).
  - Cipher suite bits: `CIPHER_RSA_OAEP_SHA1: u32 = 0x0000_0001`, `CIPHER_RSA_OAEP_SHA256: u32 = 0x0000_0002`.
  - `pub struct RsaChallenge { pub msg_id: u16, pub cipher_suite: u32, pub public_key_pem: Vec<u8>, pub nonce: Vec<u8> }`.
  - `pub fn parse_rsa_public_key(pem: &[u8]) -> Result<RsaPublicKey, SybaseError>` trims trailing `NUL`/whitespace and parses PKCS#8 (`from_public_key_pem`) or PKCS#1 (`from_pkcs1_pem`).
  - `pub fn encrypt_rsa_password(challenge: &RsaChallenge, password: &str) -> Result<Vec<u8>, SybaseError>`:
    - Concatenate `challenge.nonce` and `password.as_bytes()` into a temporary `Vec<u8>`.
    - Use `Oaep::new::<Sha256>()` when `matches!(msg_id, TDS_MSG_SEC_ENCRYPT3 | TDS_MSG_SEC_ENCRYPT4)` and `cipher_suite & CIPHER_RSA_OAEP_SHA256 != 0`; otherwise use `Oaep::new::<Sha1>()`.
    - Fill the temporary plaintext buffer with zeros before dropping it.
  - `pub fn encode_encrypted_login_reply(challenge: &RsaChallenge, ciphertext: &[u8]) -> Vec<u8>` emits `TDS_MSG` (`0x65`, `status = 0x01`, `TDS_MSG_SEC_LOGPWD3` `31` for `ENCRYPT3`/`ENCRYPT4` or `TDS_MSG_SEC_LOGPWD2` `15` for `ENCRYPT2`), `TDS_PARAMFMT` (`0xEC`), and `TDS_PARAMS` (`0xD7`) containing the `LONGBINARY` encrypted password blob (and empty remote-password entry when replying to `ENCRYPT3`/`ENCRYPT4`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Fixed login length | `encode_login_payload(&cfg)` | Starts with 512-byte record followed by `0xE2` token |
| Required encryption omits pw | `password_encryption = Required` | Plaintext password bytes never appear in login payload |
| OAEP-SHA256 round-trip | Ephemeral 2048-bit RSA key, `ENCRYPT3` | Server decrypts `nonce || password` verbatim |
| OAEP-SHA1 round-trip | Ephemeral 2048-bit RSA key, `ENCRYPT2` | Server decrypts `nonce || password` verbatim |
| PKCS#1 PEM with trailing NUL | `-----BEGIN RSA PUBLIC KEY-----\n...\0` | Parses cleanly without error |
| Corrupt PEM input | `b"not-a-key"` | `Err(OperationalError)` auth error |
| Reply message ID | `ENCRYPT3` challenge | Reply `TDS_MSG` carries `TDS_MSG_SEC_LOGPWD3` (`31`) |

## Verification

Check Rust 2024 formatting on both files. Compiled RSA round-trip tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/tds/login.rs src/rs/vertebra-sybase/src/tds/auth.rs
```

## Acceptance Criteria

- [ ] `TDS_LOGIN` encodes TDS version `5.0.0.0`, little-endian type flags, and `TDS_CAPABILITY` (`0xE2`).
- [ ] `Required` encryption never serializes plaintext password bytes in `TDS_LOGIN`.
- [ ] Both `TDS_MSG_SEC_ENCRYPT3` (OAEP-SHA256) and `TDS_MSG_SEC_ENCRYPT2` (OAEP-SHA1) round-trip against ephemeral RSA keys.
- [ ] Temporary plaintext buffer is zeroed before drop.
