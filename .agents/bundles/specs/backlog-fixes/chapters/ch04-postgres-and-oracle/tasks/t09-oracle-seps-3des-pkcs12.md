---
type: Task
id: "ch04:t09"
chapter_id: ch04-postgres-and-oracle
title: "Support 3DES PKCS#12 wallets in Oracle SEPS credential loading (#460)"
description: "Implement RFC 7292 PKCS#12 PBE key/IV derivation (id=1, id=2) and 3-Key/2-Key TripleDES-CBC decryption for legacy ewallet.p12 and cwallet.sso SEPS wallets in vertebra-oracle."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/Cargo.toml:18-42"
  - "src/rs/vertebra-oracle/src/seps.rs:1-68"
  - "src/rs/vertebra-oracle/src/seps.rs:445-530"
  - "src/py/tests/unit/db/adapters/oracle/test_config.py:279-314"
files:
  - src/rs/vertebra-oracle/Cargo.toml
  - src/rs/vertebra-oracle/src/seps.rs
tests:
  - src/py/tests/unit/db/adapters/oracle/test_config.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: ora-seps
    resource: repo:src/rs/vertebra-oracle/src/seps.rs::pkcs12_kdf
    title: "Oracle SEPS PKCS#12 KDF and cipher decryption"
  - id: ora-cargo
    resource: repo:src/rs/vertebra-oracle/Cargo.toml
    title: "vertebra-oracle crate dependencies"
tags:
  - oracle
  - seps
  - pkcs12
  - 3des
completed_at: 2026-12-16T01:41:41Z
blocked_reason: null
---

# Task ch04:t09 — Support 3DES PKCS#12 wallets in Oracle SEPS credential loading (#460)

## Objective & Scope Boundary

Add legacy 3DES PKCS#12 PBE decryption support for `ewallet.p12` and `cwallet.sso` SEPS wallets in `src/rs/vertebra-oracle/src/seps.rs`[^ora-seps] using the `des` crate already locked in `src/rs/Cargo.lock`, wired in `src/rs/vertebra-oracle/Cargo.toml`[^ora-cargo]. Covers GitHub issue `#460` only.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/Cargo.toml:18-42`
- `src/rs/vertebra-oracle/src/seps.rs:1-68` (supported ciphers & OIDs)
- `src/rs/vertebra-oracle/src/seps.rs:445-530` (`encode_pkcs12_bmp_password`, `pkcs12_kdf`)
- `src/py/tests/unit/db/adapters/oracle/test_config.py:279-314` (`test_oracle_config_forwards_seps_wallet_and_session_callback`)

## Contracts & Edge Cases

- Add `des = "0.8"` (matching `Cargo.lock` `des 0.8.1`, with `cbc` `0.2` or `cipher` compatibility) to `src/rs/vertebra-oracle/Cargo.toml` — verify compatibility with `cbc = "0.2"` in `vertebra-oracle/Cargo.toml` or implement standard CBC block chaining over `des::TdesEde3` / `des::TdesEde2` (`cipher::BlockDecrypt`) without changing `Cargo.lock` versions.
- Support RFC 7292 §B.2 / Appendix C PKCS#12 PBE OIDs:
  - `1.2.840.113549.1.12.1.3` (`pbeWithSHAAnd3-KeyTripleDES-CBC`, 24-byte key via `pkcs12_kdf(Sha1, id=1)` + 8-byte IV via `pkcs12_kdf(Sha1, id=2)`).
  - `1.2.840.113549.1.12.1.4` (`pbeWithSHAAnd2-KeyTripleDES-CBC`, 16-byte key via `pkcs12_kdf(Sha1, id=1)` + 8-byte IV via `pkcs12_kdf(Sha1, id=2)`).
- Parse `pkcs-12PbeParams` (`SEQUENCE { salt OCTET STRING, iterations INTEGER }`), charge `WorkBudget::charge_iterations` and `charge_encrypted_blob`, decrypt CBC + validate PKCS#7 padding in constant-time/zeroized `Zeroizing<Vec<u8>>` buffers, and keep modern PBES2/AES-CBC defaults and `MacData` HMAC validation intact.
- Reject truncated ciphertexts, non-8-byte-aligned 3DES payloads, invalid PKCS#7 padding, or mismatched passwords with `OracleError::Auth(DECRYPT_FAILURE_MSG)` without leaking plaintext.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `src/rs/vertebra-oracle/src/seps.rs` encrypting synthetic SEPS `SecretBag` PFX and SSO-prefixed `cwallet.sso` payloads with both `pbeWithSHAAnd3-KeyTripleDES-CBC` and `pbeWithSHAAnd2-KeyTripleDES-CBC`, verifying successful credential resolution, wrong-password rejection, and KDF iteration budget enforcement.
- Extend `src/py/tests/unit/db/adapters/oracle/test_config.py` with a 3DES-encrypted PKCS#12 test wallet verified through `OracleConfig`.

## Verification

```bash
make dev-ext EXT=oracle && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle seps && uv run --no-sync ruff check src/py/tests/unit/db/adapters/oracle/test_config.py && uv run --no-sync mypy src/py/tests/unit/db/adapters/oracle/test_config.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_config.py -q --tb=short
```

## Acceptance Criteria

- Issue `#460` criteria pass: 3DES-encrypted PKCS#12 test wallets (`ewallet.p12` and `cwallet.sso`) decrypt cleanly in `vertebra-oracle` and `test_config.py` with strict validation preserved.
- `make dev-ext EXT=oracle`, `cargo test -p vertebra-oracle seps`, `ruff`, `mypy`, and `test_config.py` pass.
