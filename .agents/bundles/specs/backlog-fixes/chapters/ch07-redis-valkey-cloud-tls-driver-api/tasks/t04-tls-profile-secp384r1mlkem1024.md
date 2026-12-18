---
type: Task
id: "ch07:t04"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Expose SECP384R1MLKEM1024 in TlsProfile and update resp TLS comment (#538)"
description: "Include SECP384R1MLKEM1024 in TlsProfile::Strict key exchange groups and update the stale ring crypto provider doc comment in vertebra-resp."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/tls.rs:7-76"
  - "src/rs/vertebra-core/src/tls.rs:121-165"
  - "src/rs/vertebra-resp/src/lib.rs:44-48"
  - "src/rs/vertebra-resp/src/config.rs:1480-1505"
  - "src/rs/vertebra-resp/src/config.rs:1640-1705"
  - "src/rs/vertebra-sybase/src/tls.rs:280-300"
files:
  - src/rs/vertebra-core/src/tls.rs
  - src/rs/vertebra-resp/src/lib.rs
  - src/rs/vertebra-resp/src/config.rs
  - src/rs/vertebra-sybase/src/tls.rs
tests:
  - src/rs/vertebra-core/src/tls.rs
  - src/rs/vertebra-resp/src/config.rs
  - src/rs/vertebra-sybase/src/tls.rs
estimated_loc: 75
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: core-tls-rs
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "TlsProfile strict key exchange group selection"
tags:
  - tls
  - post-quantum
  - bugfix
completed_at: 2026-12-16T19:59:14Z
blocked_reason: null
---

# Task ch07:t04 — Expose SECP384R1MLKEM1024 in TlsProfile and update resp TLS comment (#538)

## Objective & Scope Boundary

Add `kx_group::SECP384R1MLKEM1024` to `TlsProfile::Strict::crypto_provider()` in `src/rs/vertebra-core/src/tls.rs`[^core-tls-rs] and update the stale `ring` doc comment on `ensure_rustls_provider` in `src/rs/vertebra-resp/src/lib.rs` to accurately reference `aws-lc-rs`. Covers the `TlsProfile` and `vertebra-resp` portion of GitHub issue `#538`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/tls.rs:7-76` (`TlsProfile`, `crypto_provider`)
- `src/rs/vertebra-core/src/tls.rs:121-165` (`strict_provider_offers_only_the_hybrid_and_p384_groups_on_tls13`)
- `src/rs/vertebra-resp/src/lib.rs:44-48` (`ensure_rustls_provider`)
- `src/rs/vertebra-resp/src/config.rs:1480-1505` and `1640-1705` (`TlsProfile::Strict` key-exchange group assertions)
- `src/rs/vertebra-sybase/src/tls.rs:280-300` (`TlsProfile::Strict` key-exchange group assertion)

## Contracts & Edge Cases

- Update `TlsProfile::Strict.crypto_provider()` to set `provider.kx_groups = vec![kx_group::X25519MLKEM768, kx_group::SECP384R1MLKEM1024, kx_group::SECP384R1]` and update `TlsProfile::Strict` and `crypto_provider` doc comments to list all three groups.
- Keep `TlsProfile::Compatible` unchanged (`aws-lc-rs` `default_provider()`).
- Update `src/rs/vertebra-resp/src/lib.rs:44` doc comment from `ring` to `aws-lc-rs`.

## Test Matrix

- Update `src/rs/vertebra-core/src/tls.rs:132` (`strict_provider_offers_only_the_hybrid_and_p384_groups_on_tls13`), `src/rs/vertebra-resp/src/config.rs:1487`, `1645`, and `1696`, and `src/rs/vertebra-sybase/src/tls.rs:291-294` to assert `groups == [NamedGroup::X25519MLKEM768, NamedGroup::secp384r1MLKEM1024, NamedGroup::secp384r1]` and `TLSv1_3` only.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core -p vertebra-resp -p vertebra-sybase --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core tls::tests && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp --lib config::tests && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tls::tests
```

## Acceptance Criteria

- `TlsProfile::Strict` exposes `SECP384R1MLKEM1024`, `vertebra-resp` references `aws-lc-rs`, and all `vertebra-core`, `vertebra-resp`, and `vertebra-sybase` `TlsProfile::Strict` tests pass with zero Clippy warnings (`Refs #538`).
