---
type: Task
id: "native-websocket-routes:ch02:t01"
chapter_id: ch02-ingress-test-mode
title: Extract Rust admit_upgrade
description: Move the transport, origin, ticket offer, grant consume, and socket-credential checks out of handle_realtime_upgrade into a pure admit_upgrade function without changing behaviour, and cover it with unit tests.
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/config.rs
  - Makefile
files:
  - src/rs/vertebra-http/src/realtime.rs
tests:
  - src/rs/vertebra-http/src/realtime.rs
estimated_loc: 120
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: a7a539df30bf012b2099818d7e8e0c4861ea5faf
last_verified_at: 2026-12-11T16:08:32Z
last_verified_commit: a7a539df30bf012b2099818d7e8e0c4861ea5faf
verification_evidence: "cargo test -p vertebra-http --no-default-features --lib realtime::tests: 13 passed, 1 ignored; clippy -D warnings and fmt --check clean"
sources:
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "handle_realtime_upgrade, parse_offer, origin_allowed, GrantStore, has_bearer_authorization"
  - id: makefile
    resource: repo:Makefile
    title: "rs-test environment for PyO3-linked Rust tests"
tags: [rust, realtime, refactor]
---

## Objective & Scope Boundary

Make one behaviour-preserving extraction (chapter section 2.2) [^realtime-ingress]. Production and the ch02:t05 vector test then call the same function. No status, order, header, or grant behaviour changes.

## Bounded Read Manifest

- `realtime.rs`: `handle_realtime_upgrade` from the transport check through the ticket and credential branch; `parse_offer`, `TicketOffer`, `origin_allowed`, `ticket_digest`, `GrantStore::consume`, `has_bearer_authorization`; the `mod tests` helpers `grant` and `consume`.
- `config.rs`: `RealtimeMountConfig`.
- `Makefile`: `rs-test` environment lines [^makefile].

## Symbol & Signature Contracts

- `admit_upgrade` and `AdmittedUpgrade` as in chapter section 2.2, `pub(crate)`.
- `handle_realtime_upgrade` computes `bind_is_loopback = state.config.bind.ip().is_loopback()`, calls `admit_upgrade(config, headers, topic, secure, bind_is_loopback, &realtime.grants, unix_now_ms())`, maps `Err(status)` to `rejection(status)`, and continues with `origin`, `selected`, and `session` from the result.

## Edge Cases & Error Semantics

| Case | Status |
| --- | --- |
| Not secure, loopback opt-out | 403 |
| Two `Origin` headers or a disallowed origin | 403 |
| Invalid ticket offer | 403 |
| Ticket without origin or selected protocol | 403 |
| Ticket with no matching grant | 401 |
| No ticket, socket credentials off, or no origin and no bearer | 401 |

## Public-Seam Test Blueprint

| Test | Asserts |
| --- | --- |
| `realtime::tests::admit_upgrade_ticket_path_returns_session` | Origin, selected protocol, session bytes |
| `realtime::tests::admit_upgrade_rejections_keep_order` | One case per status row above |
| `realtime::tests::admit_upgrade_spends_grant_on_mismatch` | Second consume fails |

## Verification

Warm-up (not timed):

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib --no-run -q
```

Timed:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib realtime::tests -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib --tests -q -- -D warnings
```

Planning ran this check at the plan commit: the `--no-default-features` warm-up builds cold in about 40 s, and the timed `realtime::tests` run takes 0.23 s.

## Acceptance Criteria

- New and existing `realtime::tests` pass.
- `handle_realtime_upgrade` keeps every status and check order.

## Notes & Discoveries

`AdmittedUpgrade` derives `Debug`, `PartialEq`, and `Eq` so the tests compare whole outcomes.

[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^makefile]: repo:Makefile
