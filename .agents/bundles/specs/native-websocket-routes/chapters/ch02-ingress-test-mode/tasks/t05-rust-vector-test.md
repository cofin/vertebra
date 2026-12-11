---
type: Task
id: "native-websocket-routes:ch02:t05"
chapter_id: ch02-ingress-test-mode
title: Rust test for shared vectors
description: Load the shared admission vectors in a vertebra-http unit test and assert the extracted admit_upgrade gives the same outcome for every case.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch02:t01", "native-websocket-routes:ch02:t04"]
read_set:
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/tests/fixtures/realtime_admission.json
files:
  - src/rs/vertebra-http/src/realtime.rs
tests:
  - src/rs/vertebra-http/src/realtime.rs
estimated_loc: 90
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: e97686c146d6b4bb0b6e5825d5826b42fcb5588c
last_verified_at: 2026-12-11T17:16:53Z
last_verified_commit: ef917a9bb4007ebe356f807e9340d6ca8797c9b6
verification_evidence: "cargo test -p vertebra-http --no-default-features --lib realtime::tests: 11 passed, 1 ignored (admission_vectors with 28 cases included); clippy -D warnings and fmt --check clean"
sources:
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "admit_upgrade and the tests module"
  - id: mount-config
    resource: repo:src/rs/vertebra-http/src/config.rs::RealtimeMountConfig
    title: "Deserialize target for each vector's mount"
tags: [rust, realtime, conformance]
---

## Objective & Scope Boundary

Add one test to `realtime::tests` [^realtime-ingress] that runs every shared vector through the production `admit_upgrade`. A mismatch is fixed in the Python port, never in Rust behaviour.

## Bounded Read Manifest

- `realtime.rs`: `RealtimeIngress::new`, `RealtimeIngress::match_mount`, `admit_upgrade`, `ticket_digest`, `LocalGrantTable`, `GrantStore::Local`, the test helpers.
- The vector file.

## Contracts & Edge Cases

- Load with `include_str!("../tests/fixtures/realtime_admission.json")` and `serde_json` (already a dev-dependency).
- Deserialize `mount` straight into `RealtimeMountConfig` [^mount-config].
- Build `RealtimeIngress::new(&[mount], Arc::new(GrantStore::Local(LocalGrantTable::new(mount.max_pending))))` and seed `ingress.grants` with `put(record, now_ms)`, computing digests with `ticket_digest`.
- Call `ingress.match_mount(path)`. A `{"match": false}` case asserts `None`; every other case asserts a match and uses its topic.
- Build a `HeaderMap` from `headers`, call `admit_upgrade` with the matched mount and topic, and compare status, origin, selected protocol, and session hex.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `realtime::tests::admission_vectors` | Every case matches, with the case name in the failure message |

## Verification

Warm-up (not timed):

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib --no-run -q
```

Timed:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib realtime::tests::admission_vectors -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib --tests -q -- -D warnings
```

Planning measured this command at the plan commit: about 40 s for the cold build, 0.23 s for the timed `realtime::tests` run.

## Acceptance Criteria

- The test passes, and the rest of `realtime::tests` passes.
- Only the tests module changes.

[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^mount-config]: repo:src/rs/vertebra-http/src/config.rs::RealtimeMountConfig
