---
type: Task
id: "ch08-rust-runtime:t23"
chapter_id: ch08-rust-runtime
title: "Delete dead pub items named in knowledge chapters"
description: "PA-36: delete runtime-crate pub items that have no production caller but are named in .agents/bundles/knowledge chapters, and update those chapters."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t02"
  - "ch08-rust-runtime:t12"
  - "ch08-rust-runtime:t22"
read_set:
  - "src/rs/vertebra-core/src/channel.rs::SpscRing::recv_view"
  - "src/rs/vertebra-core/src/channel.rs::SpscRing::recv_view_timeout"
  - "src/rs/vertebra-core/src/channel.rs::MpmcRing::recv_timeout_with"
  - "src/rs/vertebra-core/src/logger.rs::spawn_stdout"
  - "src/rs/vertebra-core/src/telemetry.rs::SpanRecord"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet::select_ring"
  - "src/rs/vertebra-http/src/server.rs::run_with_collector"
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
files:
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/logger.rs
  - src/rs/vertebra-core/src/telemetry.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-http/src/server.rs
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
tests:
  - src/rs/vertebra-core/tests/it/ring.rs
  - src/rs/vertebra-core/tests/it/mpmc.rs
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: f43d30d2
verification_evidence: "PA-36 dead knowledge-named pub items removed + 5 OKF chapters synced, 0 stale hits, clippy -D warnings + review_setup validate pass"
updated_at: "2026-12-06T09:25:00Z"
commit: f43d30d2
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 1, dead-pub risk)"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Edge case: dead symbol named in docs or a knowledge chapter"
tags:
  - rust
  - dead-code
  - knowledge
---

# Delete dead pub items named in knowledge chapters

## Objective & Scope Boundary

Delete Rust `pub` items that have no caller but are named in knowledge chapters. The root spec treats such symbols as public, so PA-36 covers them [^root-spec] [^scout-rust-runtime]. Class: `equivalent` for Rust callers.

## Bounded Read Manifest

The plan-time scan ran `git grep -n -w -F <name> -- src tools docs .agents` over every `pub` item in `vertebra-core`, `vertebra-http`, `vertebra-py`, `vertebra-bundler`, and `vertebra-storage`. These items had only their definition in code plus a knowledge-chapter mention:

- `vertebra-core/src/channel.rs`: `SpscRing::recv_view`, `SpscRing::recv_view_timeout`, `MpmcRing::recv_timeout_with` (`architecture/ipc/ring-buffers-and-shm.md`).
- `vertebra-core/src/logger.rs`: `AsyncLogCore::spawn_stdout` (`domains/telemetry/logging-tracing-and-genai.md`).
- `vertebra-core/src/telemetry.rs`: `SpanRecord` (`domains/telemetry/logging-tracing-and-genai.md`).
- `vertebra-core/src/transport/ring_pair.rs`: `TieredRingSet::select_ring`, a wrapper over the private `select_ring_with_bit` (`architecture/ipc/tiered-rings-and-batch-bridge.md`).
- `vertebra-http/src/server.rs`: `run_with_collector` (`domains/http/server-and-dispatch.md`).

## Contracts & Edge Cases

- Delete exactly the seven items above. Re-run the grep for each at start and keep any item that gained a production caller.
- `ipc.rs::FLAG_COMPRESSED` also has no Rust caller and a knowledge mention. It stays: it reserves bit 3 of the documented response-flag set.
- Delete each item's tests, then edit the knowledge sentence so it stays true for the remaining API. In `tiered-rings-and-batch-bridge.md`, the tier-routing sentence describes `select_ring_with_bit`.
- `try_recv_view`, `drain_with`, `run_with_collector_state`, and other named items with production callers stay.
- `SpanRecord` is `#[repr(C)]` but nothing reads or writes it across a boundary; deleting it changes no SHM layout.
- A further knowledge-named dead item found during execution goes to `/flow:revise`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Rings | `cargo test -p vertebra-core --test it -- ring mpmc` | Pass. |
| Crates build | `cargo check -p vertebra-core -p vertebra-http -p vertebra-py --all-targets` | Exit `0`. |
| Knowledge sync | `git grep -n -w -e recv_view -e recv_view_timeout -e recv_timeout_with -e spawn_stdout -e SpanRecord -e select_ring -e run_with_collector -- .agents/bundles/knowledge src` | No hits. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it --quiet -- ring mpmc
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --quiet
```

## Acceptance Criteria

- Each listed item is deleted, and its knowledge mention is gone or rewritten.
- No item with a production caller is removed.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 1, dead-pub risk).
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Edge case: dead symbol named in docs or a knowledge chapter.
