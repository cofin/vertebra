---
type: Task
id: "ch05:t05"
chapter_id: ch05-dead-code-and-dedup
title: "Remove test-only SseHub::subscribe_response and PubSubBroker subscribe twins"
description: "Delete SseHub::subscribe_response, PubSubBroker::subscribe_pattern, and PubSubBroker::subscribe_with_replay, migrating tests and benchmarks to production try_subscribe_* methods while preserving CAP_REJECT_BODY and PubSubBroker::subscribe_raw."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t04"
read_set:
  - "src/rs/vertebra-http/src/sse.rs:415-545"
  - "src/rs/vertebra-http/src/sse.rs:1215-1226"
  - "src/rs/vertebra-http/src/sse.rs:1540-1560"
  - "src/rs/vertebra-http/src/sse.rs:1675-1689"
  - "src/rs/vertebra-http/src/pubsub.rs:450-525"
  - "src/rs/vertebra-http/tests/it/sse_hub.rs:20-45"
  - "src/rs/vertebra-http/tests/it/sse_hub.rs:485-505"
  - "src/rs/vertebra-http/tests/it/pubsub_broker.rs:10-80"
  - "src/rs/vertebra-http/tests/it/pubsub_broker.rs:150-240"
  - "src/rs/vertebra-http/benches/sse_hub.rs:50-75"
files:
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/pubsub.rs
tests:
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
  - src/rs/vertebra-http/benches/sse_hub.rs
estimated_loc: 120
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-sse
    resource: "repo:src/rs/vertebra-http/src/sse.rs::SseHub"
    title: "SseHub try_subscribe_response_with_guard vs subscribe_response twin"
  - id: http-pubsub
    resource: "repo:src/rs/vertebra-http/src/pubsub.rs::PubSubBroker"
    title: "PubSubBroker try_subscribe_* vs test-only subscribe_* twins"
tags:
  - rust-http
  - sse
  - pubsub
  - dead-code
---

# ch05:t05 — Remove Test-Only `SseHub::subscribe_response` and `PubSubBroker` Subscribe Twins

## Objective & Scope Boundary

Delete test-only convenience twins `SseHub::subscribe_response`, `PubSubBroker::subscribe_pattern`, and `PubSubBroker::subscribe_with_replay`, migrating all unit tests, integration tests, and benchmarks to the production capacity-aware `try_subscribe_*` methods[^http-sse][^http-pubsub].

Preserve `const CAP_REJECT_BODY` in `src/rs/vertebra-http/src/sse.rs` (referenced at lines 1220-1223 by the production `Acquired::Full` rejection branch) and preserve `PubSubBroker::subscribe_raw` (called in production by `src/rs/vertebra-http/src/realtime.rs:831`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/sse.rs:415-545`, `1215-1226`, `1540-1560`, and `1675-1689` — `try_subscribe_response_with_guard`, `subscribe_response`, live `CAP_REJECT_BODY` caller in `Acquired::Full`, and inline unit tests.
- `src/rs/vertebra-http/src/pubsub.rs:450-525` — `try_subscribe_raw`, `subscribe_raw`, `try_subscribe_pattern`, `subscribe_pattern`, `try_subscribe_with_replay`, and `subscribe_with_replay`.
- `src/rs/vertebra-http/tests/it/sse_hub.rs:20-45` and `485-505` — Integration tests calling `subscribe_response`.
- `src/rs/vertebra-http/tests/it/pubsub_broker.rs:10-80` and `150-240` — Integration tests calling `subscribe_pattern`, `subscribe_with_replay`, and `subscribe_response`.
- `src/rs/vertebra-http/benches/sse_hub.rs:50-75` — Benchmark calling `subscribe_response`.

## Contracts & Edge Cases

- **`src/rs/vertebra-http/src/sse.rs`**:
  - Delete only `pub fn subscribe_response`; keep `const CAP_REJECT_BODY` intact because the production `Acquired::Full` branch (`src/rs/vertebra-http/src/sse.rs:1220-1223`) references `Bytes::from_static(CAP_REJECT_BODY)`.
  - Update inline tests at lines 1547 and 1684 to call `hub.try_subscribe_response_with_guard(topic, None, None).expect("subscribe")` (and assert `None` on capacity exhaustion if tested).
- **`src/rs/vertebra-http/src/pubsub.rs`**:
  - Delete `pub fn subscribe_pattern` and `pub fn subscribe_with_replay`.
  - Keep `try_subscribe_raw`, `subscribe_raw` (live caller in `src/rs/vertebra-http/src/realtime.rs:831`), `try_subscribe_pattern`, and `try_subscribe_with_replay`.
- **Tests and benchmarks**:
  - Update `tests/it/sse_hub.rs`, `tests/it/pubsub_broker.rs`, and `benches/sse_hub.rs` to call `try_subscribe_response_with_guard(..., None).expect(...)`, `try_subscribe_pattern(...).expect(...)`, and `try_subscribe_with_replay(...).expect(...)`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| SSE replay, keepalive & capacity | `src/rs/vertebra-http/src/sse.rs`, `src/rs/vertebra-http/tests/it/sse_hub.rs` | `try_subscribe_response_with_guard` replays missed events and returns `None` when public topic capacity is full. |
| PubSub wildcard, replay & private topics | `src/rs/vertebra-http/tests/it/pubsub_broker.rs` | `try_subscribe_pattern` and `try_subscribe_with_replay` deliver public events and isolate private topics cleanly. |
| SSE benchmark compilation | `src/rs/vertebra-http/benches/sse_hub.rs` | `cargo check --bench sse_hub -p vertebra-http` compiles with zero warnings. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib sse::tests --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it sse_hub pubsub_broker --locked -q
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --bench sse_hub --locked
```

## Acceptance Criteria

- [ ] `SseHub::subscribe_response`, `PubSubBroker::subscribe_pattern`, and `PubSubBroker::subscribe_with_replay` are deleted.
- [ ] `const CAP_REJECT_BODY` (`sse.rs`) and `PubSubBroker::subscribe_raw` (`pubsub.rs`) remain intact for live production callers.
- [ ] All SSE/PubSub tests and `sse_hub` benchmark compile and pass via production `try_subscribe_*` methods.
