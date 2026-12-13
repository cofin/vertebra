---
type: Task
id: "ch05:t05"
chapter_id: ch05-dead-code-and-dedup
title: "Remove test-only SseHub::subscribe_response and PubSubBroker subscribe twins"
description: "Delete SseHub::subscribe_response, PubSubBroker::subscribe_pattern, and PubSubBroker::subscribe_with_replay, moving tests and the sse_hub benchmark onto the try_subscribe_* methods ingress calls while keeping CAP_REJECT_BODY and PubSubBroker::subscribe_raw."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t04"
read_set:
  - "src/rs/vertebra-http/src/sse.rs:412-432"
  - "src/rs/vertebra-http/src/sse.rs:507-541"
  - "src/rs/vertebra-http/src/sse.rs:1214-1224"
  - "src/rs/vertebra-http/src/sse.rs:1541-1549"
  - "src/rs/vertebra-http/src/sse.rs:1677-1689"
  - "src/rs/vertebra-http/src/pubsub.rs:453-514"
  - "src/rs/vertebra-http/tests/it/pubsub_broker.rs:14-20"
  - "src/rs/vertebra-http/tests/it/pubsub_broker.rs:216-232"
files:
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/pubsub.rs
tests:
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
  - src/rs/vertebra-http/benches/sse_hub.rs
estimated_loc: 90
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: b25f8745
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

`src/rs/vertebra-http/src/response.rs` subscribes through `SseHub::try_subscribe_response_with_guard`, `PubSubBroker::try_subscribe_with_replay`, and `PubSubBroker::try_subscribe_pattern`. The infallible wrappers `SseHub::subscribe_response`, `PubSubBroker::subscribe_pattern`, and `PubSubBroker::subscribe_with_replay` are called only by tests and one benchmark[^http-sse][^http-pubsub]. This task deletes the three wrappers and moves their callers onto the `try_*` methods.

Keep `const CAP_REJECT_BODY` in `sse.rs` (the `Acquired::Full` branch at `src/rs/vertebra-http/src/sse.rs:1216-1224` uses it) and keep `PubSubBroker::subscribe_raw` (`src/rs/vertebra-http/src/realtime.rs:832` calls it).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/sse.rs:412-432` — `try_subscribe_response_with_guard` signature.
- `src/rs/vertebra-http/src/sse.rs:507-541` — `subscribe_response` and `CAP_REJECT_BODY`.
- `src/rs/vertebra-http/src/sse.rs:1214-1224` — production use of `CAP_REJECT_BODY`.
- `src/rs/vertebra-http/src/sse.rs:1541-1549` and `1677-1689` — the two inline tests that call `subscribe_response`.
- `src/rs/vertebra-http/src/pubsub.rs:453-514` — `try_subscribe_raw` through `subscribe_with_replay`.
- `src/rs/vertebra-http/tests/it/pubsub_broker.rs:14-20` and `216-232` — integration callers of all three wrappers.

## Contracts & Edge Cases

**`src/rs/vertebra-http/src/sse.rs`**

- Delete `pub fn subscribe_response` with its doc comment.
- Inline tests `sweep_removes_idle_public_topic` and `publish_returns_encoded_event_when_topic_map_is_full`: replace `hub.subscribe_response(topic, None)` with `hub.try_subscribe_response_with_guard(topic, None, None).expect("subscribe")`.

**`src/rs/vertebra-http/src/pubsub.rs`**

- Delete `pub fn subscribe_pattern` and `pub fn subscribe_with_replay` with their doc comments.
- Keep `try_subscribe_raw`, `subscribe_raw`, `try_subscribe_pattern`, and `try_subscribe_with_replay`.

**Callers** (line numbers for HEAD `ea74084`)

| File | Lines | Replacement |
| --- | --- | --- |
| `src/rs/vertebra-http/tests/it/sse_hub.rs` | 30, 494 | `hub.try_subscribe_response_with_guard(topic, last_event_id, None).expect("subscribe")` with the same first two arguments |
| `src/rs/vertebra-http/tests/it/pubsub_broker.rs` | 19, 160, 224, 225 | `sse_hub.try_subscribe_response_with_guard(topic, None, None).expect("subscribe")` |
| `src/rs/vertebra-http/tests/it/pubsub_broker.rs` | 18, 219, 220, 221 | `broker.try_subscribe_pattern(pattern).expect("pattern subscription")` |
| `src/rs/vertebra-http/tests/it/pubsub_broker.rs` | 69, 223, 231 | `broker.try_subscribe_with_replay(topic, last_event_id).expect("replay subscription")` |
| `src/rs/vertebra-http/benches/sse_hub.rs` | 61 | `public.try_subscribe_response_with_guard("bench", None, None).expect("subscribe")` |

Edge cases:

- `broker.subscribe_raw(...)` calls in `tests/it/pubsub_broker.rs` stay as they are.
- Delete any `use` the compiler then reports as unused in `sse.rs` and `pubsub.rs`. Do not add `#[allow]` attributes.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| SSE replay, keepalive, and capacity | `src/rs/vertebra-http/src/sse.rs`, `src/rs/vertebra-http/tests/it/sse_hub.rs` | Existing replay, keepalive, sweep, and full-topic-map tests pass through `try_subscribe_response_with_guard`. |
| PubSub wildcard, replay, and private topics | `src/rs/vertebra-http/tests/it/pubsub_broker.rs` | Existing delivery and private-topic isolation assertions pass through `try_subscribe_pattern` and `try_subscribe_with_replay`. |
| Benchmark compile | `src/rs/vertebra-http/benches/sse_hub.rs` | `cargo check --bench sse_hub` succeeds with zero warnings. |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib sse::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --test it sse_hub -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --test it pubsub_broker -q
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --bench sse_hub
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression --locked -- -D warnings
```

## Acceptance Criteria

- [x] `rg -n "fn subscribe_response\b|fn subscribe_pattern\b|fn subscribe_with_replay\b" src/rs/vertebra-http/src` prints nothing.
- [x] `CAP_REJECT_BODY` and `PubSubBroker::subscribe_raw` are unchanged.
- [x] The SSE and PubSub tests, the `sse_hub` benchmark build, and Clippy pass with `--locked`.
