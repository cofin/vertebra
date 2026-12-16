---
type: Task
id: "ch07:t27"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add multiplexed RESP3 shared pub/sub socket in vertebra-resp (#477)"
description: "Add shared_pubsub_socket to RespConfig and wire SharedResp3PubSubMux across RespEngine and RespListenerCore so RESP3 commands and pub/sub push frames share one TCP socket."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t26"
read_set:
  - "src/rs/vertebra-resp/src/config.rs:375-416"
  - "src/rs/vertebra-resp/src/client.rs:80-160"
  - "src/rs/vertebra-resp/src/client.rs:391-485"
  - "src/rs/vertebra-resp/src/pubsub.rs:235-375"
  - "src/rs/vertebra-redis/tests/redis_client.rs:345-410"
  - "src/rs/vertebra-valkey/tests/valkey_client.rs:565-615"
files:
  - src/rs/vertebra-resp/src/config.rs
  - src/rs/vertebra-resp/src/client.rs
  - src/rs/vertebra-resp/src/pubsub.rs
tests:
  - src/rs/vertebra-redis/tests/redis_client.rs
  - src/rs/vertebra-valkey/tests/valkey_client.rs
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: resp-pubsub-rs
    resource: repo:src/rs/vertebra-resp/src/pubsub.rs::RespListenerCore
    title: "RESP pub/sub listener engine"
  - id: resp-client-rs
    resource: repo:src/rs/vertebra-resp/src/client.rs::RespEngine
    title: "RESP connection pool and command engine"
tags:
  - resp3
  - pubsub
  - redis
  - valkey
---

# Task ch07:t27 — Add multiplexed RESP3 shared pub/sub socket in vertebra-resp (#477)

## Objective & Scope Boundary

Add multiplexed RESP3 shared-socket pub/sub handling in `src/rs/vertebra-resp/{config.rs, client.rs, pubsub.rs}`[^resp-pubsub-rs][^resp-client-rs] so RESP3 connections can interleave normal request/reply commands and pub/sub push frames (`>message`, `>pmessage`, `>smessage`) on one shared socket when `shared_pubsub_socket` is enabled. Python and PyO3 forwarding is wired in `ch07:t28` (Redis) and `ch07:t29` (Valkey). Covers the Rust `vertebra-resp` core portion of GitHub issue `#477`.

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/config.rs:375-416` (`RespConfig`)
- `src/rs/vertebra-resp/src/client.rs:80-160` and `391-485` (`RespEngine`, `checkout_connection`, command execution)
- `src/rs/vertebra-resp/src/pubsub.rs:235-375` (`RespListenerCore`, `ensure_connected`, `send_sub_command`)
- `src/rs/vertebra-redis/tests/redis_client.rs:345-410` and `src/rs/vertebra-valkey/tests/valkey_client.rs:565-615`

## Contracts & Edge Cases

- Add `pub shared_pubsub_socket: bool` (default `false`) to `RespConfig` (and `RedisBuildOptions` / `RespConfig::build_redis`), returning `RespError::config(...)` if `shared_pubsub_socket == true` when `protocol_resp3 == false`.
- Add `SharedResp3PubSubMux` owned by `RespEngine` (`client.rs`) and add `RespListenerCore::from_engine(engine: Arc<RespEngine>)` alongside `RespListenerCore::new(config: Arc<RespConfig>)` in `pubsub.rs`.
- When `shared_pubsub_socket == true`, route both `RespEngine` commands and `RespListenerCore` subscribe/unsubscribe commands through the shared RESP3 multiplexed socket on `RespEngine`, demultiplexing RESP3 `Push` frames (`message`, `pmessage`, `smessage`, `subscribe`, `psubscribe`, `ssubscribe`, `unsubscribe`, `punsubscribe`, `sunsubscribe`) to subscribed listeners while completing request/reply futures on the same connection.
- Fail loud with `RespError::protocol(...)` if the server rejects `HELLO 3` while `shared_pubsub_socket == true`, and keep dedicated per-listener connections unchanged when `shared_pubsub_socket == false`.

## Test Matrix

- Extend `src/rs/vertebra-redis/tests/redis_client.rs` and `src/rs/vertebra-valkey/tests/valkey_client.rs`:
  - Interleaved commands and multiple RESP3 pub/sub listeners share one accepted TCP socket (`accept_count == 1`) when `shared_pubsub_socket == true`.
  - Enabling `shared_pubsub_socket == true` with `protocol_resp3 == false` fails with `RespError::config`.
  - Dedicated pub/sub listeners (`shared_pubsub_socket == false`) continue working without regression.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-resp -p vertebra-redis -p vertebra-valkey --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey
```

## Acceptance Criteria

- Issue `#477` Rust `vertebra-resp` shared RESP3 pub/sub socket criteria pass across `vertebra-resp`, `vertebra-redis`, and `vertebra-valkey` Rust tests.
