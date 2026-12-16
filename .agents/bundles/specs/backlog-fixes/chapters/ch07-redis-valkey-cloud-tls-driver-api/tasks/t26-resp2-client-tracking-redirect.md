---
type: Task
id: "ch07:t26"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add RESP2 CLIENT TRACKING REDIRECT support in vertebra-resp (#477)"
description: "Support RESP2 CLIENT TRACKING ON REDIRECT <client_id> using a dedicated tracking connection or listener id for push invalidations on RESP2 servers."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t23"
read_set:
  - "src/rs/vertebra-resp/src/tracking.rs:182-231"
  - "src/rs/vertebra-resp/src/transport.rs:251-315"
  - "src/rs/vertebra-resp/src/client.rs:435-485"
  - "src/rs/vertebra-redis/tests/redis_client.rs:345-408"
  - "src/rs/vertebra-valkey/tests/valkey_client.rs:565-610"
files:
  - src/rs/vertebra-resp/src/tracking.rs
  - src/rs/vertebra-resp/src/transport.rs
  - src/rs/vertebra-resp/src/client.rs
tests:
  - src/rs/vertebra-redis/tests/redis_client.rs
  - src/rs/vertebra-valkey/tests/valkey_client.rs
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: resp-client-rs
    resource: repo:src/rs/vertebra-resp/src/client.rs::RespEngine
    title: "RESP engine tracking and pool lifecycle"
tags:
  - resp
  - resp2
  - client-tracking
completed_at: 2026-12-16T20:27:12Z
blocked_reason: null
---

# Task ch07:t26 — Add RESP2 CLIENT TRACKING REDIRECT support in vertebra-resp (#477)

## Objective & Scope Boundary

Add RESP2 `CLIENT TRACKING ON REDIRECT <client_id>` support in `src/rs/vertebra-resp/{tracking.rs, transport.rs, client.rs}`[^resp-client-rs] so L1 client-side cache invalidations work against RESP2-only Redis servers via a background redirect subscriber socket. Covers the RESP2 client tracking portion of GitHub issue `#477`.

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/tracking.rs:182-231` (`handle_push_frame`, `build_client_tracking_cmd`)
- `src/rs/vertebra-resp/src/transport.rs:251-315` (`handshake`, `fallback_resp2_auth`)
- `src/rs/vertebra-resp/src/client.rs:435-485` (`checkout_connection`, `drain_pooled_tracking_pushes`)
- `src/rs/vertebra-redis/tests/redis_client.rs:345-408` and `src/rs/vertebra-valkey/tests/valkey_client.rs:565-610`

## Contracts & Edge Cases

- Add `build_client_tracking_redirect_cmd(client_id: u64, prefixes: &[String], bcast: bool) -> Vec<Vec<u8>>` in `tracking.rs` emitting `CLIENT TRACKING ON REDIRECT <id> [PREFIX <p> ...] [BCAST]`.
- In `RespEngine` (`client.rs`), when `config.client_tracking_enabled` and `handshake` falls back to RESP2 (`!conn.resp3_negotiated`), lazily open one background redirect receiver connection (`CLIENT ID` + `SUBSCRIBE __redis__:invalidate`), feed received invalidation messages into `self.tracking_cache`, and issue `CLIENT TRACKING ON REDIRECT <redirect_client_id>` on pooled RESP2 connections.
- Cleanly abort the background RESP2 invalidation reader task in `RespEngine::close` / `close_sync` / `reconnect` so no background socket leaks.

## Test Matrix

- Extend `src/rs/vertebra-redis/tests/redis_client.rs` and `src/rs/vertebra-valkey/tests/valkey_client.rs`:
  - Against a scripted RESP2 server returning `ERR unknown subcommand` for `HELLO 3`, verify `CLIENT ID` + `SUBSCRIBE __redis__:invalidate` + `CLIENT TRACKING ON REDIRECT <id>` are issued and published key invalidations evict the L1 `TrackingCache`.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-resp -p vertebra-redis -p vertebra-valkey --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey
```

## Acceptance Criteria

- Issue `#477` RESP2 redirect tracking criteria pass across `vertebra-resp`, `vertebra-redis`, and `vertebra-valkey` tests.
