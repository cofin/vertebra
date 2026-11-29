---
type: Task
id: native-hot-paths:ch08:t06
chapter_id: ch08-native-realtime-auth
title: Authorized upgrade and connection task
description: Handle authorized room upgrades in Rust, drive each socket with Python open, frame, recheck, and close operations, and fan publications out from private topics.
status: draft
state: completed
priority: high
verification_strategy: integration
worksheet_format: full
depends_on: ["native-hot-paths:ch08:t05"]
read_set:
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/ws_mount.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/dispatcher/mod.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/batcher.rs
  - src/rs/vertebra-http/tests/it/ws_mount.rs
  - src/rs/vertebra-py/src/asgi.rs
files:
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/ws_mount.rs
tests:
  - src/rs/vertebra-http/tests/it/realtime.rs
  - src/rs/vertebra-http/tests/it/main.rs
  - src/rs/vertebra-http/tests/it/ws_mount.rs
estimated_loc: 520
plan_revision: 1
plan_commit: null
commit: 4341f381
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.4, 2.6, and 2.8
tags: [realtime, websocket, rust, authorization, pubsub]
---
# Authorized upgrade and connection task

## Objective & Scope Boundary

An upgrade to `{path_prefix}/{topic}` on a configured mount is authorized, accepted, and driven entirely by the ingress, with Python called only for the four operations. [^chapter-spec]

In scope: `handle_realtime_upgrade`, the operation codec, the dispatch helper, and the connection task in `realtime.rs`; the hook and the two private-topic 404s in `response.rs`; `WsOutgoing::BinaryShared` in `ws_mount.rs`. Out of scope: the Python side (t07). This task tests against a Rust stand-in for the worker.

The task exceeds 250 lines because the upgrade, the operation loop, and their test double form one unit that cannot be verified in halves.

## Bounded Read Manifest

- `response.rs`: `dispatch_request_inner` from the discovery block through the WebSocket branch; `handle_ws_upgrade`; `build_zpage_pending`; `CorrelationCancelGuard`; `handle_zpages_request_with_timeout` for the three backend arms; `encode_header_map_compact`; `rejection_response`.
- `ws_mount.rs`: `run_ws_connection`, `WsIncoming`, `WsOutgoing`, `build_handshake_response`, `is_websocket_upgrade_parts`.
- `dispatcher/`: `DispatchBackend`, `dispatch_single`, `dispatch_requests`, `dispatch_to_worker`, `worker_count`, `ShmTargetError`, `PendingRequest`, `PendingResponse`.
- `vertebra-py/src/asgi.rs`: how `scope["scheme"]` and `scope["server"]` are derived, so step 2 of the upgrade uses the same inputs the ticket POST sees.
- `tests/it/ws_mount.rs`: the server bootstrap with `Dispatcher::new_direct`.

## Symbol & Signature Contracts

`realtime.rs` adds, beyond section 2.4:

```rust
pub enum RealtimeOp<'a> {
    Open { conn_id: u64, client_ip: &'a str, origin: Option<&'a str>, session: &'a [u8] },
    Frame { conn_id: u64, payload: &'a [u8] },
    Recheck { conn_id: u64 },
    Close { conn_id: u64, code: u16 },
}
impl RealtimeOp<'_> { pub fn encode(&self) -> Bytes; }

pub enum ReplyRecord { Send(Bytes), Publish(Bytes), Topic(String), Expiry(u64) }
pub fn decode_reply(body: &Bytes) -> Option<Vec<ReplyRecord>>;

pub enum OpError { Unavailable, Timeout }
pub(crate) async fn dispatch_op(state: &Arc<ServerState>, path: &PathAndQuery, headers_mp: Bytes,
    body: Bytes, home: Option<usize>, timeout: Duration) -> Result<PendingResponse, OpError>;

pub fn home_worker(prefix: &str, topic: &str, worker_count: usize) -> usize;
```

- `decode_reply` slices `Send` and `Publish` out of the body with `Bytes::slice`, so reply payloads are not copied. A truncated record returns `None`.
- `dispatch_op` builds `PendingRequest { handler_id: REALTIME_HANDLER_ID, method_tag: 0, http_version_tag: 1, flags: NONE, .. }` and mirrors the `Bridge`, `Direct`, and `Shm` arms of the z-pages handler, holding a `CorrelationCancelGuard`. `CorrelationCancelGuard` becomes `pub(crate)`.
- `home_worker` is `vertebra_core::broker::stable_hash64(b"{prefix}/{topic}") % worker_count`. `home` is `Some` only for the `Shm` backend.
- Secure transport (step 2): true when the connection is TLS, using the same signal `asgi.rs` uses for `scheme == "https"`; else true only when `allow_insecure_loopback` is set and `state.config.bind.ip().is_loopback()`.

`handle_realtime_upgrade` performs steps 1 to 9 of section 2.4, then:

1. Subscribes with `state.pubsub_broker.subscribe_raw(&room_topic)`.
2. Returns the 101 from `build_handshake_response(sec_key, false, Accept { subprotocol, headers: vec![] })`. `permessage-deflate` is not negotiated on this mount.
3. Spawns the connection task, which awaits `on_upgrade`, wraps the socket as `handle_ws_upgrade` does, starts `run_ws_connection`, and runs the loop below.

The loop is one `tokio::select!` with `biased;` over, in order: the expiry `sleep_until`; the recheck `interval` (first tick skipped, `MissedTickBehavior::Delay`); the raw broadcast receiver; `incoming_rx`.

- Expiry: send `WsOutgoing::Close(1008, "")`, break.
- Recheck: `dispatch_op(Recheck)`; anything other than status 204 closes with 1008, except 410 which closes with 1012.
- Broadcast `Ok(payload)`: `outgoing_tx.send(WsOutgoing::BinaryShared(payload))`. `Lagged` closes with 1013. `Closed` breaks.
- Incoming `Binary`: `dispatch_op(Frame)`. Status 200: for each record, `Send` goes to `outgoing_tx`, `Publish` goes to `state.pubsub_broker.pubsub_publish(&room_topic, bytes, None)`. Status 400 closes 1007; 410 closes 1012; `OpError` or any other status closes 1011.
- Incoming `Text`: close 1003.
- Incoming `Close` or `None`: break.

After the loop the task fires `dispatch_op(Close)` with a one-second timeout and ignores the result, aborts nothing else, and drops the receiver. The backpressure stream guard lives for the task's lifetime, as in `handle_ws_upgrade`.

`open` reply handling: status 200 needs exactly one `Topic` that passes `is_private_topic` and exactly one `Expiry`; otherwise the upgrade answers 502. `Send` records in the `open` reply are queued to `outgoing_tx` before the loop starts.

`response.rs`:

- Inside `if parts.headers.contains_key(header::UPGRADE)`, before `match_ws_mount`: `if let Some(rt) = state.realtime.as_ref() && let Some((mount, topic)) = rt.match_mount(req_path)` then call `handle_realtime_upgrade`. `peer_ip` is passed through.
- `match_ws_mount` returns `None` for a topic where `is_private_topic` is true, and the SSE fast path answers 404 for one.

`ws_mount.rs`: `WsOutgoing::BinaryShared(Bytes)` with the same size check as `Binary`, sent as `Message::Binary(bytes)` without a copy.

## Edge Cases & Error Semantics

Section 2.4 and section 2.12 of the chapter spec list every status and close code. Additional rules:

| Case | Behavior |
| --- | --- |
| HTTP/2 request with `Upgrade` semantics absent (`on_upgrade` is `None`) | 426, as `handle_ws_upgrade` |
| `open` succeeds but the client drops before `on_upgrade` resolves | The task sends `Close` to Python and exits |
| Publication arrives between subscribe and 101 | Delivered after the upgrade; the receiver buffers it |
| Frame reply carries a `Topic` or `Expiry` record | Ignored |
| `outgoing_tx` full | The loop awaits; inbound frames wait behind it |
| Session expiry more than 24 hours away | The timer is still one `sleep_until` |

## Public-Seam Test Blueprint

`tests/it/realtime.rs` (new, registered in `tests/it/main.rs`). A helper starts the server as `tests/it/ws_mount.rs` does, with `Dispatcher::new_direct`, a `RealtimeIngress` over a `Local` store, and a task that reads `PendingRequest`s from the direct receiver and plays the worker: it decodes `RealtimeOp` and answers from a scripted table. Tests use `tokio_tungstenite` as the client.

- `ticket_upgrade_is_accepted_once` — put a grant, upgrade with the ticket and protocol, expect 101 with `Sec-WebSocket-Protocol: vertebra.livestate.v1` and no ticket echo; a second upgrade with the same ticket gets 401.
- `rejections_carry_no_store_and_expected_status` — bad origin 403; two tickets 403; ticket without protocol 403; unknown ticket 401; wrong topic 401; plain HTTP without loopback opt-in 403; `open` answering 403 gives 403.
- `open_headers_exclude_credentials_on_ticket_path` — the stand-in asserts no `authorization`, `cookie`, or `sec-websocket-protocol` header.
- `socket_credential_path_forwards_authorization` — no ticket, `socket_credentials` set, bearer header present in `open`.
- `frame_reply_sends_direct_and_publishes` — two sockets on one topic; a frame from A with a `Send` and a `Publish` record: A gets both, B gets only the publication, both as binary even when the bytes are valid UTF-8.
- `frames_are_serialized_per_connection` — the stand-in delays replies; three frames arrive at the stand-in in order with no overlap.
- `expiry_closes_with_1008` — expiry 150 ms ahead.
- `recheck_denial_closes_with_1008_and_keep_stays_open` — `recheck_ms = 50`; two 204 replies then a 403.
- `text_frame_closes_1003`, `malformed_frame_closes_1007`, `unknown_connection_closes_1012`
- `lagged_subscriber_closes_1013` — publish more than the broadcast capacity while the client does not read.
- `close_op_is_sent_on_disconnect`
- `private_topic_is_unreachable_from_public_endpoints` — `GET /__vertebra/ws/` and `/__vertebra/sse/` with the private topic name percent-encoded and raw both fail, and a `*` pattern socket receives nothing.

In `tests/it/ws_mount.rs`: one assertion that the existing public mount still delivers after the `BinaryShared` variant is added.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it realtime
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it ws_mount
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp --all-targets -- -D warnings
```

## Acceptance Criteria

- Every blueprint test passes.
- A request to a server with `state.realtime == None` executes no new code beyond one `Option::as_ref` inside the existing `Upgrade` branch.
- Fan-out copies no payload per socket: `BinaryShared` carries the broker's `Bytes`.
- Fan-out measurement, recorded in this worksheet: an ignored test `fanout_cost` publishes 1,000 frames of 5 KB to 200 connected sockets and reports frames per second and the per-delivery time. The "before" figure for the same shape comes from t10.

## Notes & Discoveries

`payload_to_ws_outgoing` turns valid UTF-8 into text frames. `[4, 1]` in MessagePack is valid UTF-8, so the authorized mount must not use it.

- Done: `RealtimeOp`, `ReplyRecord`, `decode_reply`, `OpError`, `home_worker`, `dispatch_op`, `handle_realtime_upgrade`, and the connection loop in `realtime.rs`; the hook before `match_ws_mount`, the private-topic refusal in `match_ws_mount` and the SSE fast path (raw `\0rt:` and percent-encoded `%00`), and `pub(crate)` `CorrelationCancelGuard` in `response.rs`; `WsOutgoing::BinaryShared` in `ws_mount.rs`.
- The grant's session moves from the consumed record into the `open` body; nothing clones it.
- Secure transport (step 2) is the connection's own TLS state: `serve_tls` calls `response::handle_tls_with_peer_shard` and HTTP/3 (`handle_buffered`) is always TLS, so `dispatch_request_inner` receives `secure` and stamps `protocol::flags::TLS` on every `PendingRequest`. The bridge and SHM dispatchers copy it into `TransportNode::request_flags` (`NODE_FLAG_TLS`, the former first padding byte), and `vertebra-py` reports `https` in the ASGI scope (with the `tls` extension), `https`/`wss` in the RSGI scope, and `https` as `wsgi.url_scheme`, for every request, so the ticket POST passes `_secure` on TLS deployments without `allow_insecure_loopback`. Tests: `tls_connections_mark_requests_and_plaintext_does_not` (`tests/it/tls.rs`), `shm_dispatch_carries_tls_into_each_transport_node`, the bridge mixed-batch test, and `test_request_scopes_report_the_transport_scheme` (`Request.from_parts(..., tls=True)`).
- `on_upgrade` and `Sec-WebSocket-Key` are checked before the ticket is consumed, so an HTTP/2 request never spends a ticket. An `open` reply that is malformed (502) or already expired (401) is followed by a `close` operation so Python drops its entry.
- `permessage-deflate` is off on this mount; the server `WsConfig` limits apply.
- Verified: `cargo test -p vertebra-http --test it realtime` (14 passed, including every blueprint case plus `operation_codec_and_reply_decoder_round_trip` and `open_reply_without_topic_is_502`); `--test it ws_mount` passes unchanged, which covers public-mount delivery after the new variant. The raw `\0` path case cannot be sent over HTTP, so the test sends the percent-encoded form.
- Measurement, `cargo test --release -p vertebra-http --test it fanout_cost -- --ignored --nocapture`, load average 43: 200 sockets x 1,000 frames of 5 KiB, 200,000 deliveries in 485 ms, 2,062 frames/s, 2,425 ns per delivery, 742 ns per `pubsub_publish` call. The "before" shape is in t10.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.4, 2.6, and 2.8.
