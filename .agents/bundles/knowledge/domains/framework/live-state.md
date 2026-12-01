---
type: Concept
title: "Live State Synchronization"
description: "Server-authoritative LiveState rooms with 64-bit HybridLogicalClock LWW conflict resolution and MessagePack delta frames in Python and TypeScript, served on authorized ingress WebSockets."
status: stable
tags:
  - domains
  - framework
  - live-state
  - realtime
  - msgpack
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-executor
    at: "2026-11-29T06:40:00Z"
    commit: b45d97e1
  - by: agent:flow-executor
    at: "2026-11-29T03:55:00Z"
    commit: dd43135e
  - by: agent:codex
    at: "2026-11-29T02:53:38Z"
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-17T05:50:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-framework-live-py
    resource: src/py/vertebra/framework/live.py
    title: "Python implementation module (src/py/vertebra/framework/live.py)"
  - id: src-src-live-index-ts
    resource: src/ts/vertebra-client/src/live/index.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/live/index.ts)"
  - id: src-live-counter-example
    resource: docs/examples/live_state_and_ssr.py
    title: "Native HTTP live-state counter example"
  - id: src-tests-live-test-ts
    resource: src/ts/vertebra-client/tests/live.test.ts
    title: "TypeScript client module (src/ts/vertebra-client/tests/live.test.ts)"
  - id: live-auth
    resource: src/py/vertebra/framework/realtime_auth.py
    title: "LiveStateTicketMount ticket route, ingress methods, and ASGI socket"
  - id: live-worker
    resource: src/py/vertebra/server/_realtime.py
    title: "Worker registry for realtime operations"
  - id: live-ingress
    resource: src/rs/vertebra-http/src/realtime.rs
    title: "Ingress grant store, authorized upgrade, and connection task"
  - id: live-grants
    resource: src/rs/vertebra-core/src/realtime.rs
    title: "Grant record and shared-memory grant table"
  - id: live-client
    resource: src/ts/vertebra-client/src/websocket.ts
    title: "TypeScript ticket transport"
---

# Live State Synchronization

<!-- truth: start -->
- `LiveState` and `LiveStateRoom` in Python and `LiveStateClient` in `@vertebra/client/live` synchronize server-authoritative state using 64-bit `HybridLogicalClock` (`48b wall_ms << 16 | 16b logical`) last-write-wins registers. Rust has no LiveState type; the ingress carries frames as opaque bytes.
- `LiveState.__init_subclass__` walks `reversed(cls.__mro__)` so subclasses inherit parent `__vertebra_field_map__` and `__vertebra_actions__` definitions.
- `StateDeltaFrame` encodes compact positional MessagePack payloads keyed by deterministic FNV-1a hashes, and `StateDeltaFrame.decode` validates per-`StateOpcode` arity (`_OPCODE_ARITY`) and integer fields, raising `ValueError` on malformed frames.
- Applications supply the transport and decoding. `LiveStateRoom.broadcast_pending()` invokes its optional async publisher with encoded frames, and `LiveStateClient.applyServerDelta()` accepts decoded messages with 64-bit fields represented as `bigint`.
- `LiveStateTicketMount` mounted on a `Vertebra` application serves authorized room WebSockets on the ingress in `Shm` and single-process `Embedded`; Rust owns origin, ticket, expiry, close codes, and fan-out, and Python runs once per connection, recheck, and client frame under `REALTIME_HANDLER_ID`.
<!-- truth: end -->

Vertebra's Live Event State protocol synchronizes reactive state objects between Python (`vertebra.framework.live`) and TypeScript (`@vertebra/client/live`) using compact MessagePack array frames and 64-bit Hybrid Logical Clock (HLC) Last-Write-Wins (LWW) conflict resolution. `vertebra_core::protocol` holds the IPC control-plane flags, not LiveState types.

## 1. Wire Protocol (`framework/live.py`, `live/index.ts`)

| Concept | Python (`vertebra.framework.live`) | TypeScript (`@vertebra/client/live`) |
|---|---|---|
| Opcodes (`0x01..0x08`) | [`StateOpcode`](../../../../../src/py/vertebra/framework/live.py)[^src-framework-live-py] | [`StateOpcode`](../../../../../src/ts/vertebra-client/src/live/index.ts)[^src-src-live-index-ts] (`FieldSet` .. `BatchPatch`) |
| 64-bit HLC (`48b wall_ms << 16 \| 16b logical`) | [`HybridLogicalClock`](../../../../../src/py/vertebra/framework/live.py) | [`HybridLogicalClock`](../../../../../src/ts/vertebra-client/src/live/index.ts) |
| State & Field Hashing | `LiveState.compute_state_id` (FNV-1a 64), `LiveState.compute_field_id` (FNV-1a 32) | `fnv1aStateId` (`bigint`), `fnv1aFieldId` (`number`) |
| Delta Frame / Register | [`StateDeltaFrame`](../../../../../src/py/vertebra/framework/live.py) (`array_like=True`, `_OPCODE_ARITY` checked on `decode`) | `StateDeltaMessage<T>`, `OfflineDeltaQueue` |

## 2. Python `LiveState` & `LiveStateRoom` (`framework/live.py`)

- **[`LiveState`](../../../../../src/py/vertebra/framework/live.py)**: `__init_subclass__` computes `__vertebra_state_id__` (FNV-1a 64 of class name) and walks `reversed(cls.__mro__)` (skipping `LiveState` and non-subclasses) to accumulate inherited and subclass `__vertebra_field_map__` (FNV-1a 32 of public annotated attributes) and `__vertebra_actions__` (`@live_action` methods). Setting or deleting a public attribute advances `_hlc.tick()` and appends a `FIELD_SET` or `FIELD_DELETE` `StateDeltaFrame` to `_pending_deltas`.
- **Wire Arity & LWW Resolution**: `StateDeltaFrame.decode(data)` validates MessagePack decoding, checks exact per-`StateOpcode` element counts against `_OPCODE_ARITY`, and enforces integer types via `_require_wire_int`, raising `ValueError` on truncated or mismatched frames. `apply_delta(frame)` compares `frame.timestamp_ns` against `_field_timestamps[field_id]`, rejecting stale updates (`frame.timestamp_ns < current_ts`) and merging newer timestamps via `_hlc.receive()`. `dispatch_action(frame)` executes `@live_action` methods (sync or async) for `ACTION_CALL` (`0x06`) and returns an `ACTION_RESULT` (`0x07`) frame.
- **[`LiveStateRoom`](../../../../../src/py/vertebra/framework/live.py)**: Binds a `LiveState` instance to a pub/sub `channel`, draining encoded MessagePack frames (`encode_msgpack_bytes` / `decode_msgpack` via `StateDeltaFrame.encode` and `StateDeltaFrame.decode`) through `broadcast_pending()` and handling client `SYNC_REQUEST`, `ACTION_CALL`, and mutation frames via `handle_client_frame(raw_bytes)`.

## 3. TypeScript `LiveStateClient` (`@vertebra/client/live`)

- **[`LiveStateClient<TState>`](../../../../../src/ts/vertebra-client/src/live/index.ts)**: Tracks per-field HLC timestamps (`Map<number, bigint>`), caches each key's field id, applies optimistic local mutations via `mutate(key, value)` (queuing into [`OfflineDeltaQueue`](../../../../../src/ts/vertebra-client/src/live/index.ts) when disconnected and flushing on `setConnected(true)`), reconciles inbound server deltas in `applyServerDelta(delta)`, and notifies subscribers with immutable state snapshots. One inbound message causes at most one state copy and one notification, and a write or echo whose value is `Object.is`-equal to the held value records the timestamp without notifying.
- **`OfflineDeltaQueue`**: Holds one delta per field, keeps the newest timestamp, and evicts the oldest entry at `maxOfflineDeltas` (default 256).
- **`BatchPatch` (`0x08`)**: The client decodes `{ opcode, stateId, timestampNs, value }`, where `value` is a plain object keyed by field name, the same shape as a `SyncResponse` value. Every field shares `timestampNs`. The client merges the timestamp into its clock, then accepts or skips each field by per-field last-write-wins and applies the accepted fields with one copy. An empty object accepts nothing. Deletions travel as `FieldDelete` frames. Python `StateDeltaFrame` encodes the frame as `[0x08, state_id, timestamp_ns, value]` with arity 4, and no server code path emits it: `LiveStateRoom.broadcast_pending` sends one frame per field.
- **Snapshot ordering**: `connectTransport` flushes the offline queue before `SyncRequest`. `SYNC_RESPONSE` carries no timestamps, so the client compares field timestamps with the mark it recorded when it sent the request, keeps fields stamped after that mark, and sends one follow-up `SyncRequest`. The same `SyncRequest` frame is the transport's liveness probe.
- **Invariant**: FNV-1a 64-bit state IDs and 32-bit field IDs must remain byte-for-byte identical between Python and TypeScript.

## 4. Native HTTP Counter

The [counter example](../../../../../docs/examples/live_state_and_ssr.py)[^src-live-counter-example] serves an HTML page and a native SSE response. Each subscription owns a counter and a room. The stream sends the initial state, drains each mutation with `broadcast_pending()`, and projects each change into a JSON snapshot. The page closes its `EventSource` when it receives the completion event.

Provenance sources: [^src-tests-live-test-ts].

## Authenticated room sockets

- **Ticket route**: `LiveStateTicketMount` serves an authenticated, no-store `POST {prefix}/ticket` through the ASGI mount runner. Exact origins cover opted-in native webview presets, explicit HTTPS browser origins, and explicit loopback dev origins. A ticket binds its SHA-256 digest to the app audience, mount prefix, origin, and topic. The default TTL is 30 seconds, capped by session expiry. [^live-auth]
- **Ingress grant store**: when the worker attaches the mount (`attach_ingress`), the POST inserts the grant with `_vertebra.realtime_grant_put`. Embedded hands it to the `BatchBridge` grant sink over an in-process `LocalGrantTable`; `Shm` writes it to the shared region `vertebra-rtg-{pid}` named by `VERTEBRA_REALTIME_GRANTS`, created before workers spawn. Consume removes the grant before comparing bindings, so a mismatched ticket is spent. `Embedded` with several worker processes refuses to start with a realtime mount. [^live-grants] [^live-ingress]
- **Upgrade**: Rust matches `{path_prefix}/{topic}` from the `realtime_mounts` offload entries, checks the transport (TLS, or `allow_insecure_loopback` on a loopback bind), the single `Origin`, the ticket offer, and the grant, then sends `open` to Python and answers 101 with the server-order protocol, never the ticket item. Every rejection carries `cache-control: no-store`. A mount at the root prefix `/` gets no `realtime_mounts` entry and serves its tickets and sockets over ASGI. [^live-ingress] [^live-auth]
- **Operations**: `open`, `frame`, `recheck`, and `close` travel under `REALTIME_HANDLER_ID` with one operation in flight per connection; in `Shm` every socket of a topic reaches one home worker. `RealtimeConnections` maps connection ids to the room socket and the event loop that opened it, and is shared by every worker thread of a process. [^live-worker]
- **Room identity**: a recheck keeps the socket while the resolver returns a room with the same `channel`, on the ingress and the ASGI path alike.
- **Fan-out**: rooms publish through `live.publish` to the private topic `"\0rt:{prefix}:{channel}"`; the broker skips pattern and SSE fan-out for it, and `/__vertebra/ws/` and `/__vertebra/sse/` refuse it. Each socket write shares the broker's `Bytes`. An SHM worker sends publications above one channel slot as ordered stream frames on `PUBSUB_STREAM_ID`.
- **Close codes**: 1008 for session expiry or recheck denial, 1003 for a text frame, 1007 for a malformed frame, 1012 when Python no longer knows the connection, 1011 for a frame timeout, 1013 for a lagging subscriber, 1001 at shutdown.
- **Other ASGI servers**: the same mount serves the socket in Python with `store` (default `MemoryRealtimeTicketStore`) and an optional `subscribe` stream. [^live-auth]
- `LiveStateClient.connectTransport` accepts an application-provided MessagePack codec. Browser ticket connections mint a new ticket per attempt and offer it in the reserved `vertebra.ticket.` subprotocol namespace alongside an application protocol, and drop a socket whose selected protocol is a ticket item. The native connector uses an actual Authorization header. [^live-client]

Apple arm64 WKWebView uses the `tauri://localhost` origin. The native smoke verifies exact CORS preflights, coalesced bearer refresh, distinct one-use tickets and binary room snapshots before and after reconnect. [Authenticated room integration](../../../../../docs/usage/queues-and-realtime.md#authenticated-livestate-for-a-native-webview)

[^live-auth]: `src/py/vertebra/framework/realtime_auth.py` and `src/py/tests/unit/framework/test_realtime_auth.py`.
[^live-worker]: `src/py/vertebra/server/_realtime.py` and `src/py/tests/unit/server/test_realtime_dispatch.py`.
[^live-ingress]: `src/rs/vertebra-http/src/realtime.rs`, `src/rs/vertebra-http/tests/it/realtime.rs`, and `src/py/tests/integration/server/test_realtime_ingress.py`.
[^live-grants]: `src/rs/vertebra-core/src/realtime.rs` and `src/rs/vertebra-py/src/realtime.rs`.
[^live-client]: `src/ts/vertebra-client/src/live/index.ts`, `src/ts/vertebra-client/src/websocket.ts`, and `src/ts/vertebra-client/tests/live.test.ts`.
[^src-framework-live-py]: `src/py/vertebra/framework/live.py` — Python implementation module (src/py/vertebra/framework/live.py).
[^src-src-live-index-ts]: `src/ts/vertebra-client/src/live/index.ts` — TypeScript client module (src/ts/vertebra-client/src/live/index.ts).
[^src-live-counter-example]: `docs/examples/live_state_and_ssr.py` serves the native HTTP live-state example.
[^src-tests-live-test-ts]: `src/ts/vertebra-client/tests/live.test.ts` — TypeScript client module (src/ts/vertebra-client/tests/live.test.ts).
