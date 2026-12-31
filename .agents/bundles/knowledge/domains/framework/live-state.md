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
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-executor
    at: "2026-12-11T16:40:00Z"
    commit: 8165d410
  - by: agent:flow-executor
    at: "2026-12-11T04:43:15Z"
    commit: 7c044be9
  - by: agent:flow-executor
    at: "2026-12-11T02:06:27Z"
    commit: 14a41df7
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
  - id: live-codec
    resource: repo:src/py/vertebra/framework/realtime/live.py::StateDeltaFrame
    title: Live frame serialization
  - id: src-framework-live-py
    resource: repo:src/py/vertebra/framework/realtime/live.py
    title: "Python implementation module (src/py/vertebra/framework/realtime/live.py)"
  - id: src-src-live-index-ts
    resource: repo:src/ts/vertebra-client/src/live/index.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/live/index.ts)"
  - id: src-live-counter-example
    resource: repo:docs/examples/live_state_and_ssr.py
    title: "Native HTTP live-state counter example"
  - id: src-tests-live-test-ts
    resource: repo:src/ts/vertebra-client/tests/live.test.ts
    title: "TypeScript client module (src/ts/vertebra-client/tests/live.test.ts)"
  - id: live-auth
    resource: repo:src/py/vertebra/framework/realtime/auth.py
    title: "LiveStateTicketMount ticket route, ingress methods, and ASGI socket"
  - id: live-worker
    resource: repo:src/py/vertebra/server/realtime/sessions.py
    title: "Worker registry for realtime operations"
  - id: live-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "Ingress grant store, authorized upgrade, and connection task"
  - id: live-grants
    resource: repo:src/rs/vertebra-core/src/realtime.rs
    title: "Grant record and shared-memory grant table"
  - id: live-client
    resource: repo:src/ts/vertebra-client/src/websocket.ts
    title: "TypeScript ticket transport"
  - id: live-test-client
    resource: repo:src/py/vertebra/testing/_common.py
    title: "In-process test clients driving the ticket route, the ASGI socket path, and the ingress transport"
  - id: live-test-ingress
    resource: repo:src/py/vertebra/testing/_ingress.py
    title: "In-process ingress harness for LiveState sockets"
---

# Live State Synchronization

<!-- truth: start -->
- `LiveState` and `LiveStateRoom` in Python and `LiveStateClient` in `@vertebra/client/live` synchronize server-authoritative state using 64-bit `HybridLogicalClock` (`48b wall_ms << 16 | 16b logical`) last-write-wins registers. Rust has no LiveState type; the ingress carries frames as opaque bytes.
- `LiveState.__init_subclass__` walks `reversed(cls.__mro__)` so subclasses inherit parent `__vertebra_field_map__` and `__vertebra_actions__` definitions.
- `StateDeltaFrame` encodes compact positional MessagePack payloads keyed by deterministic FNV-1a hashes, and `StateDeltaFrame.decode` validates per-`StateOpcode` arity (`_OPCODE_ARITY`) and integer fields, raising `ValueError` on malformed frames.
- Applications supply the transport and decoding. `LiveStateRoom.broadcast_pending()` invokes its optional async publisher with encoded frames, and `LiveStateClient.applyServerDelta()` accepts decoded messages with 64-bit fields represented as `bigint`.
- `LiveStateTicketMount` mounted on a `Vertebra` application serves authorized room WebSockets on the ingress in `Shm` and single-process `Embedded`; Rust owns origin, ticket, expiry, close codes, and fan-out, and Python runs once per connection, recheck, and client frame under `REALTIME_HANDLER_ID`.
- `LiveStateRoom` accepts optional `project_snapshot`, `project_delta`, and `viewer_key` callbacks to project snapshots and deltas per visibility group onto `#`-delimited private topics (`"\x00rt:{prefix}:{channel}#{key}"`), keeping canonical unprojected `_history` and leaving unprojected rooms on the single-topic fast path. Projected broadcasts encode each distinct projected frame object once per delta and reuse the canonical bytes when `project_delta` returns the frame unchanged. A `project_delta` error withholds that delta from only the failing group: `broadcast_pending()` re-raises it after the other groups publish, and `handle_client_frame()` logs it without raising so the sender's socket stays open. When a group's projection returns the input frame, the room re-encodes that frame once; an in-place edit withholds the frame from every group. `_history` is a `deque(maxlen=max_history_size)` (default 1024, the CDC feed's `max_history_size` naming) of canonical frames, and `replay_since(last_sequence, principal)` returns `(sequence, frame)` pairs projected at replay time, or one `(history_sequence, snapshot)` pair outside the window.
- `StateDeltaFrame` uses the shared `encode_msgpack_bytes` and `decode_msgpack` codecs for frame data. Grant fingerprints serialize sorted roles and scopes through the same encoder [^live-codec].
<!-- truth: end -->

Vertebra's Live Event State protocol synchronizes reactive state objects between Python (`vertebra.framework.realtime.live`) and TypeScript (`@vertebra/client/live`) using compact MessagePack array frames and 64-bit Hybrid Logical Clock (HLC) Last-Write-Wins (LWW) conflict resolution. `vertebra_core::protocol` holds the IPC control-plane flags, not LiveState types.

## 1. Wire Protocol (`framework/realtime/live.py`, `live/index.ts`)

| Concept | Python (`vertebra.framework.realtime.live`) | TypeScript (`@vertebra/client/live`) |
|---|---|---|
| Opcodes (`0x01..0x08`) | [`StateOpcode`](../../../../../src/py/vertebra/framework/realtime/live.py)[^src-framework-live-py] | [`StateOpcode`](../../../../../src/ts/vertebra-client/src/live/index.ts)[^src-src-live-index-ts] (`FieldSet` .. `BatchPatch`) |
| 64-bit HLC (`48b wall_ms << 16 \| 16b logical`) | [`HybridLogicalClock`](../../../../../src/py/vertebra/framework/realtime/live.py) | [`HybridLogicalClock`](../../../../../src/ts/vertebra-client/src/live/index.ts) |
| State & Field Hashing | `LiveState.compute_state_id` (FNV-1a 64), `LiveState.compute_field_id` (FNV-1a 32) | `fnv1aStateId` (`bigint`), `fnv1aFieldId` (`number`) |
| Delta Frame / Register | [`StateDeltaFrame`](../../../../../src/py/vertebra/framework/realtime/live.py) (`array_like=True`, `_OPCODE_ARITY` checked on `decode`) | `StateDeltaMessage<T>`, `OfflineDeltaQueue` |

## 2. Python `LiveState` & `LiveStateRoom` (`framework/realtime/live.py`)

- **[`LiveState`](../../../../../src/py/vertebra/framework/realtime/live.py)**: `__init_subclass__` computes `__vertebra_state_id__` (FNV-1a 64 of class name) and walks `reversed(cls.__mro__)` (skipping `LiveState` and non-subclasses) to accumulate inherited and subclass `__vertebra_field_map__` (FNV-1a 32 of public annotated attributes) and `__vertebra_actions__` (`@live_action` methods). Setting or deleting a public attribute advances `_hlc.tick()` and appends a `FIELD_SET` or `FIELD_DELETE` `StateDeltaFrame` to `_pending_deltas`.
- **Wire Arity & LWW Resolution**: `StateDeltaFrame.decode(data)` validates MessagePack decoding, checks exact per-`StateOpcode` element counts against `_OPCODE_ARITY`, and enforces integer types via `_require_wire_int`, raising `ValueError` on truncated or mismatched frames. `apply_delta(frame)` compares `frame.timestamp_ns` against `_field_timestamps[field_id]`, rejecting stale updates (`frame.timestamp_ns < current_ts`) and merging newer timestamps via `_hlc.receive()`. For `BATCH_PATCH` (`0x08`), `apply_delta(frame)` merges `frame.timestamp_ns` into `_hlc`, skips private `_`-prefixed keys, and applies each non-stale field in the mapping, returning `True` when at least one field is accepted. `dispatch_action(frame)` executes `@live_action` methods (sync or async) for `ACTION_CALL` (`0x06`) and returns an `ACTION_RESULT` (`0x07`) frame.
- **[`LiveStateRoom`](../../../../../src/py/vertebra/framework/realtime/live.py)**: Binds a `LiveState` instance to a pub/sub `channel`, draining encoded MessagePack frames (`encode_msgpack_bytes` / `decode_msgpack` via `StateDeltaFrame.encode` and `StateDeltaFrame.decode`) through `broadcast_pending()` and handling client `SYNC_REQUEST`, `ACTION_CALL`, and mutation frames via `handle_client_frame(raw_bytes)`. Optional `project_snapshot`, `project_delta`, and `viewer_key` parameters enable per-viewer projection (`is_projected`, `resolve_viewer_key`, `viewer_channel`, `attach_viewer`, `detach_viewer`, `active_viewer_channels`, `encode_sync_response`, `project_frame`). Unprojected rooms stay on the single-topic fast path (`_viewers` and `_viewer_lock` remain `None`, `viewer_channel()` returns `self.channel`, and `broadcast_pending()` publishes directly to `self.channel`). Projected rooms track reference-counted viewer buckets under a `threading.Lock` (`_viewer_lock`) and take a `list(self._viewers.items())` snapshot under the lock before iterating and awaiting per-viewer publications on `f"{self.channel}#{key}"`, while `_history` (`published_frames`) always records canonical unprojected frames. The default `resolve_viewer_key` is the subject (`"anonymous"` without a principal), prefixed by the tenant with `%`, `:`, and `~` escaped, plus a 12-hex SHA-256 digest of sorted roles and scopes when either is set. `_publish_projected_frames` receives `(frame, canonical_bytes)` pairs and keeps a per-frame memo of `id(projected) -> (projected, bytes)`, seeded with the canonical frame. The memo holds each projected object, so an id cannot be reused within a frame's loop, and unchanged frames and projected objects shared across groups encode once. `_encode_for_caller()` gives the caller's reply in `handle_client_frame()` the same reuse of canonical bytes. `project_delta` must not mutate its input or a frame it has returned; returning one object for several groups sends them identical bytes. When a group's projection returns the input frame and a delta projector is set, the room re-encodes that frame once after the projection loop. Snapshot-only rooms skip this check. If the bytes differ or encoding fails (an in-place edit), the room withholds every delivery of that frame, logs the room channel, and records a `RuntimeError` as the frame's projection error, and `_encode_for_caller()` raises the same `RuntimeError` instead of returning canonical bytes that no longer match. The edit has still changed the shared state. Projector and `encode()` errors are caught per group and logged with the viewer channel, and that group gets no frame (never an unprojected fallback). `raise_projection_errors=True` from `broadcast_pending()` re-raises the first projector error after publishing; both projected `handle_client_frame()` branches pass `False`, so only publisher errors and errors in the caller's own projection propagate. `project_snapshot` errors always propagate from `encode_sync_response()`. History is bounded: `_history` is a `deque(maxlen=max_history_size)` (constructor argument, default 1024, matching `CDCConfig.max_history_size`) and `_sequence` counts every recorded canonical frame, so `history_sequence` keeps growing while `published_frames` returns only the retained window, oldest first. No ingress or TypeScript path reads the history: ticket-mount sockets and `LiveStateClient` resync with a full `SYNC_REQUEST` snapshot. `replay_since(last_sequence, principal)` serves application transports that resume by number, such as an SSE `Last-Event-ID`. When `history_sequence - last_sequence` is negative or exceeds the retained count, it returns one `(history_sequence, encode_sync_response(principal))` pair, so a resume never skips a frame. Otherwise it decodes the missed canonical frames and passes each through `_encode_for_caller()`, so projection happens at replay time with the same reuse and in-place-edit check. It returns `(sequence, frame)` pairs, and frames the projection suppresses are dropped without renumbering the rest.

## 3. TypeScript `LiveStateClient` (`@vertebra/client/live`)

- **[`LiveStateClient<TState>`](../../../../../src/ts/vertebra-client/src/live/index.ts)**: Tracks per-field HLC timestamps (`Map<number, bigint>`), caches each key's field id, applies optimistic local mutations via `mutate(key, value)` (queuing into [`OfflineDeltaQueue`](../../../../../src/ts/vertebra-client/src/live/index.ts) when disconnected and flushing on `setConnected(true)`), reconciles inbound server deltas in `applyServerDelta(delta)`, and notifies subscribers with immutable state snapshots. One inbound message causes at most one state copy and one notification, and a write or echo whose value is `Object.is`-equal to the held value records the timestamp without notifying.
- **`OfflineDeltaQueue`**: Holds one delta per field, keeps the newest timestamp, and evicts the oldest entry at `maxOfflineDeltas` (default 256).
- **`BatchPatch` (`0x08`)**: The client decodes `{ opcode, stateId, timestampNs, value, sequence }`, where `value` is a plain object keyed by field name, the same shape as a `SyncResponse` value. Every field shares `timestampNs`. The client merges the timestamp into its clock, then accepts or skips each field by per-field last-write-wins and applies the accepted fields with one copy. An empty object accepts nothing. Deletions travel as `FieldDelete` frames. Python `StateDeltaFrame` encodes the frame as `[0x08, state_id, timestamp_ns, value]` (or arity 5 with trailing `sequence`), `LiveState.apply_delta()` applies inbound `BATCH_PATCH` frames per field by LWW, and `LiveState.drain_deltas()` emits `BATCH_PATCH` when two or more dirty fields are present (with lossless overflow promotion past 256 fields).
- **Snapshot ordering, sequence replay & heartbeats**: `connectTransport` flushes the offline queue before `SyncRequest` (carrying `lastSequence` for delta replay when available). `SYNC_RESPONSE` carries no per-field timestamps, so the client compares field timestamps with the mark it recorded when it sent the request, keeps fields stamped after that mark, and sends one follow-up `SyncRequest`. Liveness probes use lightweight `PING` (`0x09`) and `PONG` (`0x0A`) frames instead of periodic snapshot heartbeats.
- **Invariant**: Default `state_name` is `f"{cls.__module__}.{cls.__qualname__}"` (overridable via `class MyState(LiveState, state_name="...")`), with optional `state_key` (`f"{state_name}:{state_key}"`, TS `fnv1aStateId(name, key?)`). FNV-1a 64-bit state IDs and 32-bit field IDs must remain byte-for-byte identical between Python and TypeScript.

## 4. Native HTTP Counter

The [counter example](../../../../../docs/examples/live_state_and_ssr.py)[^src-live-counter-example] serves a server-rendered HTML page alongside a `LiveState` room (`LiveStateRoom`, `LiveStateTicketMount`, `LiveStatePlugin`) and browser `LiveStateClient` connecting over `/_live/ticket` and `/_live/counter` with `defaultLiveStateCodec`.

Provenance sources: [^src-tests-live-test-ts].

## Authenticated room sockets

- **Ticket route**: `LiveStateTicketMount` serves an authenticated, no-store `POST {prefix}/ticket` through the ASGI mount runner. Exact origins cover opted-in native webview presets, explicit HTTPS browser origins, and explicit loopback dev origins. A ticket binds its SHA-256 digest to the app audience, mount prefix, origin, and topic. The default TTL is 30 seconds, capped by session expiry. [^live-auth]
- **Ingress grant store**: when the worker attaches the mount (`attach_ingress`), the POST inserts the grant with `_vertebra.realtime_grant_put`. Embedded hands it to the `BatchBridge` grant sink over an in-process `LocalGrantTable`; `Shm` writes it to the shared region `vertebra-rtg-{pid}` named by `VERTEBRA_REALTIME_GRANTS`, created before workers spawn. Consume removes the grant before comparing bindings, so a mismatched ticket is spent. `Embedded` with several worker processes refuses to start with a realtime mount. [^live-grants] [^live-ingress]
- **Upgrade**: Rust matches `{path_prefix}/{topic}` from the `realtime_mounts` offload entries and checks transport (TLS or `allow_insecure_loopback` on a loopback bind), the single `Origin`, the ticket offer, and the grant. Rust then sends `open` to Python and answers 101 with the server-order protocol, never the ticket item. Every rejection carries `cache-control: no-store`. A mount at the root prefix `/` gets no `realtime_mounts` entry and serves its tickets and sockets over ASGI. [^live-ingress] [^live-auth]
- **Operations & viewer detach**: `open`, `frame`, `recheck`, and `close` travel under `REALTIME_HANDLER_ID` with one operation in flight per connection; in `Shm` every socket of a topic reaches one home worker. `open_socket` attaches the viewer via `room.attach_viewer(principal)` and stores `viewer_channel` on `RoomSocket`. `LiveStateTicketMount.close_socket` detaches that recorded `viewer_channel`. `RealtimeConnections` maps connection ids to the room socket and the event loop that opened it (shared across worker threads of a process) and calls `close_socket` on `_OP_CLOSE`, expiry pruning (`_prune`), and duplicate connection rejection (`409`); the ASGI path detaches in `finally`. [^live-worker] [^live-auth]
- **Room identity & visibility-group revocation**: `recheck_socket` keeps the socket open only while the session is active and passes security epoch checks. On both ingress and ASGI paths, the resolved room must keep the same `channel` and `viewer_channel` (`resolved.viewer_channel(principal) == expected_channel`). A visibility-group change revokes the socket so the client reconnects under its new group. [^live-auth]
- **Fan-out**: unprojected rooms keep the single-topic fast path and publish through `live.publish` to the private topic `"\x00rt:{prefix}:{channel}"`. Projected rooms route per-viewer frames and `room_topic(socket)` subscriptions onto `#`-delimited private per-viewer topics `"\x00rt:{prefix}:{channel}#{key}"`. The broker skips pattern and SSE fan-out for `\x00rt:` topics, and `/__vertebra/ws/` and `/__vertebra/sse/` refuse them. Each socket write shares the broker's `Bytes`. An SHM worker sends publications above one channel slot as ordered stream frames on `PUBSUB_STREAM_ID`.
- **Close codes**: `1008` signals session expiry or recheck denial, `1003` a text frame, `1007` a malformed frame, and `1012` an unknown connection in Python. `1011` signals a frame timeout, `1013` a lagging subscriber, and `1001` shutdown.
- **Other ASGI servers**: the same mount serves the socket in Python with `store` (default `MemoryWebSocketConnectTokenStore` from `vertebra.framework.security.websocket`) and an optional `subscribe` stream. Unprojected rooms use 1-arg `subscribe(room)`, while projected rooms require 2-arg `subscribe(room, viewer_channel)` so each visibility group reads its own channel. [^live-auth]
- **In-process tests**: by default `SyncTestClient` and `AsyncTestClient` drive the ticket route and the ASGI socket path with `store`, for both a hand-mounted `LiveStateTicketMount` and `LiveStatePlugin`, including under a nested `Vertebra` mount. [^live-test-client]
- **Ingress test mode**: with `realtime_transport="ingress"` the clients serve LiveState sockets through `IngressRealtimeHarness`. A mount sends ingress grants and room publications through an `IngressSink`; the default sink calls `realtime_grant_put` and `pubsub_publish`, and `_bind_ingress_sink` swaps in the harness for the client's lifetime. On exit the harness closes open sockets with `1001`, then `_detach_ingress()` returns tickets to `store` and the server sink comes back; a failed open releases every mount the same way. Test sockets apply the ingress backpressure: 64 unread frames, then 1024 buffered room publications, then a `1013` lag close. Upgrades run a Python port of `admit_upgrade`, the function `handle_realtime_upgrade` calls for the transport, origin, ticket, grant, and socket-credential checks. Shared vectors pin the port to the Rust function, and the worker side runs the real `RealtimeConnections` operations. Publications from code that calls `pubsub_publish` directly do not reach ingress test sockets. [^live-test-ingress] [^live-auth] [^live-ingress] [^live-worker]
- `LiveStateClient.connectTransport` ships with a built-in zero-dependency `defaultLiveStateCodec` (MessagePack with 64-bit `bigint`), making `codec` optional. Browser ticket connections mint a new single-use `wsct.<22-char-id>.<43-char-secret>` token (71 ASCII bytes, SHA-256 of the full token, max TTL 120 s) per attempt and offer it alongside an application subprotocol, dropping any socket whose selected protocol is the ticket item. The native connector uses an actual Authorization header. [^live-client]

Apple arm64 WKWebView uses the `tauri://localhost` origin. The native smoke verifies exact CORS preflights, coalesced bearer refresh, distinct one-use tickets and binary room snapshots before and after reconnect. [Authenticated room integration](../../../../../docs/usage/queues-and-realtime.md#authenticated-livestate-for-a-native-webview)

[^live-auth]: `src/py/vertebra/framework/realtime/auth.py` and `src/py/tests/unit/framework/test_realtime_auth.py`.
[^live-worker]: `src/py/vertebra/server/realtime/sessions.py` and `src/py/tests/unit/server/test_realtime_dispatch.py`.
[^live-ingress]: `src/rs/vertebra-http/src/realtime.rs`, `src/rs/vertebra-http/tests/it/realtime.rs`, and `src/py/tests/integration/server/test_realtime_ingress.py`.
[^live-grants]: `src/rs/vertebra-core/src/realtime.rs` and `src/rs/vertebra-py/src/realtime.rs`.
[^live-client]: `src/ts/vertebra-client/src/live/index.ts`, `src/ts/vertebra-client/src/websocket.ts`, and `src/ts/vertebra-client/tests/live.test.ts`.
[^live-test-client]: `src/py/vertebra/testing/_common.py`, `src/py/tests/unit/testing/test_client_http.py`, `src/py/tests/unit/testing/test_client_realtime.py`, and `src/py/tests/unit/testing/test_client_di_overrides.py`.
[^live-test-ingress]: `src/py/vertebra/testing/_ingress.py`, `_ingress_admission.py`, `_ingress_ops.py`, `src/rs/vertebra-http/tests/fixtures/realtime_admission.json`, and `src/py/tests/unit/testing/test_client_realtime_ingress.py`.
[^src-framework-live-py]: `src/py/vertebra/framework/realtime/live.py` — Python implementation module (src/py/vertebra/framework/realtime/live.py).
[^src-src-live-index-ts]: `src/ts/vertebra-client/src/live/index.ts` — TypeScript client module (src/ts/vertebra-client/src/live/index.ts).
[^src-live-counter-example]: `docs/examples/live_state_and_ssr.py` serves the native HTTP live-state example.
[^src-tests-live-test-ts]: `src/ts/vertebra-client/tests/live.test.ts` — TypeScript client module (src/ts/vertebra-client/tests/live.test.ts).
[^live-codec]: `src/py/vertebra/framework/realtime/live.py::StateDeltaFrame` — Live frame serialization.
