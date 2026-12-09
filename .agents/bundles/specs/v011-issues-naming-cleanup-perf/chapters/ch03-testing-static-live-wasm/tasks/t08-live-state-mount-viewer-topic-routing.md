---
type: Task
id: "ch03-testing-static-live-wasm:t08"
chapter_id: ch03-testing-static-live-wasm
title: "Per-viewer topic routing, viewer attach and detach lifecycle, and revocation parity across realtime mounts"
description: "Wire per-viewer LiveStateRoom projection, viewer attach/detach hooks, private viewer topics, and visibility-group revocation into LiveStateTicketMount and RealtimeConnections."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch03-testing-static-live-wasm:t07"
read_set:
  - "src/py/vertebra/framework/live.py:388-468"
  - "src/py/vertebra/framework/realtime_auth.py:196-260"
  - "src/py/vertebra/framework/realtime_auth.py:349-438"
  - "src/py/vertebra/framework/realtime_auth.py:535-636"
  - "src/py/vertebra/framework/realtime_auth.py:815-821"
  - "src/py/vertebra/server/_realtime.py:187-280"
  - "src/py/tests/unit/server/test_realtime_dispatch.py:141-290"
files:
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/server/_realtime.py
tests:
  - src/py/tests/unit/framework/security/test_websocket_security.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
estimated_loc: 205
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-realtime-auth
    resource: src/py/vertebra/framework/realtime_auth.py
    title: "LiveStateTicketMount and RoomSocket authorization"
  - id: src-realtime-worker
    resource: src/py/vertebra/server/_realtime.py
    title: "Worker RealtimeConnections registry"
  - id: src-live
    resource: src/py/vertebra/framework/live.py
    title: "LiveStateRoom projection API"
tags:
  - live-state
  - realtime
  - security
  - websocket
completed_at: 2026-12-09T22:30:57Z
blocked_reason: null
---

# Task t08 — Per-Viewer Topic Routing & Lifecycle Across `LiveStateTicketMount` and `RealtimeConnections`

## Objective & Scope Boundary

Wire `LiveStateRoom` per-viewer projection (`t07`) [^src-live] across both ingress-backed (`RealtimeConnections`) [^src-realtime-worker] and ASGI (`LiveStateTicketMount.__call__`) [^src-realtime-auth] paths. Route projected sockets to per-viewer or visibility-group private topics, track viewer attach/detach cleanly across connection open/close/prune, and preserve `recheck_socket` / `_same_room` permission revocation.

Out of scope for this task: Rust `vertebra-http` realtime bridge (`realtime.rs` requires zero changes) and test client WebSocket sessions (`t02`).

## Bounded Read Manifest

- `src/py/vertebra/framework/live.py:388-468` — `LiveStateRoom.is_projected`, `viewer_channel`, `attach_viewer`, `detach_viewer(viewer_channel)`, `project_frame`, and `handle_client_frame` from `t07`.
- `src/py/vertebra/framework/realtime_auth.py:196-260` — `RoomSocket` struct and `LiveStateTicketMount.__init__` `subscribe` signature.
- `src/py/vertebra/framework/realtime_auth.py:349-438` — `publish`, `open_socket`, `socket_frame`, `recheck_socket`, and `room_topic`.
- `src/py/vertebra/framework/realtime_auth.py:535-636` — `_room_topic`, `_websocket`, `_handle_frames`, and `_forward_publications`.
- `src/py/vertebra/framework/realtime_auth.py:815-821` — `_is_direct_frame` and `_same_room`.
- `src/py/vertebra/server/_realtime.py:187-280` — `RealtimeConnections.handle`, `_prune`, `_open`, `_frame`, and `_recheck`.
- `src/py/tests/unit/server/test_realtime_dispatch.py:141-290` — worker realtime dispatch test suite.

## Symbol & Signature Contracts

### Updates in `src/py/vertebra/framework/realtime_auth.py`

1. `RoomSocket`:
   - Keep existing required fields (`room`, `context`, `session`, `topic`) and add optional `viewer_channel: str | None = None` so direct test construction remains compatible.
2. `LiveStateTicketMount.__init__` `subscribe` contract:
   - Extend the `subscribe` parameter annotation to accept both legacy 1-arg `Callable[[LiveStateRoom], AsyncIterator[bytes]]` and channel-aware 2-arg `Callable[[LiveStateRoom, str], AsyncIterator[bytes]]` receiving `(room, viewer_channel)`.
   - Inspect `subscribe` once during `__init__` via `inspect.signature(subscribe)` (checking positional parameter count or `*args`) and store `self._subscribe_accepts_channel: bool`.
3. `LiveStateTicketMount.open_socket(...) -> RoomSocket | int`:
   - After authorizing `room`, call `viewer_channel = room.attach_viewer(realtime_session.principal)`.
   - Return `RoomSocket(room=room, context=context, session=realtime_session, topic=topic, viewer_channel=viewer_channel)`.
4. `LiveStateTicketMount.close_socket(self, socket: RoomSocket) -> None`:
   - Resolve `channel = socket.viewer_channel if socket.viewer_channel is not None else socket.room.viewer_channel(socket.context.principal)`.
   - Call `socket.room.detach_viewer(channel)` so close, prune, and role-downgrade revocation always decrement the exact bucket recorded at attach time.
5. `LiveStateTicketMount.room_topic(self, socket: RoomSocket) -> str`:
   - Compute `channel = socket.viewer_channel if socket.viewer_channel is not None else socket.room.viewer_channel(socket.context.principal)`.
   - Return `self._room_topic(channel)` (unchanged `"\x00rt:{prefix}:{room.channel}"` for unprojected rooms; `"\x00rt:{prefix}:{room.channel}#{vkey}"` for projected rooms).
6. `LiveStateTicketMount.socket_frame(self, socket: RoomSocket, payload: bytes) -> tuple[list[bytes], list[bytes]]`:
   - When `not socket.room.is_projected`: preserve the exact existing path (`frames = await socket.room.handle_client_frame(payload)`, split into `direct` and `publications`).
   - When `socket.room.is_projected`:
     - If `socket.room.has_publisher`: invoke `frames = await socket.room.handle_client_frame(payload, principal=socket.context.principal)` and return `([f for f in frames if _is_direct_frame(f)], [])`.
     - If `not socket.room.has_publisher`: pass `publish_fn=self.publish` when `self._ingress_prefix is not None`, else `None`. When attached to an ingress, return `([f for f in frames if _is_direct_frame(f)], [])` because `pubsub_publish` already delivered each viewer's bytes. Otherwise split `frames` into `(direct, publications)`.
7. `LiveStateTicketMount.recheck_socket(self, socket: RoomSocket) -> bool`:
   - Keep expiry and security-epoch checks intact.
   - Resolve `resolved = await self._authorized_room(socket.context, socket.topic)`.
   - Return `False` if `not _same_room(socket.room, resolved)`.
   - If `resolved is not None`: compare `expected_channel = socket.viewer_channel if socket.viewer_channel is not None else socket.room.viewer_channel(socket.context.principal)` against `resolved.viewer_channel(socket.context.principal)`; return `False` when the viewer's visibility group changed so stale topics are revoked immediately.
8. `LiveStateTicketMount._websocket`, `_handle_frames`, and `_forward_publications` (ASGI path):
   - Before `websocket.accept`: if `self._subscribe is not None and not self._subscribe_accepts_channel and room.is_projected and room.has_publisher`, raise `ImproperConfigurationError` explaining that projected rooms with `publish_fn` require a 2-arg `subscribe(room, viewer_channel)` callback.
   - After `websocket.accept`: record `viewer_channel = room.attach_viewer(session.principal)` and wrap the task group in `try: ... finally: room.detach_viewer(viewer_channel)` (passing the recorded `viewer_channel`, never recomputing from `session.principal`).
   - In `watch_authority`: check both `_same_room(room, resolved)` and `resolved.viewer_channel(session.principal) == viewer_channel` (revoking with `403` close code if either changes).
   - In `_handle_frames(self, room: LiveStateRoom, principal: Principal, receive: _Receive, send: _Send)`: call `await room.handle_client_frame(payload, principal=principal)` so `SYNC_REQUEST` and deltas project for `principal` and suppressed `None` deltas send nothing. When `self._subscribe is not None`, send only direct frames (`_is_direct_frame(frame)`).
   - In `_forward_publications(self, room: LiveStateRoom, viewer_channel: str, principal: Principal, send: _Send)`:
     - When `self._subscribe_accepts_channel` is `True`: iterate `self._subscribe(room, viewer_channel)` and forward each pre-projected `payload` directly without decoding or re-running `room.project_frame`.
     - When `self._subscribe_accepts_channel` is `False` and `not room.is_projected`: iterate `self._subscribe(room)` and forward raw `payload` unchanged.
     - When `self._subscribe_accepts_channel` is `False` and `room.is_projected` (only reachable when `not room.has_publisher`, consuming an external raw unprojected room stream): decode each raw payload via `StateDeltaFrame.decode`, project once with `room.project_frame(frame, principal)`, skip `None`, and send `projected.encode()`.

### Updates in `src/py/vertebra/server/_realtime.py`

1. In `RealtimeConnections.handle` (`_OP_CLOSE` branch): pop `entry = self._entries.pop(conn_id, None)` under `self._lock`; if `entry is not None`, call `entry.mount.close_socket(entry.socket)` outside the lock.
2. In `RealtimeConnections._prune`: collect pruned `_Entry` objects while holding `self._lock`, then call `entry.mount.close_socket(entry.socket)` outside the lock for each pruned entry.
3. In `RealtimeConnections._open`: if duplicate `conn_id` check fails after `mount.open_socket(...)` succeeded, call `mount.close_socket(result)` before returning `(409, _EMPTY)`.

## Edge Cases & Error Semantics

- **Unprojected room parity**: `test_open_with_ticket_session_returns_private_topic_and_expiry`, `test_frame_splits_direct_and_publications_without_publisher`, and 1-arg `subscribe(room)` ASGI tests continue receiving `"\x00rt:/live:doc"` and identical direct/publication records.
- **Non-contradictory ASGI subscribe contract**: Projected rooms using `publish_fn` publish pre-projected frames strictly to `f"{room.channel}#{vkey}"`; 2-arg `subscribe(room, viewer_channel)` reads only that viewer's channel and forwards bytes once without double-projecting or cross-viewer overwrites. Pairing a 1-arg `subscribe(room)` with a projected `has_publisher` room fails loudly with `ImproperConfigurationError`.
- **No cross-viewer leakage on ingress**: When viewer A (admin) and viewer B (member) connect to the same projected `LiveStateRoom`, viewer A subscribes to `"\x00rt:/live:doc#admin"` and viewer B to `"\x00rt:/live:doc#member"`. A mutation from A publishes redacted bytes to B's topic and full bytes to A's topic, and suppresses topics where `project_delta` returns `None`.
- **Viewer leak prevention**: `_OP_CLOSE`, `_prune` on expiry, duplicate `conn_id` `409`, and ASGI disconnect/exception all call `detach_viewer(attached_channel)` so `room.active_viewer_channels` drops to `()` when all sockets disconnect.
- **Visibility-group downgrade revocation**: If a viewer's resolved `viewer_channel` changes from `"room#staff"` to `"room#public"` during `recheck_socket` or `watch_authority`, revoke the socket with `403` / `4403` and detach `"room#staff"` (never decrementing an unrelated `"public"` viewer).
- **No deadlock under lock**: Always invoke `entry.mount.close_socket(entry.socket)` after releasing `self._lock` in `RealtimeConnections`.

## Public-Seam Test Blueprint

1. In `src/py/tests/unit/server/test_realtime_dispatch.py`:
   - Projected room with admin and member sessions: `_open` returns distinct private topics (`"\x00rt:/live:doc#admin"` and `"\x00rt:/live:doc#member"`). `SYNC_REQUEST` returns viewer-projected `SYNC_RESPONSE`. Client `FIELD_SET` and `ACTION_CALL` publish viewer-specific payloads and suppress `None` deltas with or without explicit `publish_fn`.
   - `_OP_CLOSE`, `_prune`, and duplicate `conn_id` (`409`) detach viewers cleanly so `room.active_viewer_channels` empties.
   - `recheck` (`_OP_RECHECK`) returns `403` when room channel changes OR when the viewer's `viewer_channel` visibility group changes from `"staff"` to `"public"`, and subsequent `_OP_CLOSE` detaches `"staff"` while leaving an active `"public"` socket attached.
   - Unprojected room continues returning `"\x00rt:/live:doc"` unchanged.
2. In `src/py/tests/unit/framework/security/test_websocket_security.py`:
   - Two-viewer ASGI `LiveStateTicketMount` test (admin and guest connected concurrently to one projected `LiveStateRoom` backed by a channel-keyed in-memory pub/sub broker with `publish_fn(channel, payload)` and 2-arg `subscribe(room, viewer_channel)`):
     - Admin and guest receive distinct projected `SYNC_RESPONSE` snapshots.
     - One mutation (`FIELD_SET` / `ACTION_CALL`) delivers exactly one unredacted frame to admin and exactly one redacted frame to guest (or zero when suppressed), using a non-idempotent projector to prove zero double-projection and zero cross-viewer overwrites.
   - Misconfigured 1-arg `subscribe(room)` paired with a projected `has_publisher` room raises `ImproperConfigurationError`, while 1-arg `subscribe(room)` on a projected room without `publish_fn` projects raw frames once per viewer.
   - Visibility-group downgrade revocation closes with `4403` and detaches the originally attached `"staff"` bucket while leaving an unrelated `"public"` viewer intact.

## Verification

Run realtime dispatch and WebSocket security tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/security/test_websocket_security.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/realtime_auth.py src/py/vertebra/server/_realtime.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/security/test_websocket_security.py
uv run --no-sync mypy src/py/vertebra/framework/realtime_auth.py src/py/vertebra/server/_realtime.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/security/test_websocket_security.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [x] `LiveStateTicketMount` attaches and detaches viewers by recorded `viewer_channel` on ASGI and ingress lifecycles, passes `principal` into `handle_client_frame`, and routes projected sockets to per-viewer private topics.
- [x] Channel-aware 2-arg `subscribe(room, viewer_channel)` forwards pre-projected bytes once without double-projecting, and two-viewer ASGI tests verify zero cross-viewer overwrites.
- [x] `RealtimeConnections` detaches viewers on `_OP_CLOSE`, `_prune`, and duplicate-open `409`.
- [x] `recheck_socket` and ASGI `watch_authority` revoke sockets when channel or visibility group changes without leaking the prior viewer bucket.
- [x] Unprojected rooms retain identical topic names and zero-overhead single-encode fan-out.
- [x] All verification commands exit `0` with zero inline `#` comments.

## Notes & Discoveries

- Rust `vertebra-http` (`src/rs/vertebra-http/src/realtime.rs`) validates only `is_private_topic` (`topic.starts_with("\x00rt:")`), so per-viewer private topics work across the Rust ingress with zero Rust edits.
- Kept private `LiveStateTicketMount._forward_publications(self, room, send, viewer_channel=None, principal=None)` with `send` as the second positional parameter so `tools/benchmarks/realtime_fanout.py:134` continues passing workspace `pyright` without modifying undeclared files.
- Preserved the 1-arg `room.handle_client_frame(payload)` call when `not room.is_projected` in `_handle_frames` (matching `socket_frame`) so unprojected `LiveStateRoom` subclasses overriding `handle_client_frame(self, raw_bytes)` (such as `WaitingRoom` in `test_realtime_auth.py`) remain compatible with zero overhead.

[^src-realtime-auth]: `src/py/vertebra/framework/realtime_auth.py` — LiveStateTicketMount and RoomSocket authorization.
[^src-realtime-worker]: `src/py/vertebra/server/_realtime.py` — Worker RealtimeConnections registry.
[^src-live]: `src/py/vertebra/framework/live.py` — LiveStateRoom projection API.
