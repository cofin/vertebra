---
type: Spec
flow_id: live-state-viewer-projection
title: LiveState Per-Viewer Projection Hardening
description: Close the remaining per-viewer projection gaps in LiveStateRoom and LiveStateTicketMount with shared encodings, per-group fail-closed projection errors, a no-projector micro-benchmark, and fog-of-war and whisper acceptance tests.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: "live-state-viewer-projection:t01"
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-309
    resource: https://github.com/cofin/vertebra/issues/309
    title: Per-viewer state projection and redaction in LiveStateRoom
  - id: live-room
    resource: repo:src/py/vertebra/framework/live.py::LiveStateRoom
    title: LiveStateRoom projection, viewer buckets, and broadcast paths
  - id: live-frame
    resource: repo:src/py/vertebra/framework/live.py::StateDeltaFrame
    title: StateDeltaFrame positional MessagePack encoding
  - id: ticket-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: Ticket mount socket open, frame split, recheck, and ASGI forwarding
  - id: realtime-conns
    resource: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
    title: Worker registry answering ingress open, frame, recheck, and close
  - id: principal
    resource: repo:src/py/vertebra/framework/security/_principal.py::Principal
    title: Authenticated principal carrying subject, tenant, roles, and scopes
  - id: micro-bench
    resource: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
    title: Python micro-benchmark suite behind make bench-micro
  - id: ts-live-client
    resource: repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient
    title: TypeScript LiveState client snapshot replacement on transport sync
  - id: live-knowledge
    resource: repo:.agents/bundles/knowledge/domains/framework/live-state.md
    title: Live State Synchronization knowledge chapter
  - id: realtime-docs
    resource: repo:docs/usage/queues-and-realtime.md
    title: Per-viewer LiveState projection usage guide
tags: [live-state, realtime, projection, security, performance]
---

# LiveState Per-Viewer Projection Hardening

<!-- truth: start -->
- Per-viewer projection already ships on `LiveStateRoom`: `project_snapshot`, `project_delta`, and `viewer_key` group viewers into reference-counted visibility groups on `"{channel}#{key}"` topics.
- `LiveStateTicketMount` attaches a viewer on socket open, detaches on close, revokes a socket when its resolved viewer channel changes, and answers `SYNC_REQUEST` with the caller's projected snapshot.
- The projector stays on the room. `resolve_room` keeps returning one shared room per topic; it gains no projection policy.
- Delivery stays on the channel publish model: one publish per visibility group per frame, and one Rust ingress topic per group.
- This spec changes four things:
  - Projected broadcasts encode each distinct projected frame once and reuse the canonical bytes when a projector returns the frame unchanged.
  - A delta projector error for one group skips only that group and fails closed. A server-side broadcast re-raises it after the other groups publish; a client frame only logs it.
  - `make bench-micro` gains a no-projector and a projected broadcast sample.
  - New tests cover fog-of-war redaction and whisper isolation between principals connected through the ingress mount seam.
- Unprojected rooms keep their code path byte for byte: one encode, one publish to `room.channel`, no viewer buckets.
- No Rust or TypeScript change. The TypeScript client already replaces state on a transport `SyncResponse`.
- Tests use `LiveStateRoom`, `LiveStateTicketMount`, and `RealtimeConnections` directly, not the TestClient WebSocket API.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Multi-user rooms must send each viewer only what that viewer may see. Examples are fog-of-war cells, private card hands, and whispers addressed to one player[^issue-309].
The room-level projection hooks exist, but four gaps remain against the issue's acceptance criteria:

1. Projected rooms re-encode a frame for every visibility group even when the projector returns the canonical frame unchanged.
2. One failing `project_delta` call aborts delivery to every visibility group.
3. No `make bench-micro` sample measures the no-projector broadcast path.
4. No test covers whisper isolation or fog-of-war redaction between principals connected through the mount.

Objectives: close those gaps, keep unprojected rooms on their current path, and correct the projection usage docs.

### 1.2 Upstream Execution Baseline

The issue describes release `0.11.0`, where `LiveStateRoom` held one state and published identical bytes to one channel. The code has moved on, so this spec follows the code:

- `LiveStateRoom.__init__` accepts `project_snapshot`, `project_delta`, and `viewer_key`. It allocates `_viewers` and `_viewer_lock` only when a projector is set[^live-room].
- `resolve_viewer_key` defaults to tenant plus subject. It escapes `%`, `:`, and `~` in the tenant, and adds a 12-hex SHA-256 digest of sorted roles and scopes when either is non-empty. The usage guide still describes the default as `"{tenant_id}:{subject}"`[^realtime-docs].
- `encode_sync_response(principal)` projects the snapshot, and `handle_client_frame` passes the principal through on `SYNC_REQUEST`.
- `_publish_projected_frames` takes a snapshot of the viewer buckets, projects and encodes per `(frame, bucket)`, and publishes every delivery. It logs and re-raises the first publish error.
- `LiveStateTicketMount.open_socket` and the ASGI `_websocket` path call `attach_viewer`. `close_socket` and the ASGI `finally` call `detach_viewer`. `socket_frame` routes projected rooms through `self.publish` once the mount is attached to the ingress[^ticket-mount].
- `RealtimeConnections._frame` maps `ValueError` to 400. Any other exception escapes to `RealtimeConnections.handle`, which logs it and returns 500[^realtime-conns].
- The TypeScript `LiveStateClient` applies a transport `SyncResponse` with `replace=true`, so a reconnect under a narrower visibility group drops fields that are now hidden. No client change is needed[^ts-live-client].
- Both `docs/changelog/index.md` and the hand-maintained repo-root `CHANGELOG.md` already credit issue 309 for the projection hooks. Nothing syncs the two files. This spec amends that bullet in place in both files and adds no new one.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Room projection | `src/py/vertebra/framework/live.py::LiveStateRoom`, `::StateDeltaFrame`[^live-frame] | In-process. Public API unchanged; private `_publish_projected_frames` changes | `docs/usage/queues-and-realtime.md`, `knowledge/domains/framework/live-state.md` |
| Mount seams | `src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount` | In-process. Read only; no change | Same |
| Ingress worker seam | `src/py/vertebra/server/_realtime.py::RealtimeConnections` | In-process test seam; `pubsub_publish` is the external boundary, patched by the existing `published` fixture | None |
| Principal | `src/py/vertebra/framework/security/_principal.py::Principal`[^principal] | In-process value object | None |
| Micro-benchmarks | `tools/benchmarks/micro.py::run_all_micro_benchmarks`[^micro-bench] | Tooling. Two new public bench functions | `knowledge/testing/benchmarks-and-free-threaded.md` (reference only) |
| Client sync | `src/ts/vertebra-client/src/live/index.ts::LiveStateClient` | Read only; no change | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Live State Synchronization](../../knowledge/domains/framework/live-state.md)[^live-knowledge]: wire format, projection, and ingress fan-out.
- [Hot-path caching and async dispatch](../../knowledge/patterns/python/hot-path-and-async-dispatch.md): fast paths stay free of new work when a feature is off.
- [Benchmarks and free-threaded](../../knowledge/testing/benchmarks-and-free-threaded.md): micro-benchmark conventions.
- Skills: `.agents/skills/python-framework/SKILL.md` (no inline `#` comments, Google docstrings, class member order) and `.agents/skills/review-performance/` for the fast-path check.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1 Shared encodings**: For each frame, a projected broadcast encodes every distinct projected object once. If `project_delta` returns the canonical frame object, every group gets the canonical bytes already recorded in `published_frames`, and so does the caller's reply. If it returns one object for several groups, those groups share one encoding.
- **R2 Per-group fail-closed projection**: If `project_delta` or `encode()` raises for one group, that group gets no frame for that delta, and the room logs the viewer channel and error. Every other group still receives the frame. What happens next depends on the entry point:
  - **Server-side broadcast** (`broadcast_pending`, called by application code): the room re-raises the first projector error after publishing, matching the publish-error contract.
  - **Client frame** (`handle_client_frame`, reached through `RealtimeConnections._frame`, `LiveStateTicketMount.socket_frame`, or the ASGI `_handle_frames`): the room applies the caller's frame and returns the caller's projected reply. It does not re-raise another group's projector error, so the caller's socket stays open. An error in the caller's own projection still propagates.
  - A `project_snapshot` error always propagates, with no fallback to the unprojected snapshot.
- **R3 No-projector fast path**: Unprojected rooms keep the existing branches in `broadcast_pending`, `handle_client_frame`, `LiveStateTicketMount.socket_frame`, and `_forward_publications` unchanged. `make bench-micro` reports `live_room_broadcast_unprojected` and `live_room_broadcast_projected`.
- **R4 Acceptance coverage**: Tests cover two principals connected to one room through `RealtimeConnections` and `LiveStateTicketMount`. They prove fog-of-war cell redaction on deltas and on `SYNC_REQUEST`. A third connected principal proves a whisper between the first two never reaches it.
- **R5 Docs**: The usage guide and the knowledge chapter state the real default viewer key, shared encodings, failure semantics, and a whisper example.

### 2.2 Concrete Contracts

The public room API is unchanged. Tasks refer to these existing signatures by name:

```python
type SnapshotProjector = Callable[[dict[str, Any], Principal | None], dict[str, Any]]
type DeltaProjector = Callable[[StateDeltaFrame, Principal | None], StateDeltaFrame | None]
type ViewerKeyFn = Callable[[Principal | None], str]


class LiveStateRoom:
    def __init__(
        self,
        channel: str,
        state: LiveState,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
        *,
        project_snapshot: SnapshotProjector | None = None,
        project_delta: DeltaProjector | None = None,
        viewer_key: ViewerKeyFn | None = None,
    ) -> None: ...

    async def broadcast_pending(
        self,
        *,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> list[bytes]:
        """Drain pending mutations and broadcast them to the channel or attached viewer channels.

        Returns:
            Canonical encoded frames, in drain order.

        Raises:
            Exception: The first projector or publisher error, raised after every other
                viewer channel receives its frames.
        """

    async def handle_client_frame(
        self,
        raw_bytes: bytes,
        *,
        principal: Principal | None = None,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> list[bytes]:
        """Process an incoming client delta or action frame and return outbound response frames.

        Projector errors for other viewer groups are logged and never raised here.

        Raises:
            ValueError: When the frame is malformed.
            Exception: The first publisher error, or an error from the caller's own projection.
        """
```

The private broadcast helper changes shape so the canonical bytes travel with each frame and the caller picks the error policy:

```python
async def _publish_projected_frames(
    self,
    frames: list[tuple[StateDeltaFrame, bytes]],
    publish_fn: Callable[[str, bytes], Awaitable[None]],
    *,
    raise_projection_errors: bool,
) -> None:
    """Project, encode once per distinct projected frame, and publish to each viewer channel."""
```

`broadcast_pending` passes `raise_projection_errors=True`. Both projected branches of `handle_client_frame` pass `False`. Publish errors re-raise in both cases, as they do today.

The helper keeps a per-frame memo keyed by `id(projected)`, seeded with the canonical frame and its bytes. It also holds every projected object in a local list so each `id` stays unique while that frame's loop runs.

New micro-benchmark functions in `tools/benchmarks/micro.py`:

```python
def benchmark_live_room_broadcast_unprojected(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark one field mutation plus broadcast_pending on an unprojected LiveStateRoom."""


def benchmark_live_room_broadcast_projected(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark one field mutation plus broadcast_pending across four projected visibility groups."""
```

Both benchmarks drive `broadcast_pending()` with a private `_drive_ready(coro)` helper. It calls `coro.send(None)`, returns the `StopIteration` value, and raises `RuntimeError` if the coroutine suspends. The publish sink never awaits, so no event loop is involved.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborators |
| --- | --- | --- |
| Application mutation loop | `LiveStateRoom.broadcast_pending(publish_fn=)` | `LiveState.drain_deltas`, `StateDeltaFrame.encode`, `_publish_projected_frames`, `publish_fn` |
| `LiveStateTicketMount.socket_frame`, ASGI `_handle_frames` | `LiveStateRoom.handle_client_frame(raw, principal=, publish_fn=)` | `LiveState.apply_delta`, `LiveState.dispatch_action`, `project_frame`, `LiveStateTicketMount.publish` -> `pubsub_publish` |
| `RealtimeConnections._open` | `LiveStateTicketMount.open_socket` | `LiveStateRoom.attach_viewer`, `resolve_viewer_key` |
| `RealtimeConnections` close, prune, duplicate open | `LiveStateTicketMount.close_socket` | `LiveStateRoom.detach_viewer` |
| Client `SYNC_REQUEST` | `LiveStateRoom.encode_sync_response(principal)` | `project_snapshot`, `LiveState.snapshot` |
| `run_all_micro_benchmarks` | `benchmark_live_room_broadcast_unprojected`, `benchmark_live_room_broadcast_projected` | `LiveStateRoom.broadcast_pending`, `_drive_ready`, `_time_callable` |

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Behavior |
| --- | --- |
| Projector returns the canonical frame for every group | Every group and the caller reuse the canonical bytes object |
| Projector returns one new object for two groups | One `encode()` call; both groups share the bytes |
| Projector returns distinct but equal frames | One encoding per object. Projected values can be unhashable, so there is no structural dedupe |
| Projector returns `None` for a group | That group gets nothing; history keeps the canonical frame |
| Projector or `encode()` raises for one group during `broadcast_pending` | That group is skipped and logged; other groups receive; first error re-raised after publishing; state mutation and history kept |
| Another group's projector raises during a client frame | Logged with the viewer channel and error, not re-raised. The caller's frame is applied, the caller's group and every healthy group receive it, and the caller gets its reply. Ingress `_frame` answers 200, so the socket stays open; the ASGI socket keeps running |
| `publish_fn` raises for one channel | Unchanged: log, continue, re-raise first error |
| Projector raises for the caller's own reply | Error propagates out of `handle_client_frame`. A `ValueError` counts as a malformed frame: `_frame` answers 400 and the ingress closes the socket with 1007, and the ASGI `_handle_frames` also closes with 1007. Any other error reaches `RealtimeConnections.handle`, which logs it and answers 500, and the ingress closes with 1011. On the ASGI path that error ends the socket's task group. Either way the caller never receives unprojected bytes |
| `project_snapshot` raises on `SYNC_REQUEST` | Error propagates; no unprojected snapshot is sent |
| No viewers attached | No projection calls; canonical history recorded |
| Control opcodes (`SYNC_RESPONSE`, `ACTION_RESULT`) | Never projected; sent directly to the caller |
| Whisper addressed to one subject | Default key separates subjects, so only sender and recipient groups receive it |
| Two sockets with the same subject and grants | They share one bucket and one publish |
| Unprojected room | One encode, one publish to `room.channel`, `_viewers is None` |

### 2.5 Acceptance Scenarios

Ingress test sessions come from the existing `_session` helper, which sets `tenant_id="team"`. Default viewer keys are therefore `team:<subject>`, and topics look like `"\x00rt:/live:doc#team:red"`.

1. **Fog of war**: Given a room whose `board` maps cell ids to owners, and players `red` and `blue` connected through `RealtimeConnections`. Each player sees only the cells they own. When `red` sets `{"a1": "red", "b2": "blue", "c3": "red"}`, then `#team:red` receives `{"a1": "red", "b2": "fog", "c3": "red"}` and `#team:blue` receives `{"a1": "fog", "b2": "blue", "c3": "fog"}`. A `SYNC_REQUEST` from `blue` returns `blue`'s masked board.
2. **Whisper isolation**: Given `red`, `blue`, and `green` connected to one room. When `red` sets a whisper addressed to `blue`, then `#team:red` and `#team:blue` receive the whisper frame. `#team:green` receives nothing, and `green`'s `SYNC_REQUEST` omits the whisper.
3. **Shared encoding**: Given two groups and a projector that returns the frame unchanged. When `broadcast_pending()` runs, then both published payloads are the same bytes object as the last entry of `published_frames`.
4. **Fail-closed group on broadcast**: Given groups `ok` and `broken`, where the projector raises for `broken`. When `broadcast_pending()` runs, then `ok` receives the frame, `broken` receives nothing, the error re-raises, and `published_frames` holds the canonical frame.
5. **Fail-closed group on a client frame**: Given caller group `admin`, a healthy group `member`, and a group `broken` whose projector raises, all connected through `RealtimeConnections`. When the `admin` socket sends a `FIELD_SET`, then the operation answers 200 and `admin` and `member` receive the frame. `broken` receives nothing, and a later `SYNC_REQUEST` on the `admin` connection still answers 200.
6. **Benchmarks**: `run_all_micro_benchmarks(iterations=5)` reports both `live_room_broadcast_*` samples.

### 2.6 Alternatives Considered

- **Projection policy on the mount through `resolve_room` (rejected)**: Projection describes the room's data, not the transport. Rooms also publish without a mount, through Litestar Channels, SSE, or custom brokers. Recheck already compares `resolved.viewer_channel(principal)` against the stored channel, so a mount-level policy would duplicate channel naming in two places.
- **One `LiveStateRoom` per visibility group sharing one `LiveState` (rejected)**: Every room drains the same `_pending_deltas`. The first room to broadcast would take the deltas from the others.
- **Per-socket projection at fan-out (rejected for the ingress)**: The Rust ingress forwards opaque bytes and shares one `Bytes` per topic across sockets. Per-socket projection would add Python work for every socket. It stays only as the ASGI one-argument `subscribe` fallback for rooms without a publisher.
- **Structural dedupe of projected frames (rejected)**: `value` can be a dict and therefore unhashable, and comparing values costs about as much as encoding them. Dedupe by identity costs O(1).
- **Fail open, or abort all, on projector error (rejected)**: Sending the canonical frame leaks hidden data. Aborting every group, the current behavior, lets one faulty group block every other viewer.

### 2.7 Non-Goals / Out-of-Scope

- TypeScript client changes, Rust ingress changes, and new opcodes.
- Depending on TestClient `websocket_connect`, which a separate spec adds.
- Validating projector output such as `state_id` or opcode. Projectors are trusted application code.
- Making the ASGI one-argument `subscribe` projection path encode per group instead of per socket.
- Bounding the growth of `LiveStateRoom._history`. This is recorded as an open question in planner notes.

### 2.8 Failure Modes / Invariants

- A viewer never receives an unprojected frame or snapshot from a projected room. Projection errors produce no delivery, never a fallback.
- Another viewer group's projector error never closes a client's socket. Only errors in the client's own projection or a publish error fail the client's frame.
- `published_frames` always holds canonical frames in drain order, whether projection or publishing fails.
- Unprojected rooms allocate no viewer buckets and make one encode and one publish per frame.
- Each visibility group gets at most one publish per frame, and each distinct projected object gets at most one `encode()` per frame.
- Viewer bucket snapshots are taken under `_viewer_lock` before any await, so attach and detach during a publish never corrupt iteration.

## 3. Documentation & OKF Knowledge Plan

`[0/4 files documented]`

- [ ] `docs/usage/queues-and-realtime.md`: in "Per-viewer LiveState projection", correct the default viewer key (tenant escaping and grant digest), add shared encodings and fail-closed error semantics, and add a whisper projector example (t04).
- [ ] `docs/changelog/index.md`: amend the existing projection bullet in place to mention shared encodings and per-group fail-closed projection errors (t04).
- [ ] `CHANGELOG.md`: the repo-root changelog is a separate copy that is maintained by hand and never synced. Apply the same amendment there; the edited bullet must be byte-identical in both files (t04).
- [ ] `.agents/bundles/knowledge/domains/framework/live-state.md`: update the projection truth bullet and section 2 room text for shared encodings and per-group error isolation (t04).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks | Verification |
| --- | --- | --- |
| R1 Shared encodings | t01 | `test_live_state.py` identity assertions on published bytes |
| R2 Per-group fail-closed projection | t01, t02 | `test_live_state.py` broadcast, client-frame, and snapshot-error tests; `test_realtime_dispatch.py` socket-stays-open test |
| R3 No-projector fast path | t01 (unprojected branches untouched), t03 | Diff review of unprojected branches; `test_benchmarks_cli.py` sample keys |
| R4 Acceptance coverage | t02 | `test_realtime_dispatch.py` fog-of-war and whisper tests; `test_websocket_security.py` projected ASGI tests stay green |
| R5 Docs | t04 | `make review-check`, `flow okf validate .agents/bundles`, changelog bullet diff between `CHANGELOG.md` and `docs/changelog/index.md` |

## 5. Implementation Plan

- [ ] live-state-viewer-projection:t01 — Share projected encodings and isolate per-group projector failures (tasks/t01-shared-encoding-and-fail-closed.md)
- [ ] live-state-viewer-projection:t02 — Fog-of-war, whisper, and client-frame isolation tests through the ingress mount seam (tasks/t02-ingress-acceptance-tests.md)
- [ ] live-state-viewer-projection:t03 — Add no-projector and projected room broadcast micro-benchmarks (tasks/t03-broadcast-micro-benchmarks.md)
- [ ] live-state-viewer-projection:t04 — Update projection usage docs, changelog, and knowledge chapter (tasks/t04-projection-docs.md)

t01 and t03 edit separate files and can run in parallel. t02 and t04 depend on t01: t02's client-frame test fails until t01 lands.

### Chapter / Phase Recovery Checkpoint (Fast Chapter Gate, < 60s)

Python only. No Rust or TypeScript changes, so no `make dev` rebuild:

```bash
uv run --no-sync ruff check src/py/vertebra/framework/live.py tools/benchmarks/micro.py src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync ruff format --check src/py/vertebra/framework/live.py tools/benchmarks/micro.py src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy src/py/vertebra/framework/live.py tools/benchmarks/micro.py
uv run --no-sync pytest src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/security/test_websocket_security.py src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
make review-check
flow okf validate .agents/bundles
bash -c "diff <(grep -F 'issues/309' CHANGELOG.md) <(grep -F 'issues/309' docs/changelog/index.md)"
```

The targeted pytest files currently run in about 4 seconds, and `make review-check` in about 4 seconds.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- Next: `live-state-viewer-projection:t01` and `t03` in one parallel step, then `t02` and `t04`.
- The projector-error policy in R2 is decided and recorded in `planner-notes.md`. The user can override it at approval. The remaining open question is listed there.

[^issue-309]: https://github.com/cofin/vertebra/issues/309
[^live-room]: repo:src/py/vertebra/framework/live.py::LiveStateRoom
[^live-frame]: repo:src/py/vertebra/framework/live.py::StateDeltaFrame
[^ticket-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
[^realtime-conns]: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
[^principal]: repo:src/py/vertebra/framework/security/_principal.py::Principal
[^micro-bench]: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
[^ts-live-client]: repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient
[^live-knowledge]: repo:.agents/bundles/knowledge/domains/framework/live-state.md
[^realtime-docs]: repo:docs/usage/queues-and-realtime.md
