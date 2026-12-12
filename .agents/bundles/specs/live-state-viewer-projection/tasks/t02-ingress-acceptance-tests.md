---
type: Task
id: "live-state-viewer-projection:t02"
chapter_id: null
title: Fog-of-war, whisper, and client-frame isolation tests through the ingress mount seam
description: Prove fog-of-war redaction, whisper isolation, and that another group's projector error keeps the caller's socket open, for principals connected through RealtimeConnections and LiveStateTicketMount.
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on: ["live-state-viewer-projection:t01"]
read_set:
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/live.py
  - .agents/bundles/specs/live-state-viewer-projection/spec.md
files: []
tests:
  - src/py/tests/unit/server/test_realtime_dispatch.py
estimated_loc: 190
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: realtime-conns
    resource: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
    title: Worker registry answering ingress open, frame, and close operations
  - id: ticket-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: Ticket mount open_socket, socket_frame, and publish
  - id: live-room
    resource: repo:src/py/vertebra/framework/live.py::LiveStateRoom
    title: Projected LiveStateRoom with default tenant and subject viewer keys
tags: [live-state, projection, security, acceptance]
---

# t02 — Fog-of-war, whisper, and client-frame isolation tests through the ingress mount seam

## Objective & Scope Boundary

This task covers R4, the client-frame half of R2, and acceptance scenarios 1, 2, and 5 in the root `spec.md`. Real sockets go through `RealtimeConnections.handle`[^realtime-conns] into `LiveStateTicketMount.open_socket` and `socket_frame`[^ticket-mount]. A projected `LiveStateRoom`[^live-room] backs them.

This task adds tests only:
- The fog-of-war and whisper tests pass against the current code.
- The client-frame isolation test passes only after t01 lands.
- If a test exposes a leak, stop and route it through revise; do not patch production code here.
- The TestClient WebSocket API is out of scope.

## Bounded Read Manifest

- `src/py/tests/unit/server/test_realtime_dispatch.py`:
  - the `published` fixture, which patches `realtime_auth.pubsub_publish`
  - the helpers `_session` (sets `tenant_id="team"`), `_mount`, `_request`, `_open_body`, `_op`, `_records`, `_sync_request`, and `_make_projected_room`
  - `test_projected_room_routes_viewer_topics_sync_and_deltas`, the pattern to copy
- `src/py/vertebra/server/_realtime.py`: `RealtimeConnections.handle`, `_open`, `_frame`, and the op codes.
- `src/py/vertebra/framework/realtime_auth.py`: `open_socket`, `socket_frame`, `publish`, and `room_topic`.
- `src/py/vertebra/framework/live.py`: `LiveStateRoom.resolve_viewer_key`, `encode_sync_response`, and `handle_client_frame`.

## Contracts & Edge Cases

- Add a `Skirmish(LiveState)` test state with two fields:
  - `board: dict[str, str] | None = None` maps a cell id to the subject of the player who owns it.
  - `whisper: dict[str, str] | None = None` holds `from`, `to`, and `text`.
- Define module constants `BOARD_FID = Skirmish.compute_field_id("board")` and `WHISPER_FID = Skirmish.compute_field_id("whisper")`. The module-level projectors receive only `(frame, principal)`, so they compare `frame.field_id` against these constants.
- Board deltas: replace every cell the viewer does not own (`owner != principal.subject`) with `"fog"`.
- Whisper deltas: return the frame when `principal.subject` is the sender or the recipient; otherwise return `None`.
- Snapshots: mask the board the same way, and drop `whisper` unless it involves the viewer.
- Sessions come from the existing `_session(subject=...)` helper, so every principal has `tenant_id="team"`. Use the default viewer key (no `viewer_key` argument, no roles). Expected topics:
  - `"\x00rt:/live:doc#team:red"`
  - `"\x00rt:/live:doc#team:blue"`
  - `"\x00rt:/live:doc#team:green"`
- Construct the room as `LiveStateRoom("doc", Skirmish(), project_snapshot=..., project_delta=...)`, matching the `"doc"` channel in `_make_projected_room`. Build it without `publish_fn`, so the attached mount publishes each viewer's frames through `LiveStateTicketMount.publish`.
- Client mutations are `FIELD_SET` frames sent with `_op(2, conn_id, frame)` from the mutating player's connection. Give them timestamps above `time.time_ns()` so last-write-wins accepts them.
- Assert decoded values per topic from `published`. Assert direct `SYNC_RESPONSE` records from `_records(body)`.
- Client-frame isolation test setup:
  - Build a `ProjectedDocument` room with `viewer_key` mapping roles to `admin`, `member`, or `broken`.
  - Its `project_delta` returns `frame` for `admin`, returns a redacted title for `member`, and raises `RuntimeError("projector down")` for `broken`.
  - Open three connections with matching roles.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_fog_of_war_redacts_board_per_connected_player` | Setup: `red` and `blue` open, and `red` sets `board={"a1": "red", "b2": "blue", "c3": "red"}`. `#team:red` gets `{"a1": "red", "b2": "fog", "c3": "red"}`. `#team:blue` gets `{"a1": "fog", "b2": "blue", "c3": "fog"}`. `blue`'s `SYNC_REQUEST` returns `blue`'s masked board. |
| `test_whisper_reaches_only_sender_and_recipient` | Setup: `red`, `blue`, and `green` open, and `red` sets `whisper={"from": "red", "to": "blue", "text": "flank left"}`. Only `#team:red` and `#team:blue` are published. `green`'s `SYNC_REQUEST` snapshot has no `whisper` key; `blue`'s has it. |
| `test_other_group_projector_failure_keeps_caller_socket_open` | The `admin` connection's `FIELD_SET` answers status 200 with no error records. `#admin` gets the new title and `#member` gets the redacted title. Nothing is published to `#broken`. A follow-up `SYNC_REQUEST` on the `admin` connection answers 200. `caplog` records the `#broken` projection failure. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/server/test_realtime_dispatch.py
uv run --no-sync ruff format --check src/py/tests/unit/server/test_realtime_dispatch.py
uv run --no-sync pytest src/py/tests/unit/server/test_realtime_dispatch.py -q --tb=short
```

## Acceptance Criteria

- All three tests pass once t01 has landed.
- The tests drive everything through `RealtimeConnections.handle`.
  - They call no private room or mount methods.
  - They mock nothing except the existing `pubsub_publish` boundary fixture.

[^realtime-conns]: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
[^ticket-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
[^live-room]: repo:src/py/vertebra/framework/live.py::LiveStateRoom
