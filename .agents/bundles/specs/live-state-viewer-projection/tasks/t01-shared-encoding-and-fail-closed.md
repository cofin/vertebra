---
type: Task
id: "live-state-viewer-projection:t01"
chapter_id: null
title: Share projected encodings and isolate per-group projector failures
description: Reuse canonical bytes and per-object encodings across visibility groups, and skip only the failing group when a delta projector raises, in LiveStateRoom.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/live.py
  - src/py/tests/unit/framework/test_live_state.py
  - .agents/bundles/specs/live-state-viewer-projection/spec.md
files:
  - src/py/vertebra/framework/live.py
tests:
  - src/py/tests/unit/framework/test_live_state.py
estimated_loc: 210
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: live-room
    resource: repo:src/py/vertebra/framework/live.py::LiveStateRoom
    title: LiveStateRoom projected broadcast and client frame paths
  - id: live-frame
    resource: repo:src/py/vertebra/framework/live.py::StateDeltaFrame
    title: StateDeltaFrame encoding
tags: [live-state, projection, performance, tdd]
---

# t01 — Share projected encodings and isolate per-group projector failures

## Objective & Scope Boundary

Implement R1 and R2 from the root `spec.md` inside `LiveStateRoom`[^live-room]:

- Pass canonical bytes alongside each drained frame into `_publish_projected_frames`. Use the private signature in spec section 2.2.
- Reuse those bytes when `project_delta` returns the canonical frame object. Encode each distinct projected object once per frame.
- Catch projector and `encode()` errors per group. Log the viewer channel and error, skip that group, and publish to the others.
- Re-raise the first projector error only on the server-side `broadcast_pending` path. On the client-frame path, log another group's projector error without raising it, so the caller's socket stays open.
- Reuse canonical bytes for the caller's reply in both projected branches of `handle_client_frame`: the delta branch and the `ACTION_CALL` branch.

Out of scope: any change inside the unprojected branches (`if not self.is_projected:` in `broadcast_pending` and `handle_client_frame`), viewer key logic, `realtime_auth.py`, and the `_history` growth question.

## Bounded Read Manifest

- `src/py/vertebra/framework/live.py`: `LiveStateRoom._publish_projected_frames`, `broadcast_pending`, `handle_client_frame`, `project_frame`, and `StateDeltaFrame.encode`[^live-frame].
- `src/py/tests/unit/framework/test_live_state.py`: `SecretDocState`, `_role_viewer_key`, `_project_doc_delta`, the existing projection tests to reuse fixtures, and `test_projected_publish_isolates_publish_failures_and_preprojects_before_send`, whose `strict_room` half pins the abort-all contract this task replaces.
- Root `spec.md` sections 2.2, 2.4, and 2.8.

## Contracts & Edge Cases

- `_publish_projected_frames(frames: list[tuple[StateDeltaFrame, bytes]], publish_fn, *, raise_projection_errors: bool)`: for each pair, seed `memo = {id(frame): canonical}` and `held = [frame]`. For each `(vkey, bucket)` in the locked snapshot:
  - inside `try`, call `projected = self.project_frame(frame, bucket.principal)`. If the result is `None`, skip the group.
  - look up `encoded = memo.get(id(projected))`. On a miss, encode, store the bytes in `memo`, and append the object to `held`.
  - on `except Exception as exc`, call `_logger.exception("LiveStateRoom projection failed for viewer channel %r", topic)`, where `topic = f"{self.channel}#{vkey}"`, keep the first projection error, and continue.
- Publishing stays as it is: every delivery is attempted, and publish errors are logged and kept.
- After the publish loop:
  - with `raise_projection_errors=True`, raise the first projection error if there is one, otherwise the first publish error.
  - with `False`, raise only the first publish error. Projection errors were already logged.
- `broadcast_pending` projected branch: build `pairs = [(frame, frame.encode()) for frame in drained]`, append each canonical payload to `_history`, pass `pairs` to the helper with `raise_projection_errors=True`, and return the canonical list. Add the `Raises:` section from spec 2.2 to the docstring.
- `handle_client_frame` `ACTION_CALL` projected branch: build pairs the same way and pass `raise_projection_errors=False`. For the caller reply, use the canonical bytes when `project_frame(delta, principal) is delta`, otherwise encode the projected frame. Append `result_frame.encode()` last.
- `handle_client_frame` delta projected branch: pass `[(frame, encoded)]` with `raise_projection_errors=False`. Return `[encoded]` when the caller's projection `is frame`, `[]` when it is `None`, and otherwise the projected encoding.
- Update the `handle_client_frame` docstring to match spec 2.2. Caller projection errors propagate without a fallback. `encode_sync_response` stays unchanged; its `project_snapshot` errors already propagate.
- No inline `#` comments. Keep class member order. Use Google-style docstrings on any new private helper only when it has a docstring.

## Test Matrix

All tests go in `src/py/tests/unit/framework/test_live_state.py`. Capture `publish_fn` payloads without copying them, so byte identity is observable.

| Test | Asserts |
| --- | --- |
| `test_projected_broadcast_reuses_canonical_bytes_for_unchanged_frames` | Two subject-keyed groups and a projector returning `frame`. Both published payloads and the returned list entry are the same object as `room.published_frames[-1]` |
| `test_projected_broadcast_encodes_shared_projected_object_once` | The projector returns one cached redacted frame object for two groups. Both payloads are the same object, and it differs from the canonical bytes |
| `test_client_delta_reply_reuses_canonical_bytes_when_projection_is_identity` | `handle_client_frame(FIELD_SET, principal=admin)` returns a single item that is the same object as `published_frames[-1]` |
| `test_projector_failure_skips_only_the_failing_group` | Groups `ok` and `broken`; the projector raises `RuntimeError("boom")` for `broken`. `broadcast_pending` raises `RuntimeError`, only `doc#ok` was published, `published_frames` holds the canonical frame, and `caplog` names `doc#broken` |
| `test_client_frame_logs_other_group_projector_failure_without_raising` | Groups `admin` (the caller), `member`, and `broken`. `handle_client_frame(FIELD_SET, principal=admin)` returns the caller's reply without raising. `#admin` and `#member` are published, `#broken` is not, the state holds the new value, and `caplog` names `#broken` |
| `test_projected_publish_isolates_publish_failures_and_preprojects_before_send` (existing, rewrite) | Keep the first half (a publish failure on `#admin` still delivers to `#member` and re-raises). Rewrite the `strict_room` half with a publisher that never fails: `#admin` receives the frame, `#member` receives nothing, and `broadcast_pending` re-raises the projector's `ValueError`. Rename it to `test_projected_publish_isolates_publish_and_projector_failures`, and change the docstring from "projector errors send no partial frames" to state the per-group contract |
| `test_snapshot_projector_failure_sends_no_snapshot` | A raising `project_snapshot` makes `handle_client_frame(SYNC_REQUEST, principal=...)` raise and return no bytes |
| Existing `test_unprojected_room_preserves_single_channel_fast_path` | Still passes unchanged |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/live.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync ruff format --check src/py/vertebra/framework/live.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync mypy src/py/vertebra/framework/live.py
uv run --no-sync pytest src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/security/test_websocket_security.py -q --tb=short
git diff -U0 src/py/vertebra/framework/live.py
```

The last command is a manual check. The diff must show no changed line inside either unprojected branch.

## Acceptance Criteria

- All six new tests and the rewritten publish-isolation test pass, and the existing projection tests in `test_live_state.py`, `test_realtime_dispatch.py`, and `test_websocket_security.py` stay green.
- The unprojected branches of `broadcast_pending` and `handle_client_frame` are unchanged.
- No viewer receives an unprojected frame when its projector raises.

[^live-room]: repo:src/py/vertebra/framework/live.py::LiveStateRoom
[^live-frame]: repo:src/py/vertebra/framework/live.py::StateDeltaFrame
