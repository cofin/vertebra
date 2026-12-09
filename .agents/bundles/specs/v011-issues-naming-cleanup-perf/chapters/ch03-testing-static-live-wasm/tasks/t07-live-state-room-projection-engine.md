---
type: Task
id: "ch03-testing-static-live-wasm:t07"
chapter_id: ch03-testing-static-live-wasm
title: "Per-viewer LiveStateRoom snapshot and delta projection engine with BATCH_PATCH support"
description: "Add optional project_snapshot, project_delta, and viewer_key callbacks, BATCH_PATCH delta application, and viewer channel tracking on LiveState and LiveStateRoom."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/live.py:1-36"
  - "src/py/vertebra/framework/live.py:84-180"
  - "src/py/vertebra/framework/live.py:318-441"
  - "src/ts/vertebra-client/src/live/index.ts:392-417"
  - "src/py/tests/unit/framework/test_live_state.py:83-216"
files:
  - src/py/vertebra/framework/live.py
tests:
  - src/py/tests/unit/framework/test_live_state.py
estimated_loc: 190
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-live
    resource: src/py/vertebra/framework/live.py
    title: "LiveState and LiveStateRoom implementation"
  - id: src-ts-live
    resource: src/ts/vertebra-client/src/live/index.ts
    title: "TypeScript LiveStateClient BATCH_PATCH semantics"
tags:
  - live-state
  - projection
  - security
  - realtime
completed_at: 2026-12-09T22:18:24Z
blocked_reason: null
---

# Task t07 — Per-Viewer `LiveStateRoom` Snapshot & Delta Projection Engine

## Objective & Scope Boundary

Add optional per-viewer snapshot projection, delta projection/redaction (covering `FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, and `BATCH_PATCH`), and viewer-key topic tracking to `LiveState` and `LiveStateRoom` in `src/py/vertebra/framework/live.py` [^src-live]. Preserve the unchanged single-encode, single-channel fast path with zero extra allocations when no projector is configured.

Out of scope for this task: `LiveStateTicketMount` and `RealtimeConnections` wiring (`t08`) and `__slots__` on `LiveState` (`ch06`).

## Bounded Read Manifest

- `src/py/vertebra/framework/live.py:1-36` — module exports and `StateOpcode` enum.
- `src/py/vertebra/framework/live.py:84-180` — `StateDeltaFrame.encode` and `decode` for all 8 opcodes including `BATCH_PATCH`.
- `src/py/vertebra/framework/live.py:318-441` — `LiveState.snapshot`, `encode_sync_response`, `apply_delta`, `dispatch_action`, and `LiveStateRoom`.
- `src/ts/vertebra-client/src/live/index.ts:392-417` — TypeScript `applyBatchPatch` contract for `BATCH_PATCH` (`value` is `dict[str, Any]`) [^src-ts-live].
- `src/py/tests/unit/framework/test_live_state.py:83-216` — existing `LiveStateRoom` unit tests.

## Symbol & Signature Contracts

### Additions on `LiveState` in `src/py/vertebra/framework/live.py`

1. `def field_name(self, field_id: int) -> str | None`:
   - Return `self._field_names.get(field_id)` so user `project_delta` callbacks can map `frame.field_id` to field names without reading private attributes.
2. Extend `LiveState.apply_delta(self, frame: StateDeltaFrame) -> bool`:
   - Handle `StateOpcode.BATCH_PATCH` matching the TypeScript client's `applyBatchPatch`:
     - Require `isinstance(frame.value, dict)`; return `False` otherwise.
     - Advance `self._hlc.receive(frame.timestamp_ns)`.
     - For each `(name, field_val)` where `isinstance(name, str)` and not `name.startswith("_")`: resolve `fid = self._field_ids.get(name) or self.compute_field_id(name)`, skip if `frame.timestamp_ns < self._field_timestamps.get(fid, 0)`, otherwise update `_field_timestamps[fid]`, `_field_names[fid]`, and set attribute via `object.__setattr__`, marking `accepted = True`.
     - Return `accepted`.

### Additions on `LiveStateRoom` in `src/py/vertebra/framework/live.py`

1. Type aliases (importing `Principal` under `if TYPE_CHECKING:` from `vertebra.framework.security`):
   - `type SnapshotProjector = Callable[[dict[str, Any], Principal | None], dict[str, Any]]`
   - `type DeltaProjector = Callable[[StateDeltaFrame, Principal | None], StateDeltaFrame | None]`
   - `type ViewerKeyFn = Callable[[Principal | None], str]`
2. Extend `LiveStateRoom.__slots__` with `"_project_delta"`, `"_project_snapshot"`, `"_viewer_key"`, `"_viewer_lock"`, and `"_viewers"`.
3. Update `LiveStateRoom.__init__`:
   ```python
   def __init__(
       self,
       channel: str,
       state: LiveState,
       publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
       *,
       project_snapshot: SnapshotProjector | None = None,
       project_delta: DeltaProjector | None = None,
       viewer_key: ViewerKeyFn | None = None,
   ) -> None:
   ```
   - Allocate `self._viewers: dict[str, _ViewerBucket] | None = {}` and `self._viewer_lock: threading.Lock | None = threading.Lock()` only when `project_snapshot is not None or project_delta is not None`. Otherwise keep both `None` so unprojected rooms allocate zero viewer dicts and zero locks.
4. Properties & viewer management:
   - `@property def is_projected(self) -> bool`: returns `self._project_snapshot is not None or self._project_delta is not None`.
   - `@property def active_viewer_channels(self) -> tuple[str, ...]`: returns `()` when unprojected; else acquires `self._viewer_lock` and returns `tuple(f"{self.channel}#{key}" for key in self._viewers)`.
   - `def resolve_viewer_key(self, principal: Principal | None = None) -> str`:
     - When `self._viewer_key is not None`: call `key = self._viewer_key(principal)`; validate non-empty `str` without `"\x00"`, else raise `ValueError`.
     - Else default: `"anonymous"` when `principal is None`; `f"{principal.tenant_id}:{principal.subject}"` when `principal.tenant_id` is truthy; else `principal.subject or "anonymous"`.
   - `def viewer_channel(self, principal: Principal | None = None) -> str`:
     - Return `self.channel` when `not self.is_projected`, else `f"{self.channel}#{self.resolve_viewer_key(principal)}"`.
   - `def attach_viewer(self, principal: Principal | None) -> str`:
     - When `not self.is_projected`: return `self.channel` immediately.
     - Else compute `key = self.resolve_viewer_key(principal)`, acquire `self._viewer_lock`, increment refcount for `key` in `self._viewers` (storing `principal`), and return `f"{self.channel}#{key}"`.
   - `def detach_viewer(self, viewer_channel: str) -> None`:
     - Accepts the exact `viewer_channel` string returned by `attach_viewer` (or a bare `viewer_key` without `#`) so visibility-group downgrades never recompute a drifted key.
     - When `not self.is_projected` or `self._viewers is None` or `self._viewer_lock is None` or `viewer_channel == self.channel`: return immediately.
     - Extract `prefix = f"{self.channel}#"`; compute `key = viewer_channel[len(prefix):] if viewer_channel.startswith(prefix) else viewer_channel`.
     - Acquire `self._viewer_lock`, decrement refcount on `self._viewers.get(key)`, and remove the bucket when `refcount <= 0`.
5. Projection & frame handling:
   - `def encode_sync_response(self, principal: Principal | None = None) -> bytes`:
     - When `self._project_snapshot is None`: return `self.state.encode_sync_response()`.
     - Else call `projected = self._project_snapshot(self.state.snapshot(), principal)` and return `StateDeltaFrame(opcode=StateOpcode.SYNC_RESPONSE, state_id=self.state.state_id, value=projected).encode()`.
   - `def project_frame(self, frame: StateDeltaFrame, principal: Principal | None = None) -> StateDeltaFrame | None`:
     - When `self._project_delta is None` or `frame.opcode not in _DELTA_OPCODES`: return `frame`.
     - Else call `self._project_delta(frame, principal)` (returning `StateDeltaFrame | None`; `None` suppresses delivery).
   - `async def broadcast_pending(self, *, publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None) -> list[bytes]`:
     - Effective publisher: `publish_fn if publish_fn is not None else self._publish_fn`.
     - When `not self.is_projected`: exact unchanged fast path (drain encoded deltas once, append to `_history`, publish to `self.channel`, return encoded list).
     - When `self.is_projected`: drain `StateDeltaFrame`s once and record each canonical unprojected `frame.encode()` once in `self._history` (never duplicating N copies or mixing redacted and unredacted frames). Snapshot `viewers = list(self._viewers.items())` under `self._viewer_lock` before awaiting. Fan each frame across `viewers`, projecting via `project_frame(frame, bucket.principal)`, skipping `None`, encoding once per group, and awaiting `effective_publish_fn(f"{self.channel}#{vkey}", encoded)`. Return the canonical drained bytes list.
   - `async def handle_client_frame(self, raw_bytes: bytes, *, principal: Principal | None = None, publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None) -> list[bytes]`:
     - `SYNC_REQUEST`: return `[self.encode_sync_response(principal=principal)]`.
     - `ACTION_CALL`: dispatch action on `self.state`. When `not self.is_projected`, keep the existing path. When `self.is_projected`, drain pending `StateDeltaFrame`s once, append each canonical unprojected delta once to `self._history`, snapshot `viewers` under `self._viewer_lock`, and publish projected deltas to attached viewer channels. Build the caller's projected frames for `principal` (omitting `None`), append `result_frame.encode()`, and return that list.
     - Delta (`FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, `BATCH_PATCH`): apply delta via `self.state.apply_delta(frame)`. When `not self.is_projected`, keep the single-encode path. When `self.is_projected`, append canonical unprojected `frame.encode()` once to `self._history`, snapshot `viewers` under `self._viewer_lock`, publish projected deltas to attached viewer channels, and return `[caller_projected.encode()]` or `[]` if `None`.

## Edge Cases & Error Semantics

- **Unprojected fast path**: With default `project_snapshot=None` and `project_delta=None`, `room._viewers` and `room._viewer_lock` are `None`, `room.is_projected` is `False`, `viewer_channel(principal) == room.channel`, and `encode_sync_response()` / `broadcast_pending()` / `handle_client_frame()` execute the exact existing code path.
- **Canonical history**: In projected rooms, `_history` and `published_frames` store each canonical unprojected delta exactly once per mutation, never duplicating frames N times across visibility groups or mixing redacted and unredacted bytes.
- **Role-downgrade safe detach**: Passing the attached `viewer_channel` returned by `attach_viewer` into `detach_viewer` always decrements the original visibility bucket even when `viewer_key(principal)` later resolves to a different group.
- **Thread and coroutine safety**: Mutating `_viewers` under `self._viewer_lock` and iterating a `list(self._viewers.items())` snapshot prevents `RuntimeError` during awaits and avoids refcount races under free-threaded Python `3.14t`/`3.15t`.
- **Visibility-group deduplication**: Two viewers with the same `viewer_key(principal)` (for example `"role:member"`) share one bucket with `refcount == 2`, so `project_delta` and `encode()` run once per visibility group, not once per socket. Detaching one viewer keeps the bucket active (`refcount == 1`); detaching the second removes it.
- **Suppressed deltas (`None`)**: When `project_delta` returns `None`, nothing is published to that viewer's channel and nothing is returned for that caller.
- **All four delta opcodes**: `project_delta` handles `FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, and `BATCH_PATCH`, including mutating or redacting `value` (for example dropping secret keys from a `BATCH_PATCH` dict or replacing a secret string with `"***"`).
- **Invalid `viewer_key` output**: Empty string or string containing `"\x00"` raises `ValueError`.
- **No eager import of `security`**: Import `Principal` strictly inside `if TYPE_CHECKING:`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/framework/test_live_state.py`, add tests covering:

1. Unprojected `LiveStateRoom`: `is_projected is False`, `_viewers is None`, `_viewer_lock is None`, `viewer_channel(principal) == room.channel`, single publish call to `room.channel`.
2. Snapshot projection: `encode_sync_response(principal=admin)` includes private fields while `encode_sync_response(principal=guest)` redacts them; `SYNC_REQUEST` via `handle_client_frame(..., principal=...)` returns the viewer-specific `SYNC_RESPONSE`.
3. Delta projection across all four opcodes (`FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, `BATCH_PATCH`):
   - Admin receives unredacted delta on `room#admin`; member receives redacted delta on `room#member`; guest receives nothing when `project_delta` returns `None`.
   - `room.published_frames` records exactly one canonical unprojected frame per mutation (no N-way duplication or redacted/unredacted mixing).
   - `ACTION_CALL` broadcasts projected deltas to all attached viewer channels and returns only the caller's projected deltas plus `ACTION_RESULT`.
4. Visibility-group refcounting and role-downgrade detach via `viewer_key=lambda p: "staff" if "staff" in p.roles else "public"`:
   - Two `"staff"` viewers share one channel (`publish_fn` called once per delta for `room#staff`); detaching one attached channel keeps publications flowing; detaching the second removes the channel.
   - If a viewer's roles change from `"staff"` to `"public"`, calling `detach_viewer(attached_channel)` decrements `"staff"` while leaving an active `"public"` viewer untouched.
   - Attaching or detaching a viewer inside an awaiting `publish_fn` never raises `RuntimeError`.
5. `LiveState.apply_delta` with `BATCH_PATCH` updates fields honoring LWW timestamps and `LiveState.field_name(field_id)` resolves field names accurately.
6. Invalid `viewer_key` returning `""` or `"\x00"` raises `ValueError`.

## Verification

Run live state tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_live_state.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/live.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync mypy src/py/vertebra/framework/live.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [ ] `LiveStateRoom` accepts `project_snapshot`, `project_delta`, and `viewer_key`, and exposes `is_projected`, `viewer_channel`, `attach_viewer`, `detach_viewer(viewer_channel)`, `project_frame`, `encode_sync_response(principal=None)`, and `handle_client_frame(raw_bytes, *, principal=None, publish_fn=None)`.
- [ ] Unprojected rooms preserve the single-encode shared-channel path with `_viewers is None` and `_viewer_lock is None`.
- [ ] Projected rooms record canonical unprojected deltas once in `_history`, synchronize `_viewers` via `threading.Lock`, iterate a snapshot across awaits, and suppress `None` results across all four delta opcodes.
- [ ] All verification commands exit `0` with zero inline `#` comments.

## Notes & Discoveries

- Using `#` as the channel-to-viewer-key separator (`f"{self.channel}#{key}"`) prevents collisions with valid `LiveStateTicketMount` topic names (`[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}`) while remaining valid under Rust `is_private_topic`.
- Replaced `hasattr` guards before `object.__delattr__` in `LiveState.delete_field` and `LiveState.apply_delta` (`FIELD_DELETE`) with `contextlib.suppress(AttributeError)` so repeated `FIELD_DELETE` frames on fields with class-level defaults do not raise `AttributeError`.

[^src-live]: `src/py/vertebra/framework/live.py` — LiveState and LiveStateRoom implementation.
[^src-ts-live]: `src/ts/vertebra-client/src/live/index.ts` — TypeScript LiveStateClient BATCH_PATCH semantics.
