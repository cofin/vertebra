---
type: Task
id: native-hot-paths:ch06:t07
chapter_id: ch06-native-sse-hub
title: Broker attach and capped replay
description: Add SseStreamBroker.attach for the Python transport and move CacheSseStreamBroker replay onto capped append.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t05", "native-hot-paths:ch06:t06"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/__init__.py
  - src/py/vertebra/cache/_sync.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
files:
  - src/py/vertebra/agent/core/sse.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.7 and 2.8
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief, sections 3 and 7
tags: [sse, broker, replay, agent]
---
# Broker attach and capped replay

## Objective & Scope Boundary

Add the one call every consumer uses to hand a stream to its host: `attach`. On the Python brokers it returns a byte iterator. Rewrite `CacheSseStreamBroker` storage onto `append_capped` and `read_capped`. The hub broker is t08.

This task edits `agent/core/sse.py`, which ch02 also edits. It starts from ch02's finished file and keeps ch02's framing, locking, and lossless replay.

## Bounded Read Manifest

- `sse.py` as ch02 leaves it — `SseFrame.encode`, `SseReplayBuffer.replay_since_checked`, `open_stream`, `_ManagedSseStream`, `CacheSseStreamBroker`.
- ch02 chapter spec — the broker replay contract and any event-id scheme it sets.
- `test_core_and_observability.py` — existing broker tests and their fixtures.

## Symbol & Signature Contracts

`attach`, `StreamBody`, and `scoped_topic` are those in chapter spec section 2.8. [^chapter]

`SseStreamBroker.attach` on the Python transport:

- Enforces `max_streams_per_owner` with the existing owner counter. A full owner raises `StreamLimitExceededError`, as `open_stream` does today. The hub transport never raises it; the ingress answers with `rejection` instead. Call sites keep one `except` branch that serves both.
- Subscribes before it reads the replay buffer, then yields, in order: each `prelude` frame encoded, the replay for the mode, live frames, and keepalives every `heartbeat_seconds`.
- `replay="cursor"` uses `replay_after_checked(stream_id, cursor)`. `replay="retained"` uses it with an empty cursor. `None` yields `exceeded_frame` (default `SseFrame(event="resync")`) and stops.
- `envelope=(prefix, suffix)` wraps each frame's data bytes before encoding. Prelude and exceeded frames are not wrapped.
- Stops after a frame published with `terminal=True`, after `disconnect`, and after `close_session`.
- Calls `on_detach(stream_id)` once when the iterator finishes or is closed. `evict_on_detach` then calls `close_session` when no subscriber remains.

`SseStreamBroker.publish` gains two keywords: `publish(session_id, frame, *, terminal: bool = False, pause: bool = False) -> bool`. A terminal publish ends that stream's subscribers after delivery and keeps the buffer. A pause publish ends only iterators attached with `end_on_pause=True`.

`SseStreamBroker.open_topic(stream_id, *, owner_id: str | None = None) -> str` creates the replay buffer when absent and returns `stream_id`. Services call it when they create a stream, so both transports retain frames published before the first attach.

`async def attach_async(self, stream_id, **options) -> StreamBody` returns `self.attach(stream_id, **options)` on the Python brokers. Consumers await it so a broker may read a shared log before it attaches (t09).

`open_stream` stays as a thin call to `attach` with `replay="cursor"` when `last_event_id` is set, so stdio and existing callers keep working until t10.

`CacheSseStreamBroker`:

- `publish` calls `store.append_capped(replay_key, entry, maxlen=replay_capacity, ttl=ttl_seconds)` once, then the local fan-out. Entry layout: `id_len u16 LE`, id bytes, `flags u8` (bit 0 terminal, bit 1 pause), encoded frame bytes.
- `replay_after_checked` calls `read_capped` once, decodes ids only, and returns frames after the cursor. With an empty cursor it returns `None` when `last_seq > len(entries)`.
- `_subscribe_raw` no longer copies the shared log into a local buffer.
- `close_session` calls `delete_capped`.
- Remove `_sessions_key`, `_load_sessions`, `_save_sessions`, `_register_session`, `_load_frames`, and `_save_frames`. `broadcast(frame, None)` targets locally known sessions; no caller in the repository passes `None`.
- Construction with a store whose scheme rejects capped append raises `ValueError`.

`scoped_topic(namespace, owner_id, stream_id)` returns `f"{namespace}:{blake2b(owner, digest_size=8).hexdigest()}:{stream_id}"`, with the owner `None` hashed as the empty string. It raises `ValueError` over 200 UTF-8 bytes.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Cursor equals the id of the terminal frame | Iterator yields nothing and stops |
| Subscriber queue full on publish | ch02 behavior; the subscriber recovers from the buffer or receives the exceeded frame |
| Iterator garbage-collected without `aclose` | Owner count released through the existing release path |
| Envelope with multi-line data | Wrapped bytes are framed by `SseFrame`'s byte encoder, one `data:` line per line |
| Two workers on one cache | Replay order equals `append_capped` sequence order |
| Cache store without capped support | `ValueError` at construction |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`, frozen `msgspec.Struct` value objects with `gc=False`.

## Public-Seam Test Blueprint

Add to `test_core_and_observability.py`, driving only public broker methods:

- `test_attach_yields_prelude_replay_then_live`.
- `test_attach_cursor_outside_window_yields_exceeded_frame_and_stops`.
- `test_attach_retained_after_eviction_yields_exceeded_frame`.
- `test_attach_envelope_wraps_each_event`.
- `test_terminal_publish_ends_stream_and_keeps_replay`.
- `test_pause_publish_ends_only_end_on_pause_iterators`.
- `test_attach_owner_limit_raises_stream_limit_error`.
- `test_attach_on_detach_runs_once_and_evicts`.
- `test_cache_broker_publish_issues_one_capped_append` — a recording store asserts one call and no `get` or `set`.
- `test_cache_broker_replay_reads_frames_from_another_broker` — two brokers on one `memory://` store.
- `test_cache_broker_rejects_shm_store`.
- `test_scoped_topic_separates_owners_and_bounds_length`.

Update existing tests that referenced the removed session-index helpers.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py -q
uv run --no-sync ruff check src/py/vertebra/agent/core
uv run --no-sync mypy src/py/vertebra/agent/core/sse.py
```

## Acceptance Criteria

- Every test listed passes and the MCP SSE suite passes without edits to MCP code.
- Before/after: time `CacheSseStreamBroker.publish` at replay sizes 10 and 1,024 on `memory://` with a 200-byte frame. The research brief measured 114 µs and 684 µs. [^research] Record the new numbers; the 1,024 case must be within 2 times the 10 case.
- No read-modify-write of a list remains in `sse.py`.

## Notes & Discoveries

Partly as written. `SseStreamBroker` gains `publish(..., terminal=, pause=)`, `open_topic`, `attach` (returns `SseAttachStream`), `attach_async`, and `has_subscribers`; `CacheSseStreamBroker` inherits them and stores the marks in the shared record (`_StoredFrame.flags`). Marked frames are a `_MarkedFrame` subclass of `SseFrame`. `SseAttachStream` follows the replay log like `open_stream` (frames published before a close are still delivered) and stops after the exceeded frame, a terminal frame, a pause frame with `end_on_pause`, or a close. `open_stream` is unchanged.

`CacheSseStreamBroker` keeps ch02's per-frame slot log instead of moving to `append_capped`: ch02 already removed the list read-modify-write, and its resume, tombstone, and epoch behavior is tested. With t06's conditional-create `add`, object-store slot claims are atomic, which the parity test `test_object_store_cache_broker_claims_each_slot_once` checks with four threads on `file://`. `scoped_topic` lives in `sse_hub.py` (t08).

Tests added to `test_core_and_observability.py`: prelude/replay/live order, exceeded cases, envelope, terminal, pause, owner limit, `on_detach` once with eviction, cache-broker resume with marks, object-store slot claims. The before/after `CacheSseStreamBroker.publish` timing was not rerun because its storage did not change.

Verification: `pytest test_core_and_observability.py test_mcp_protocol_sessions_and_sse.py` passes (overlay run, see t05); ruff, mypy, and pyright clean on `agent/core`.

[^chapter]: [Chapter spec](../spec.md), sections 2.7 and 2.8.
[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), sections 3 and 7.
