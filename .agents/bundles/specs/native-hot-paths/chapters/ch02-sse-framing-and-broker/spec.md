---
type: Spec
flow_id: native-hot-paths
title: SSE framing and broker
description: Build SSE frames from bytes, make broker replay lossless with an explicit gap signal, make the broker safe across loops and threads, and replace the cache list rewrite with per-frame slots.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
parent_flow: native-hot-paths
chapter_id: ch02-sse-framing-and-broker
planning_status: complete
depends_on_chapters: [ch01-protocol-naming]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: c1bf5e7c
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T03:34:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 3
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R2 and shared contracts
  - id: sse-module
    resource: src/py/vertebra/agent/core/sse.py
    title: SSE frame codec, replay buffer, and stream brokers
  - id: cache-store
    resource: src/py/vertebra/cache/_sync.py::SyncCacheStore
    title: Synchronous cache store interface used by the cache-backed broker
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Product and engineering guidelines
tags: [sse, replay, broker, agent, performance, free-threaded]
---
# SSE framing and broker

<!-- truth: start -->
- `SseFrame.data` holds `bytes` or `str`, and `SseFrame.encode` builds the wire frame by bytes concatenation. Only LF, CR, and CRLF split a payload into `data:` lines.
- Every subscriber reads the per-session replay log through a cursor. No frame is copied into a bounded per-subscriber queue on the lossless paths, so a slow subscriber cannot drop frames.
- A cursor that is unknown or older than the retained window raises `SseReplayGapError` from `follow` and emits one `event: resync` frame from `open_stream`.
- `SseStreamBroker` guards its state with one lock and wakes each subscriber on the loop that owns it.
- `SseEventIdSequence` yields ids that are unique across workers and restarts.
- `CacheSseStreamBroker` appends one cache slot per frame with `SyncCacheStore.add`, and stores that do network or object I/O are written from a writer thread.
- The caller surface in section 2.2 is the contract ch06 keeps when it moves fan-out to the Rust hub.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What changes

Root requirement R2 covers the six findings in section 3 of the review brief. [^research] [^root-spec] All six live in one module. [^sse-module]

| # | Finding | Verified in code | Task |
| --- | --- | --- | --- |
| F1 | `str.splitlines()` splits on U+2028, U+2029, U+0085, `\x0b`, `\x0c`, `\x1c`–`\x1e` | Yes. `"a b".splitlines()` returns two items | t01 |
| F2 | Framing path goes through `str` and f-strings | Yes. 418 ns small frame, 12.6 µs for 20 KB on the debug build | t01 |
| F3 | Replay pushes into a 128-slot stream and stops on `WouldBlock`; `publish` drops for a full subscriber | Yes, in `_subscribe_raw` and `publish` | t02, t03 |
| F4 | No lock on `_subscribers`, `_buffers`, `_owner_stream_counts`; `send_nowait` runs on the publisher's loop | Yes. No lock exists in the module | t04 |
| F5 | Event ids come from a per-process counter | Yes, in `MCPCore._next_event_id` and `A2ATaskStore.next_event_id` | t05 |
| F6 | The cache broker rewrites the whole replay list and the session list per frame with synchronous I/O | Yes, in `publish`, `_load_frames`, `_save_frames`, `_register_session` | t06, t07 |

### 1.2 Baseline

Work starts after ch01 lands its renames. This chapter adds no version-relative names. The module has no Rust dependency, so no `make dev` rebuild is needed.

### 1.3 Files

| File | Role |
| --- | --- |
| `src/py/vertebra/agent/core/sse.py` | All production changes except one property |
| `src/py/vertebra/agent/core/__init__.py` | Export the new public names |
| `src/py/vertebra/cache/_sync.py` | Add the read-only `scheme` property (t07) |
| `src/py/tests/unit/agent/test_core_and_observability.py` | Canonical test file for `agent/core/sse.py` |
| `src/py/tests/unit/framework/test_cache_store.py` | Test for the `scheme` property |

### 1.4 Knowledge and skills

Read `knowledge/patterns/python/hot-path-and-async-dispatch.md`, `knowledge/testing/benchmarks-and-free-threaded.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, and `knowledge/domains/agent/mcp-limitations.md`. Use the `python-framework` and `review-performance` skills under `.agents/skills/`. [^guidelines]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **C1 Byte framing**: `SseFrame.encode` concatenates bytes and splits payloads only on LF, CR, and CRLF.
- **C2 Lossless replay**: A resumed subscriber receives every retained frame after its cursor, with no fixed slot limit.
- **C3 Explicit gap**: An unknown or evicted cursor, and a subscriber that falls behind the retained window, produce a typed signal.
- **C4 Loop and thread safety**: Broker state changes hold a lock, and subscribers wake on their own loop.
- **C5 Unique event ids**: Ids from one prefix never collide across workers or restarts.
- **C6 Bounded cache append**: Publishing to the cache broker costs a fixed number of small store calls and is atomic per frame across workers.
- **C7 No loop blocking on publish**: Stores that do network or object I/O are written off the calling thread.
- **C8 Stable caller surface**: Existing call sites in MCP, A2A, and the chat controller type-check and pass unchanged.

### 2.2 Caller surface kept by ch06

Callers depend only on the names in this table. ch06 replaces the internals behind them.

| Name | Signature | Notes |
| --- | --- | --- |
| `SseFrame` | fields `id: str = ""`, `event: str = "message"`, `data: bytes \| str = ""`, `retry_ms: int \| None = None`; `encode() -> bytes` | Bytes payloads are the fast path |
| `SSE_RESYNC_EVENT` | `Final[str] = "resync"` | Event name of the gap frame |
| `SseEventIdSequence` | `__init__(prefix: str)`, `next() -> str` | Returns `f"{prefix}-{token}-{n}"` |
| `SseReplayGapError` | `VertebraError` with `session_id: str`, `last_event_id: str` | Raised by `follow` iteration |
| `StreamLimitExceededError` | unchanged | |
| `SseSubscription` | `AsyncIterator[SseFrame]` with `session_id`, `aclose()`, async context manager | Returned by `follow` |
| `SseByteStream` | `AsyncIterator[bytes]` with `session_id`, `owner_id`, `last_event_id`, `aclose()` | Returned by `open_stream` |
| `publish` | `(session_id: str, frame: SseFrame) -> bool` | unchanged |
| `broadcast` | `(frame: SseFrame, session_ids: Sequence[str] \| None = None) -> int` | `None` targets sessions known to this worker |
| `follow` | `(session_id: str, last_event_id: str \| None = None) -> SseSubscription` | New lossless primitive |
| `open_stream` | `(session_id, *, owner_id=None, last_event_id=None, heartbeat_seconds=15.0, max_streams_per_owner=8) -> SseByteStream` | Parameters unchanged |
| `replay_after_checked` | `(session_id: str, last_event_id: str) -> list[SseFrame] \| None` | `None` means gap |
| `disconnect`, `close_session`, `active_stream_ids`, `owner_stream_count` | unchanged | |
| `CacheSseStreamBroker` | `close()`, `flush(timeout: float = 5.0) -> bool`, `ttl_seconds` | Constructor adds `store_capacity` and `max_pending_writes` |

`subscribe`, `replay_subscription`, `replay_after`, and `SseReplayBuffer` keep their signatures. They are in-process helpers. ch06 removes them once ch03 and ch04 call `follow`.

`replay_subscription` and `replay_after` return `SseReplay`, a `list[SseFrame]` subclass with `gap: bool`. `gap` is true when the cursor was unknown or evicted and the list holds every retained frame.

### 2.3 Cursor semantics

| `last_event_id` | `follow` and `open_stream` start at |
| --- | --- |
| `None` | The log head at subscribe time. Only later frames arrive |
| `""` | The oldest retained frame. A gap is signalled when frames were evicted |
| an id | The frame after that id. A gap is signalled when the id is not retained |

On a gap, `follow` raises `SseReplayGapError` and closes. `open_stream` emits `SseFrame(event=SSE_RESYNC_EVENT, data=b'{"reason":"replay_window_exceeded"}')` once and continues from the oldest retained frame.

### 2.4 Architecture

`publish` → lock → append to `SseReplayBuffer` (assigns a sequence number) → snapshot subscribers → unlock → wake each subscriber on its own loop.

A subscriber holds a sequence cursor. On wake it reads frames after the cursor from the buffer. A cursor older than the buffer floor is a gap.

`CacheSseStreamBroker.publish` → persist one slot (inline for `memory` and `shm` stores, queued to the writer thread for other schemes) → base `publish`. Live fan-out stays local to the worker. The shared log serves resume and `replay_after_checked`.

Shared log keys under `key_prefix`:

| Key | Value |
| --- | --- |
| `h:{session_id}` | ASCII `"{epoch}:{seq}"`, the last written slot |
| `f:{session_id}:{epoch}:{seq}` | MessagePack `_StoredFrame`, or the one-byte tombstone `b"\x00"` |

`_StoredFrame` is a private `msgspec.Struct(frozen=True, gc=False, array_like=True)` with `id: str`, `event: str`, `data: bytes`, `retry_ms: int | None`, `origin: str`, `origin_seq: int`.

### 2.5 Edge cases

| Case | Behavior |
| --- | --- |
| Payload holds U+2028, U+2029, U+0085, `\x0b`, `\x0c`, `\x1c`–`\x1e` | One `data:` line |
| Payload holds LF, CR, or CRLF | One `data:` line per segment; a trailing break yields a final empty `data: ` line |
| Empty payload | `data:\n\n` |
| 499 retained frames, resume from the first | 498 frames arrive in order |
| Subscriber slower than eviction | Gap signal, never a silent skip |
| Publisher on another loop or thread | Subscriber wakes through `loop.call_soon_threadsafe` |
| Subscriber loop closed | Subscriber is removed on the next publish |
| Store refuses a record (SHM value limit) | Tombstone slot; readers crossing it get the gap signal |
| Two workers append at once | Each `add` claims a distinct slot; neither frame is lost |
| Head key lost or expired | New epoch; old cursors resolve to a gap |
| Writer queue full | Frame still fans out locally; the shared log gets a tombstone |

### 2.6 Alternatives considered

Replacing `MemoryObjectReceiveStream` in `replay_subscription` breaks the `A2AService._follow_frames` annotation that ch04 owns, so the queue helpers stay and `follow` is added beside them. `SyncCacheStore.incr` plus `set` leaves a hole when a writer dies between the two calls, so slots are claimed with `add`. A list or stream command on the Redis driver is not part of the store interface and belongs to ch06. [^cache-store]

## 3. Documentation & OKF Knowledge Plan

[2/2 files documented]

- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` — the two bullets on `SseStreamBroker` and `CacheSseStreamBroker` state the slot layout, the gap signal, and worker-local fan-out (t07).
- `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — the `mcp-sse` source title names per-frame slots (t07).

No page under `docs/` names the broker API.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Findings | Tasks |
| --- | --- | --- |
| C1 | F1, F2 | t01 |
| C2 | F3 | t02, t03 |
| C3 | F3 | t02, t03, t06 |
| C4 | F4 | t04 |
| C5 | F5 | t05 |
| C6 | F6 | t06 |
| C7 | F6 | t07 |
| C8 | all | every task |
| Root R13 | all | every task records a measurement and a public-seam test |

## 5. Implementation Plan

Every task edits `sse.py`, so the tasks run in order.

- [x] [b45d97e1] t01 — Byte framing in `SseFrame.encode` (tasks/t01-byte-framing.md)
- [x] [b45d97e1] t02 — Sequence cursors and the replay gap marker (tasks/t02-replay-cursor-and-gap-marker.md)
- [x] [b45d97e1] t03 — Lossless `follow` and `open_stream` (tasks/t03-lossless-follow-streams.md)
- [x] [a0ec13b2] t04 — Lock and loop-affine wake (tasks/t04-loop-and-thread-safety.md)
- [x] [a0ec13b2] t05 — Worker-unique event ids (tasks/t05-event-id-sequence.md)
- [x] [c1bf5e7c] t06 — Per-frame shared replay slots (tasks/t06-shared-replay-slots.md)
- [x] [c1bf5e7c] t07 — Replay write-behind for I/O stores (tasks/t07-replay-write-behind.md)

### Chapter Recovery Checkpoint

Runs in under 60 seconds.

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/sse.py src/py/vertebra/cache/_sync.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/framework/test_cache_store.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

The `mypy src/py/vertebra/agent` run proves C8 for the call sites owned by ch03 and ch04.

## 6. Current State & Remaining Plan Snapshot

All seven tasks are completed. Byte framing, sequence cursors, and lossless `follow` streams are in `b45d97e1`; the lock and loop-affine wake, worker-unique event ids, and shared replay slots are in `a0ec13b2`; bounded cursor resolution and off-loop replay reads are in `c1bf5e7c`. `open_stream` and ch06 `SseAttachStream` deliver frames published before `close_session` and then stop, while a `follow` subscription stops at once. The free-threaded matrix run applies once `.venv-ft` exists.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 3.
[^root-spec]: [Root spec](../../spec.md), requirement R2 and section 2.2.
[^sse-module]: `src/py/vertebra/agent/core/sse.py` — frame codec, replay buffer, and brokers.
[^cache-store]: `src/py/vertebra/cache/_sync.py::SyncCacheStore` — `get`, `set`, `add`, `delete`, `delete_many`, `has`.
[^guidelines]: [Product and engineering guidelines](../../../../product/product-guidelines.md).
