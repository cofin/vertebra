---
type: Task
id: native-hot-paths:ch06:t11
chapter_id: ch06-native-sse-hub
title: A2A streams on the hub
description: Serve A2A message, subscribe, and resubscribe SSE streams through broker attach with per-version topics and per-subscriber JSON-RPC envelopes.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: ["native-hot-paths:ch06:t10"]
read_set:
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/sse_hub.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
files:
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/routes.py
tests:
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 360
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.8 and 2.10
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief, section 5 items 3, 4, and 6
tags: [a2a, sse, agent]
---
# A2A streams on the hub

## Objective & Scope Boundary

A2A SSE responses on native routes attach to hub topics. The service encodes each task event once per protocol version in use and publishes it. Typed-event generators stay for gRPC, the SDK, and extension hosts.

This task edits `agent/a2a/service.py`, which ch04 also edits. It runs after ch04 completes and after t10, and must not run beside any other task that edits that file. Names use the ch01 renames (`v03`, not `legacy`).

## Bounded Read Manifest

- `service.py` — broker resolution in `__init__`, `stream_message`, `subscribe_to_task`, the v0.3 message stream, `_follow_frames`, `stream_resubscribe`, `_publish_event`, `_ends_stream`, `_status_update`, and the task eviction and deletion paths.
- `routes.py` — `_SSE_HEADERS`, the operation table, the v1.0 streaming branch that turns typed events into SSE bytes, the v0.3 `message/stream` branch, and the native mount function.
- `sdk.py` — `_observe_stream`, to confirm it consumes the typed generators.
- ch04 chapter spec — the single-encode stream frame it defines, the msgspec ProtoJSON structs, and its `close_session` fix.

## Contracts & Edge Cases

Broker resolution matches t10: a lazy `stream_broker` property over `resolve_stream_broker(..., namespace="a2a", ...)`, `mark_native_mount()`, and `require_python_streams()`. [^chapter] The native A2A mount marks native. The gRPC binding, the SDK, and ASGI or WSGI wrappers call `enable_typed_streams()`.

Service state:

- `_wire_streams: dict[str, set[str]]` maps a task id to the protocol versions (`"1.0"`, `"0.3"`) with an open wire stream. It is guarded by the service lock ch04 uses for task state.
- Stream id for a version: `f"{task_id}:{version}"`.
- `_typed_streams: bool` is set by `enable_typed_streams()`.

New service method used by SSE routes on both transports:

```python
async def attach_task_stream(
    self,
    task_id: str,
    owner_id: str,
    *,
    version: Literal["1.0", "0.3"],
    snapshot: SseFrame | None,
    cursor: str = "",
    replay: Literal["live", "cursor", "retained"] = "live",
    envelope: tuple[bytes, bytes] | None = None,
    end_on_pause: bool = False,
) -> StreamBody: ...
```

- It calls `open_topic` with `idle_ttl` from `task_ttl_seconds`, adds the version to `_wire_streams`, builds the exceeded frame from the task's current state, and awaits `stream_broker.attach_async(...)` with `prelude=[snapshot]` when a snapshot is given.
- The caller authorizes and loads the task first. `attach_task_stream` does no access check.
- A task already in a terminal state returns a body whose prelude is the snapshot on a stream that is ended at once.

Publishing:

- `_publish_event` encodes the event once per version in `_wire_streams[task_id]` using ch04's wire encoders, then calls `publish(stream_id, frame, terminal=..., pause=...)`.
- `terminal` is true when `_ends_stream(update, stop_on_interrupt=False)` is true. `pause` is true when the event ends a stream only under `stop_on_interrupt=True`.
- It publishes to the typed stream (`task_id`) only when `_typed_streams` is true.
- With no wire stream and no typed stream, `_publish_event` encodes nothing.

Routes:

- v1.0 `SendStreamingMessage` and `SubscribeToTask`, and v0.3 `message/stream` and `tasks/resubscribe`, call `attach_task_stream` and return `(200, _SSE_HEADERS, body)`.
- JSON-RPC bindings pass `envelope=(b'{"jsonrpc":"2.0","id":<id>,"result":', b"}")` with the id encoded through `vertebra.utils.serializers`. The HTTP+JSON binding passes no envelope.
- Message streams pass `end_on_pause=True`; subscribe streams pass `False`.
- v0.3 resubscribe passes `replay="cursor"` with `lastEventId`, or `"retained"` when it is empty.
- The snapshot frame is the task view the typed path yields first, encoded for the version.

Cleanup:

- Task deletion and TTL eviction call `close_session` for each version stream and remove the `_wire_streams` entry. This closes research item 6 for hub topics. [^research]
- `_follow_frames` and the typed generators remain for typed consumers, as ch04 leaves them.

Edge cases:

| Case | Behavior |
| --- | --- |
| Cursor outside the replay window | Exceeded frame carrying `taskId` and the state read at attach, then a closed stream |
| Second version attaches mid-task | Its topic starts at the snapshot; earlier events are not replayed |
| Task reaches `input-required` | Message streams end; subscribe streams continue |
| Executor fails before the first event | The failure status event is published with `terminal=True` |
| Reservation already settled at attach | Snapshot, then a closed stream |
| Owner mismatch | Rejected by the service before attach, as today |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`, no `legacy` or `compat` names.

## Test Matrix

`test_a2a_lifecycle.py` (Python transport through the service):

- `attach_task_stream` yields the snapshot, then status and artifact events, and ends at a terminal state.
- A message stream ends at `input-required`; a subscribe stream on the same task does not.
- Resubscribe with a cursor yields only later events; a cursor outside the window yields the exceeded frame.
- With no stream attached and typed streams off, `_publish_event` performs no encode (assert with a counting encoder).
- Task eviction closes each version stream.

`test_a2a_http_bindings.py`:

- JSON-RPC `message/stream` frames carry the request id in the envelope and the same `result` bytes as the HTTP+JSON binding.
- v1.0 and v0.3 streams on one task each receive their own encoding.
- Under a native mount with `hub_transport_ready` patched true, each streaming route returns a `TopicSubscription` with the expected topic, prelude, envelope, and `end_on_pause`.
- Under an ASGI wrapper the same routes return a byte iterator.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_http_bindings.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_sdk.py -q
uv run --no-sync ruff check src/py/vertebra/agent/a2a
uv run --no-sync mypy src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/routes.py
```

## Acceptance Criteria

- Every test in the matrix passes and the listed existing suites pass.
- On the hub transport an SSE subscriber costs no Python work per event.
- Before/after: a short script publishes 1,000 status events to one task with 1 and with 50 SSE subscribers, on the Python broker and on the hub broker with a no-op stream sink. Record µs per event for the four cases. The research brief measured 33.8 µs per event for the current path. [^research]
- Public-seam behavior on a real server is asserted in t13.

## Notes & Discoveries

Done except 0.3 `tasks/resubscribe`, which stays on the Python stream. The service API is `open_wire_stream(task_id, owner_id, version)`, `attach_wire_stream(stream_id, owner_id, ...)`, `close_wire_stream(stream_id)`, `set_wire_encoder(version, encode)`, and `stream_message_hub` for 0.3 `message/stream`; it replaces the `attach_task_stream` contract above. `_publish_event` encodes each event once per open version and calls `HubStreamBroker.publish_event` (0.3 with hub-assigned ids, v1.0 without), which builds the frame and wakes readers in one call (ch04's request); terminal and pause marks follow `_ends_stream`. Task eviction closes every hub stream of the task. A settled reservation, a direct message reply, or a finished task keeps the Python stream.

Tests in `test_a2a_lifecycle.py`: message stream on the hub publishes id-assigning frames ending with a terminal op and opens the topic with the caller's owner; resubscribe returns a cursor marker, input-required is a pause publish, eviction closes the topic; no hub frame without a wire stream.

Measurements: `publish_event` 2.50 µs (200 B) per wire version on the publishing thread (t08), against ch04's 4.98 µs baseline for publish plus one reader decode.

Verification: `test_a2a_lifecycle.py test_a2a_http_bindings.py test_a2a_protocol.py test_a2a_sdk.py` 132 passed (overlay run); ruff and mypy clean on `agent/a2a`.

v1.0 `SendStreamingMessage` and `SubscribeToTask` run on the hub. `A2AHttpHandler._respond` sets a `HubWireRequest` in the `_HUB_WIRE` context variable; the service opens a fresh hub topic `a2a:{task_id}:{version}:{nonce}` after every validation (owner, not-found, terminal state) and before the task's next publish (`_begin_message(on_task=...)`), so an eager task factory cannot publish an event the stream misses. The route takes the typed stream's buffered snapshot (`A2AEventStream.first_event`) as prelude, closes the typed stream, and attaches with retained replay (`resume_seq=1` for sends, skipping the initial status event as the Python path does), the JSON-RPC envelope per subscriber, and `end_on_pause` for sends. Any exception after a topic is opened closes it (`close_wire_stream`), and every stream closes on detach. 0.3 `message/stream` uses the same per-stream topics; 0.3 `tasks/resubscribe` with history stays on the Python stream because a fresh topic has none. Tests: `test_v1_streams_attach_to_the_hub_with_snapshot_prelude_and_rpc_envelope`, `test_v1_hub_streams_never_leak_topics_on_errors` (a subscribe to a finished task opens nothing; a failed attach closes its topic). `_publish_event` still runs the Python path beside the hub publish because gRPC, the SDK, and 0.3 resubscribe read it.

The live A2A hang reported by ch12 was not in the hub: `PushNotificationDispatcher.enqueue` created its drain task while holding its delivery lock, and under the server's eager task factory the drain ran inline and re-acquired the same lock. The task is now created after the lock is released (`test_send_message_completes_under_an_eager_task_factory`; live `test_a2a_jsonrpc_send_message_replies_on_live_server`). After the fix ch12's live suite passes (24) and `python -m tools.benchmarks.a2a_grpc` reports ingress SendMessage p50 456 µs / p99 827 µs and 47.4 µs per stream event, grpcio 628 / 1,199 µs and 61.0 µs (load average 4.6).

[^chapter]: [Chapter spec](../spec.md), sections 2.8 and 2.10.
[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 5.
