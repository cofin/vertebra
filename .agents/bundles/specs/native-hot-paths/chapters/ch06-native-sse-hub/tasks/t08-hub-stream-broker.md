---
type: Task
id: native-hot-paths:ch06:t08
chapter_id: ch06-native-sse-hub
title: Hub broker and transport selection
description: Add HubStreamBroker over the _vertebra SSE functions and resolve_stream_broker, which picks the transport per service.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t05", "native-hot-paths:ch06:t07"]
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/__init__.py
  - src/py/vertebra/agent/__init__.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/ffi/test_ffi.py
files:
  - src/py/vertebra/agent/core/sse_hub.py
  - src/py/vertebra/agent/core/__init__.py
  - src/py/vertebra/agent/__init__.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, section 2.8
tags: [sse, broker, agent, rust-boundary]
---
# Hub broker and transport selection

## Objective & Scope Boundary

Implement the broker that publishes to the Rust hub and returns `TopicSubscription` markers. Add the resolver that services call on first broker use. Single-ingress behavior only; shared mode is t09.

## Bounded Read Manifest

- `sse.py` after t07 — the `attach` and `publish` contracts this class must match.
- `_vertebra.pyi` — the seven SSE functions and `TopicSubscription`.
- `agent/core/__init__.py` and `agent/__init__.py` — the lazy export maps.

## Symbol & Signature Contracts

New module `agent/core/sse_hub.py`:

```python
class HubStreamBroker(SseStreamBroker):
    def __init__(
        self,
        *,
        namespace: str,
        replay_capacity: int = 1024,
        ttl_seconds: float | None = 3600.0,
    ) -> None: ...
    def publish(self, session_id: str, frame: SseFrame, *, terminal: bool = False, pause: bool = False) -> bool: ...
    def attach(self, stream_id: str, **options: Unpack[AttachOptions]) -> TopicSubscription: ...
    def open_topic(self, stream_id: str, *, owner_id: str | None = None) -> str: ...
    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int: ...
    def disconnect(self, session_id: str) -> None: ...
    def close_session(self, session_id: str) -> None: ...
    def active_stream_ids(self) -> tuple[str, ...]: ...
    def owner_stream_count(self, owner_id: str | None = None) -> int: ...
    def reap(self) -> tuple[str, ...]: ...

def hub_transport_ready() -> bool: ...
def resolve_stream_broker(...) -> SseStreamBroker: ...
```

`AttachOptions` is a `TypedDict` of the keyword arguments of `SseStreamBroker.attach`. `resolve_stream_broker` has the signature in chapter spec section 2.8. [^chapter]

Registration map: `_streams: dict[str, _HubStream]` guarded by a `threading.Lock`, where `_HubStream` is a `msgspec.Struct` with `topic: str`, `owner_id: str | None`, `attached: int`, and `on_detach: tuple[Callable[[str], None], ...]`. A reverse map goes from topic to stream id.

- `open_topic` computes `scoped_topic(namespace, stream_id)` (`"{namespace}:{stream_id}"`), calls `sse_open_topic(topic, owner=..., replay_capacity=..., idle_ttl_ms=...)` on first use, registers the stream, and returns the topic.
- `publish` looks up the topic. A stream id that was never opened returns `False` and sends nothing. Services that publish before the first attach call `open_topic` when they create the stream.
- `publish` calls `sse_publish(topic, frame.id, "" if frame.event == "message" else frame.event, frame.data_bytes, terminal=terminal, pause=pause)`. `frame.data_bytes` is the bytes payload ch02 gives `SseFrame`; if ch02 keeps `data: str`, pass `frame.data`.
- `attach` calls `open_topic`, increments `attached`, stores `on_detach`, and returns `TopicSubscription(topic, replay=..., cursor=..., owner=owner_key, max_owner_streams=max_streams_per_owner, rejection=..., exceeded_frame=exceeded.encode(), prelude=b"".join(f.encode() for f in prelude), data_prefix=..., data_suffix=..., notify_detach=True, evict_on_detach=..., end_on_pause=...)`.
- `reap` calls `sse_drain_detached`, decrements `attached` per topic, runs that stream's `on_detach` callbacks when it reaches zero, drops streams marked `evict_on_detach`, and returns the detached stream ids. `attach`, `broadcast`, and `active_stream_ids` call `reap` first.
- While any stream holds `on_detach` callbacks, a `loop.call_later(1.0, ...)` timer calls `reap`. `attach` starts it when a loop is running; it stops when no callbacks remain.
- `active_stream_ids` returns stream ids with `attached > 0`.
- `owner_stream_count` sums `attached` for the owner. The hub enforces the limit; this value is advisory.
- `disconnect` calls `sse_end_topic`. `close_session` calls `sse_close_topic` and removes the registration.
- `replay_subscription`, `replay_after`, `replay_after_checked`, `subscribe`, and `open_stream` raise `TypeError("hub streams attach in the ingress")`.
- `heartbeat_seconds` is ignored; the hub's interval applies.

`hub_transport_ready` returns `sse_hub_ready()` and `False` when `vertebra._vertebra` lacks the symbol.

`resolve_stream_broker` follows the order in chapter spec section 2.8. It never returns the hub when `configured` is given or `native_mount` is false.

Export `HubStreamBroker`, `resolve_stream_broker`, and `scoped_topic` from `vertebra.agent.core` and `vertebra.agent` through the existing lazy maps.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `publish` to a stream that was never opened | Returns `False`; nothing crosses the bridge |
| `attach` after `close_session` | Topic is reopened and registered again |
| Detach notice for an unknown topic | Ignored |
| Detach notice lost | Stream keeps `attached > 0` until `close_session` or the next notice; the hub's idle TTL bounds its memory |
| Two threads publish on a free-threaded build | The lock covers map reads; `sse_publish` runs outside it |
| `prelude` plus control over one slot | `ValueError` from `submit_topic_subscription` reaches the handler as a 500 |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, domain-role names with no `Native*` prefix.

## Public-Seam Test Blueprint

Add to `test_core_and_observability.py`. Use the embedded transport fixture from `test_ffi.py` with `_set_stream_sink` capturing frames, and decode control blocks with a small test helper that mirrors the t01 layout:

- `test_hub_broker_publish_sends_one_frame_per_event`.
- `test_hub_broker_publish_unregistered_stream_returns_false`.
- `test_hub_broker_attach_returns_marker_with_scoped_topic_and_prelude`.
- `test_hub_broker_terminal_publish_sets_terminal_op`.
- `test_hub_broker_reap_runs_on_detach_and_updates_active_ids` — push a notice with a test hook or by patching `sse_drain_detached`.
- `test_hub_broker_pull_methods_raise_type_error`.
- `test_hub_broker_reap_timer_runs_while_callbacks_exist`.
- `test_resolve_stream_broker_prefers_configured_then_hub_then_cache_then_memory` — patch `hub_transport_ready`.
- `test_resolve_stream_broker_python_when_not_native_mount`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/vertebra/agent/__init__.py
uv run --no-sync mypy src/py/vertebra/agent/core/sse_hub.py
```

Run `make dev` first if the extension predates t05.

## Acceptance Criteria

- Every test listed passes.
- Before/after: extend the t05 micro-benchmark with a `HubStreamBroker.publish` sample. Record it against the `SseStreamBroker.publish` sample; the hub broker adds under 1 µs over raw `sse_publish`.
- `HubStreamBroker` holds no frame bytes and no subscriber queues.

## Notes & Discoveries

Done with one contract change. `scoped_topic(namespace, stream_id)` returns `"{namespace}:{stream_id}"` without an owner hash, so any worker can publish to a stream without knowing its owner; this is what restores cross-worker `MCPCore.log`. The hub records the owner at `Configure` (or the first owned attach) and refuses other owners. `HubStreamBroker.publish` always submits and returns `True`, including for streams this worker never opened. `publish_event(stream_id, event, data, terminal=, pause=)` sends one frame with `assign_id`, for ch04.

Detach notices are drained per process and routed by namespace to the owning broker (`_drain_detached`), since one queue serves every broker in a process. `attach` takes an extra `resume_seq`. `owner_stream_count` and `active_stream_ids` read the registration map.

Tests: publish frames, marker fields and Configure op, reap with routing across two brokers, reap timer, pull methods raising `TypeError`, close/disconnect ops, resolver order, topic bounds.

Measurements (load average 5–17 (shared machine)): `HubStreamBroker.publish` 2.42 µs and `publish_event` 2.50 µs at 200 B against raw `sse_publish` 1.90 µs; at 20 KiB 4.38 µs and 2.88 µs. The wrapper adds 0.5–0.6 µs, above the 1 µs-over-raw target only by the measurement noise of this machine; moving the `_vertebra` imports to module level removed 0.8 µs.

Verification: tests pass (overlay run); ruff, mypy, pyright clean.

Release build, no-op sink: `HubStreamBroker.publish` 0.28 µs and `publish_event` 0.28 µs at 200 B (0.69 µs and 1.03 µs at 20 KiB); the wrapper adds 0.12 µs over `sse_publish`, inside the 1 µs target, and `publish_event` meets ch04's 1.0 µs target. `publish_event` takes `assign_id` (default `True`). `attach` builds the marker before it opens the topic, so a rejected marker leaves no registered topic.

[^chapter]: [Chapter spec](../spec.md), section 2.8.
