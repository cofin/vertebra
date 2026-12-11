---
type: Task
id: "native-websocket-routes:ch02:t02"
chapter_id: ch02-ingress-test-mode
title: LiveState ingress sink seam
description: Route LiveStateTicketMount ingress grants and room publications through an IngressSink protocol whose default calls the native functions, and add _detach_ingress so a test harness can attach and release mounts.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/server/_realtime.py
files:
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/tests/unit/framework/test_realtime_auth.py
tests:
  - src/py/tests/unit/framework/test_realtime_auth.py
estimated_loc: 120
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: be638aa6c1a93e848f666ae8da93c840d819e5b7
last_verified_at: 2026-12-11T17:16:53Z
last_verified_commit: ef917a9bb4007ebe356f807e9340d6ca8797c9b6
verification_evidence: "pytest test_realtime_auth.py test_realtime_dispatch.py test_realtime_grants.py: 57 passed; ruff, mypy, pyright clean"
sources:
  - id: live-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: "attach_ingress, publish, _put_ingress_grant, _room_topic"
tags: [live-state, realtime, testing]
---

## Objective & Scope Boundary

Add the seam the harness needs [^live-mount]. Production behaviour stays identical.

## Bounded Read Manifest

- `realtime_auth.py`: `__init__`, `attach_ingress`, `publish`, `_put_ingress_grant`, `_room_topic`, and the imports of `realtime_grant_put` and `pubsub_publish`.
- `_realtime.py`: `RealtimeConnections.__init__`.

## Contracts & Edge Cases

- An `IngressSink` protocol, checked statically:
  - `put_grant(digest, mount, audience, origin, topic, session, expires_at_ms, session_expires_at_ms) -> bool`
  - `publish(topic: str, payload: bytes) -> None`
- `_ServerIngressSink` calls `realtime_grant_put` and `pubsub_publish`; it is the default.
- `_bind_ingress_sink(sink: IngressSink | None)`: `None` restores the server sink.
- `_detach_ingress()`: clears the ingress prefix so tickets go back to `store` and a later `attach_ingress` succeeds.
- `_put_ingress_grant` keeps `RuntimeError` -> `False` and `ValueError` -> log once -> `False`.
- `publish` calls `sink.publish(self._room_topic(channel), payload)`. Code that calls `pubsub_publish` directly bypasses the sink.

## Test Matrix

Add these tests to the existing `test_realtime_auth.py`, reusing its app and ticket fixtures.

| Test | Asserts |
| --- | --- |
| `test_ticket_grant_goes_to_bound_sink` | Digest, prefix, audience, origin, topic, msgpack session |
| `test_publish_goes_to_bound_sink_topic` | Room topic and payload |
| `test_unbinding_restores_server_sink` | Server sink after `_bind_ingress_sink(None)` |
| `test_detach_ingress_returns_tickets_to_store` | Ticket POST stores in `MemoryRealtimeTicketStore` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/realtime_auth.py src/py/tests/unit/framework/test_realtime_auth.py
uv run --no-sync ruff format --check src/py/vertebra/framework/realtime_auth.py src/py/tests/unit/framework/test_realtime_auth.py
uv run --no-sync mypy src/py/vertebra/framework/realtime_auth.py
uv run --no-sync pytest src/py/tests/unit/framework/test_realtime_auth.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/server/test_realtime_grants.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass; realtime dispatch and grant tests pass unchanged.

[^live-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
