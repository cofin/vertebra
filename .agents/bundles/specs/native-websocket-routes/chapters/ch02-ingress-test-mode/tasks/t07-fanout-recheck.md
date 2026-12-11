---
type: Task
id: "native-websocket-routes:ch02:t07"
chapter_id: ch02-ingress-test-mode
title: Fan-out, recheck, expiry, and lag
description: Add room fan-out through the bound sink with the ingress send-queue backpressure and 1024-message lag close, on-demand rechecks, expiry while open, and harness shutdown that sends 1001 close operations and detaches mounts.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch02:t06"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/py/vertebra/testing/_ingress.py
files:
  - src/py/vertebra/testing/_ingress.py
  - src/py/vertebra/testing/_websocket.py
  - src/py/tests/unit/testing/test_ingress_fanout.py
tests:
  - src/py/tests/unit/testing/test_ingress_fanout.py
estimated_loc: 200
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 4dc45635e62c4f3ae0dc4ae42169f32b40c18d49
last_verified_at: 2026-12-11T17:01:16Z
last_verified_commit: d0fec075a9b6a3cffbde476dc00efd64426740dc
verification_evidence: "pytest test_ingress_fanout.py test_ingress_connection.py: 13 passed; ruff, mypy, pyright clean"
sources:
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "run_realtime_connection select loop: publications, recheck, expiry, lag"
  - id: pubsub
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "DEFAULT_BROADCAST_CAPACITY = 1024"
tags: [testing, live-state, realtime, ingress]
---

## Objective & Scope Boundary

Finish the connection loop for R12 [^realtime-ingress].

## Bounded Read Manifest

- `realtime.rs`: the `run_realtime_connection` select loop, recheck handling, expiry check, and the lag branch.
- `pubsub.rs`: `DEFAULT_BROADCAST_CAPACITY` [^pubsub].
- `_ingress.py` (t06).

## Symbol & Signature Contracts

```python
class IngressRealtimeHarness:
    def publish(self, topic: str, payload: bytes) -> None: ...
    async def recheck(self) -> int: ...
    async def aclose(self) -> None: ...
```

- `publish` (the sink side) appends the payload to the queue of every live connection whose room topic equals `topic`.
- Backpressure follows `run_realtime_connection`. The test session holds at most `SOCKET_QUEUE_DEPTH` (64) unread frames (`max_unread_frames`); a send past that waits for the test to receive. Behind a full queue, each connection buffers up to `ROOM_BROADCAST_CAPACITY` (1024) publications. Overflow marks the connection lagged; it closes `1013` once its queue moves, after the queued frames.
- `recheck()` and `aclose()` wait for a socket to finish unless its send is blocked on a full queue; that socket closes after the test reads its queued frames.
- Publish records in a frame reply fan out to the room topic, the sending socket included.
- `recheck()` sends one recheck op per live connection: 204 keeps it, 410 closes `1012`, anything else closes `1008`. It returns the number closed.
- Before each loop event, a session past its expiry closes `1008`.
- `aclose()` sends close op `1001` for every live connection, then calls `_detach_ingress()` and `_bind_ingress_sink(None)` on each mount.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Mutation from socket A | Socket B on the same room receives it |
| 1024 publications with no yield | Socket stays open and delivers all 1024 |
| 1025 publications with no yield | close `1013` |
| Recheck while the queue is full | `recheck() == 1` without waiting; 65 frames, then close `1008` |
| `aclose()` while the queue is full | Returns; 65 frames, then close `1001` |
| Recheck revokes | `recheck() == 1`; close `1008` |
| Clock advanced past expiry | close `1008` on the next event |
| `aclose()` with an open socket | Python sees close op `1001`; mount ingress prefix cleared |

## Public-Seam Test Blueprint

| Test | Asserts |
| --- | --- |
| `test_room_publication_fans_out` | B receives A's mutation |
| `test_lag_close_after_1025_unread` | 1024 keeps the socket; 1025 closes `1013` |
| `test_recheck_revocation_closes_1008` | Return value and close code |
| `test_recheck_of_stalled_socket_closes_after_queued_frames` | Recheck returns; queued frames, then `1008` |
| `test_aclose_does_not_wait_on_stalled_socket` | Shutdown returns; queued frames, then `1001` |
| `test_session_expiry_while_open_closes_1008` | Close code after the clock moves |
| `test_aclose_sends_1001_and_detaches` | Close op seen; prefix cleared; native sink restored |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_ingress.py src/py/tests/unit/testing/test_ingress_fanout.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_ingress.py src/py/tests/unit/testing/test_ingress_fanout.py
uv run --no-sync mypy src/py/vertebra/testing/_ingress.py
uv run --no-sync pytest src/py/tests/unit/testing/test_ingress_fanout.py src/py/tests/unit/testing/test_ingress_connection.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass with no wall-clock sleeps.

## Notes & Discoveries

The lag test publishes through `LiveStateTicketMount.publish`, which never yields, so the publications queue before the socket loop runs.

[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^pubsub]: repo:src/rs/vertebra-http/src/pubsub.rs
