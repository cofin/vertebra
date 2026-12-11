---
type: Task
id: "native-websocket-routes:ch02:t06"
chapter_id: ch02-ingress-test-mode
title: Ingress connection driver
description: Add IngressRealtimeHarness setup and the per-connection IngressRealtimeApp ASGI callable that admits upgrades, sends the open operation, accepts, forwards frames, and maps replies and client messages to ingress close codes.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch02:t04"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - src/rs/vertebra-http/src/realtime.rs
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/testing/_ingress_ops.py
  - src/py/vertebra/testing/_ingress_admission.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
files:
  - src/py/vertebra/testing/_ingress.py
  - src/py/tests/unit/testing/test_ingress_connection.py
tests:
  - src/py/tests/unit/testing/test_ingress_connection.py
estimated_loc: 230
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 4dc45635e62c4f3ae0dc4ae42169f32b40c18d49
last_verified_at: 2026-12-11T17:16:53Z
last_verified_commit: ef917a9bb4007ebe356f807e9340d6ca8797c9b6
verification_evidence: "pytest test_ingress_connection.py test_ingress_admission.py: 43 passed; ruff, mypy, pyright clean"
sources:
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "accept_open, run_realtime_connection, close-code constants"
  - id: realtime-worker
    resource: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
    title: "handle, RealtimeRequest, collect_realtime_mounts, ingress_eligible_mounts"
tags: [testing, live-state, realtime, ingress]
---

## Objective & Scope Boundary

Drive one ingress socket end to end against the real worker half [^realtime-worker]. Fan-out, recheck, expiry while open, lag, and shutdown are t07. The session machinery stays in `AsyncWebSocketTestSession`; `IngressRealtimeApp` is another ASGI target.

## Bounded Read Manifest

- `realtime.rs`: `accept_open`, `run_realtime_connection` frame and close handling, close-code constants [^realtime-ingress].
- `_realtime.py`: `RealtimeConnections.__init__` and `handle`, `RealtimeRequest`, `collect_realtime_mounts`, `ingress_eligible_mounts`.
- `_ingress_ops.py`, `_ingress_admission.py` (t03, t04).
- `test_realtime_dispatch.py`: mount and authentication helpers to copy.

## Symbol & Signature Contracts

```python
class IngressRealtimeHarness:
    def __init__(self, app: Vertebra) -> None: ...
    def open(self) -> None: ...
    def match(self, path: str) -> "IngressRealtimeApp | None": ...
    def put_grant(self, digest: bytes, mount: str, audience: str, origin: str, topic: str,
                  session: bytes, expires_at_ms: int, session_expires_at_ms: int) -> bool: ...

class IngressRealtimeApp:
    async def __call__(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None: ...
```

- `open()` collects ingress-eligible mounts, binds the harness as each mount's sink, builds `IngressMountConfig` from `ingress_config(prefix)`, an `IngressGrantTable` sized to the summed `max_pending`, and one `RealtimeConnections(mounts, clock=<first mount's clock>)`.
- `put_grant` delegates to the table; the harness is the bound `IngressSink`.

`IngressRealtimeApp.__call__`:

1. Read `websocket.connect`. Without the `websocket.http.response` extension, raise `ValueError("ingress realtime transport denies with HTTP status; pass extensions=None")`.
2. Run `admit_upgrade(..., secure=scope["scheme"] == "wss", bind_is_loopback=True)`. A status rejects with that status and `cache-control: no-store`.
3. Send the open op through `RealtimeConnections.handle`. 401/403 reject with that status. A session already expired sends close op `1008` and rejects 401. Other failures send close op `1008` and reject 502.
4. Accept with the selected protocol and send the open reply's send records in order.
5. Loop: a binary frame sends a frame op; 200 delivers send records, 400 closes `1007`, 410 closes `1012`, other statuses close `1011`. A text frame closes `1003`. A client close sends a close op with its code.
6. Every server-side close also sends the matching close op to Python.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Valid ticket and origin | Accepted with `vertebra.livestate.v1` |
| Text frame | close `1003` |
| Malformed binary frame | close `1007` |
| Disallowed origin | `WebSocketDenialError(403)` |
| Unknown ticket | `WebSocketDenialError(401)` |
| Session expired at open | close op `1008` seen by Python; `WebSocketDenialError(401)` |
| `extensions={}` with `raise_server_exceptions=True` | `ValueError`, covered by `test_ingress_socket_without_http_response_extension` (t08) |

## Public-Seam Test Blueprint

Drive `IngressRealtimeApp` through `AsyncWebSocketTestSession`, with a real `LiveStateTicketMount`, `allow_insecure_loopback=True`, and an injected clock.

| Test | Asserts |
| --- | --- |
| `test_ticket_open_and_sync_roundtrip` | `SYNC_REQUEST` returns `SYNC_RESPONSE` |
| `test_text_frame_closes_1003` | Close code |
| `test_malformed_frame_closes_1007` | Close code |
| `test_open_denials_map_401_and_403` | Denial statuses and `cache-control: no-store` |
| `test_expired_session_at_open_sends_close_op` | Python sees close op `1008`; denial 401 |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_ingress.py src/py/tests/unit/testing/test_ingress_connection.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_ingress.py src/py/tests/unit/testing/test_ingress_connection.py
uv run --no-sync mypy src/py/vertebra/testing/_ingress.py
uv run --no-sync pytest src/py/tests/unit/testing/test_ingress_connection.py src/py/tests/unit/testing/test_ingress_admission.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass with no wall-clock sleeps.
- The harness calls `RealtimeConnections.handle` and never `open_socket` or `socket_frame`.

## Notes & Discoveries

`test_unusable_frames_close_the_socket` covers the text (`1003`) and malformed (`1007`) rows as one parametrized test. The expired-at-open case uses socket credentials with a session that ends inside the open's millisecond; on the ticket path the grant expires no later than the session, so the grant table refuses it first. t06 and t07 share one commit because both build `_ingress.py`.

[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^realtime-worker]: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
