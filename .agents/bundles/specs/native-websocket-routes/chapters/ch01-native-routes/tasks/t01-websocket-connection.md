---
type: Task
id: "native-websocket-routes:ch01:t01"
chapter_id: ch01-native-routes
title: WebSocket connection object
description: Add the public WebSocket connection class over ASGI receive and send, with accept, typed receive and send, iteration, close, protocol-error close codes, and the request.state keys the seeds read.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/server/_rsgi/_websocket.py
  - src/py/vertebra/framework/_exceptions.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/_vertebra.pyi
files:
  - src/py/vertebra/framework/_websocket.py
  - src/py/tests/unit/framework/test_websocket_connection.py
tests:
  - src/py/tests/unit/framework/test_websocket_connection.py
estimated_loc: 235
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 43c1aa8fd
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_websocket_connection.py 12 passed; ruff, mypy clean"
sources:
  - id: rsgi-ws
    resource: repo:src/py/vertebra/server/_rsgi/_websocket.py::RsgiWebSocketProtocol
    title: "Accept, close-before-accept, and send-after-close pattern"
  - id: ws-exceptions
    resource: repo:src/py/vertebra/framework/_exceptions.py::WebSocketException
    title: "Close-code exceptions"
  - id: json
    resource: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders
    title: "JSON encoding with route type encoders"
tags: [websocket, framework, connection]
---

## Objective & Scope Boundary

Create `vertebra.framework._websocket` with `WebSocket` (root `spec.md` section 2.2) and the two state keys (chapter section 2.2). The class wraps one ASGI WebSocket session that the caller already advanced past `websocket.connect`. No routing, DI, or security here. The module follows the RSGI protocol pattern [^rsgi-ws].

## Bounded Read Manifest

- `server/_rsgi/_websocket.py`: `RsgiWebSocketProtocol` accept, close-before-accept, and closed-state handling.
- `framework/_exceptions.py`: `WebSocketException`, `WebSocketDisconnect` [^ws-exceptions].
- `utils/serializers/_json.py`: `encode_json_bytes_with_encoders`, `decode_json` [^json].
- `_vertebra.pyi`: `Request` and `Headers` members behind `headers`, `cookies`, `query_params`.

## Contracts & Edge Cases

- Constructor (keyword-only, internal callers): `WebSocket(scope, receive, send, *, request, path_params, subprotocol_preference=(), connect_token_parameter="connect_token", authorization=None, type_encoders=None)`. The adapter passes `ws_security.connect_token_query_parameter` when the route sets `ws_security`.
- `headers`, `cookies`, `query_params`, `client`, and `path` read from `request`. `cookies` parses every `Cookie` line with `security/_surface.py::_parse_cookies`, the parser HTTP cookie parameters share; the first pair for a name wins and surrounding quotes are removed.
- `subprotocols` reads `scope["subprotocols"]` and drops both connect-token forms: items that start with `wsct.` and items that start with `<connect_token_parameter>.wsct.`.
- `accept(subprotocol=None, headers=())`:
  - With no explicit protocol and a non-empty preference, select the first preferred protocol the client offered, else none.
  - An explicit protocol the client did not offer raises `ValueError`. Neither connect-token form is ever selectable.
  - A second call raises `RuntimeError`.
  - Sends `websocket.accept` with latin-1 header bytes.
- `receive_text`, `receive_bytes`, `receive_json`:
  - `websocket.disconnect` sets `connection_state="closed"` and raises `WebSocketDisconnect(code, reason)`.
  - A kind mismatch raises `WebSocketException(1003, "Unsupported data")`.
  - `receive_json` accepts text or bytes; decode failure raises `WebSocketException(1007, "Invalid JSON")`.
  - Calling before `accept()` raises `RuntimeError`.
- `iter_text`, `iter_bytes`, `iter_json` stop at `WebSocketDisconnect` without raising.
- `send_json` encodes with `encode_json_bytes_with_encoders(data, type_encoders)` and sends text.
- `send_*` after close raises `WebSocketDisconnect` with the recorded code, or `1006` when the client left.
- Receive and send calls share one `_ensure_open` check: before `accept()` it raises `RuntimeError`; after close it raises `WebSocketDisconnect` with the recorded close code.
- `close(code, reason)` sends `websocket.close` before or after accept, truncates the reason to 123 UTF-8 bytes with `_truncate_close_reason` (the adapter's denial close uses the same helper), and is a no-op the second time.
- Backpressure comes from the caller's bounded `send`; the class adds no buffer.

## Test Matrix

Drive the class with queue-backed `receive`/`send` and a `Request.from_parts` handshake request.

| Test | Asserts |
| --- | --- |
| `test_accept_selects_first_preferred_offered_protocol` | Sent `subprotocol`, `accepted_subprotocol` |
| `test_accept_rejects_unoffered_and_token_protocols` | `ValueError` for unoffered items and both token forms; `RuntimeError` on second accept |
| `test_subprotocols_hide_connect_token_items` | Parametrized: `wsct.x.y` and `connect_token.wsct.x.y` absent; a custom parameter name is honoured |
| `test_receive_kinds_and_mismatch_codes` | Text, bytes, JSON; mismatch `1003`; bad JSON `1007` |
| `test_disconnect_raises_and_iterators_stop` | `WebSocketDisconnect.code`; `iter_json` ends |
| `test_send_after_close_raises` | After `close()` and after client disconnect |
| `test_close_before_and_after_accept` | Messages sent; reason truncated; idempotent |
| `test_send_json_uses_type_encoders` | Custom encoder output on the wire |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_websocket.py src/py/tests/unit/framework/test_websocket_connection.py
uv run --no-sync ruff format --check src/py/vertebra/framework/_websocket.py src/py/tests/unit/framework/test_websocket_connection.py
uv run --no-sync mypy src/py/vertebra/framework/_websocket.py
uv run --no-sync pytest src/py/tests/unit/framework/test_websocket_connection.py -q --tb=short
```

## Acceptance Criteria

- Every matrix test passes.
- The class and every public member carry Google-style docstrings.
- Only the two listed files change.

[^rsgi-ws]: repo:src/py/vertebra/server/_rsgi/_websocket.py::RsgiWebSocketProtocol
[^ws-exceptions]: repo:src/py/vertebra/framework/_exceptions.py::WebSocketException
[^json]: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders
