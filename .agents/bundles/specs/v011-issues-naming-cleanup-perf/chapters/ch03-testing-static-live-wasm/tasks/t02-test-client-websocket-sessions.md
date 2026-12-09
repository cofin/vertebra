---
type: Task
id: "ch03-testing-static-live-wasm:t02"
chapter_id: ch03-testing-static-live-wasm
title: "Sync and async WebSocket test sessions and denial handling in test clients"
description: "Add websocket_connect, SyncWebSocketTestSession, AsyncWebSocketTestSession, and WebSocketDenialError to SyncTestClient, AsyncTestClient, and vertebra.testing exports."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch03-testing-static-live-wasm:t01"
read_set:
  - "src/py/vertebra/testing/_mounts.py:1-220"
  - "src/py/vertebra/testing/_client.py:243-342"
  - "src/py/vertebra/testing/_client.py:1183-1290"
  - "src/py/vertebra/testing/_client.py:1438-1500"
  - "src/py/vertebra/testing/__init__.py:1-39"
  - "src/py/vertebra/testing/_response.py:21-95"
  - "src/py/vertebra/server/_asgi/_websocket.py:28-188"
  - "src/py/vertebra/framework/_exceptions.py:228-261"
  - "src/py/vertebra/framework/realtime_auth.py:540-636"
  - "src/py/vertebra/framework/realtime_auth.py:883-908"
files:
  - src/py/vertebra/testing/_websocket.py
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/__init__.py
tests:
  - src/py/tests/unit/testing/test_client.py
estimated_loc: 245
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-client
    resource: src/py/vertebra/testing/_client.py
    title: "SyncTestClient and AsyncTestClient"
  - id: src-testing-init
    resource: src/py/vertebra/testing/__init__.py
    title: "Public exports for vertebra.testing"
  - id: src-asgi-ws
    resource: src/py/vertebra/server/_asgi/_websocket.py
    title: "ASGI WebSocket handshake and session protocol"
  - id: src-exceptions
    resource: src/py/vertebra/framework/_exceptions.py
    title: "WebSocketException and WebSocketDisconnect"
  - id: src-realtime-auth
    resource: src/py/vertebra/framework/realtime_auth.py
    title: "LiveStateTicketMount WebSocket upgrade and close codes"
tags:
  - testing
  - websocket
  - asgi
  - security
completed_at: 2026-12-09T22:35:46Z
blocked_reason: null
---

# Task t02 — Sync and Async WebSocket Test Sessions and Denial Handling

## Objective & Scope Boundary

Add `websocket_connect(...)` context managers to `SyncTestClient` and `AsyncTestClient` [^src-client] backed by `SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, and `WebSocketDenialError` in `src/py/vertebra/testing/_websocket.py`, and export them from `vertebra.testing` [^src-testing-init]. Support full-duplex text, bytes, and JSON messaging, subprotocol negotiation, cookie forwarding, pre-upgrade HTTP denials (`websocket.http.response.*`), and close-code preservation (`4401`, `4403`, `1013`).

Out of scope for this task: server ingress Rust WebSocket framing and `LiveStateRoom` per-viewer projection (`t07`/`t08`).

## Bounded Read Manifest

- `src/py/vertebra/testing/_mounts.py:1-220` — `CompiledTestMount`, `resolve_test_mount`, `parse_server_tuple`.
- `src/py/vertebra/testing/_client.py:243-342` — `_resolve_url`, `_merge_headers`, `_build_test_response`.
- `src/py/vertebra/testing/_client.py:1183-1290` — `SyncTestClient` runner management and lifecycle.
- `src/py/vertebra/testing/_client.py:1438-1500` — `AsyncTestClient` async lifecycle.
- `src/py/vertebra/testing/__init__.py:1-39` — public `vertebra.testing` export tuple.
- `src/py/vertebra/testing/_response.py:21-95` — `ResponseHeaders`, `TestResponse`, `apply_set_cookies`.
- `src/py/vertebra/server/_asgi/_websocket.py:28-188` — ASGI WebSocket handshake events [^src-asgi-ws].
- `src/py/vertebra/framework/_exceptions.py:228-261` — `WebSocketDisconnect` base exception [^src-exceptions].
- `src/py/vertebra/framework/realtime_auth.py:540-636` — `LiveStateTicketMount._websocket` upgrade path [^src-realtime-auth].
- `src/py/vertebra/framework/realtime_auth.py:883-908` — `_status_to_close_code` and `_deny` extension check.

## Symbol & Signature Contracts

### New module `src/py/vertebra/testing/_websocket.py`

1. `class WebSocketDenialError(WebSocketDisconnect)`:
   - `__init__(self, status_code: int, *, headers: Sequence[tuple[str, str]] = (), body: bytes = b"", code: int = 1008, reason: str = "") -> None`
   - Attributes: `status_code: int`, `response: TestResponse` (built from `status_code`, `headers`, `body`), `headers: Mapping[str, str]`, `body: bytes`, inherited `code: int`, `reason: str`.
2. `class AsyncWebSocketTestSession`:
   - `__test__: ClassVar[bool] = False`
   - Properties:
     - `accepted_subprotocol: str | None`
     - `accepted_headers: Mapping[str, str]`
     - `close_code: int | None`
     - `close_reason: str | None`
     - `closed: bool`
   - Methods:
     - `async def send_text(self, data: str) -> None`
     - `async def send_bytes(self, data: bytes) -> None`
     - `async def send_json(self, data: Any) -> None` (encodes via `encode_json` and sends text frame)
     - `async def receive_text(self, *, timeout: float | None = 5.0) -> str`
     - `async def receive_bytes(self, *, timeout: float | None = 5.0) -> bytes`
     - `async def receive_json(self, *, timeout: float | None = 5.0) -> Any` (receives text or bytes and decodes via `decode_json`)
     - `async def close(self, code: int = 1000, reason: str = "") -> None`
   - Drives an in-process ASGI 3.0 WebSocket task with `incoming: asyncio.Queue[dict[str, Any]]` and `outgoing: asyncio.Queue[dict[str, Any]]`.
   - Builds the ASGI scope with standard WebSocket keys:
     - `"type": "websocket"`, `"asgi": {"version": "3.0", "spec_version": "2.3"}`, `"http_version": "1.1"`, and `"scheme"` (`"wss"` for `https`/`wss`, else `"ws"`).
     - `"path": stripped_path`, `"raw_path": stripped_path.encode("latin-1")`, `"query_string": raw_query.encode("latin-1")`, and `"root_path": full_root_path`.
     - `"headers"` as lowercased latin-1 byte pairs, `"server": server_tuple`, `"client": resolved_client`, and `"subprotocols": list(subprotocols)`.
     - `"state": lifespan_state.copy()` and `"extensions": dict(extensions)` defaulting to `{"websocket.http.response": {}}`.
   - Handshake handling:
     - `websocket.accept`: resolve handshake as accepted, capture `accepted_subprotocol` and `accepted_headers`, apply `Set-Cookie` headers to client cookie jar.
     - `websocket.http.response.start` + `websocket.http.response.body`: capture status, headers, body, apply `Set-Cookie` headers to client cookie jar, and raise `WebSocketDenialError(status_code=status, headers=..., body=...)`.
     - Pre-accept `websocket.close`: capture exact `code` and `reason` and raise `WebSocketDisconnect(code=code, reason=reason)`.
     - Post-accept `websocket.close`: set `close_code` and `close_reason`, mark closed, and raise `WebSocketDisconnect(code=code, reason=reason)` on receive.
3. `class SyncWebSocketTestSession`:
   - `__test__: ClassVar[bool] = False`
   - Mirrors every property and method of `AsyncWebSocketTestSession` synchronously (`send_text`, `send_bytes`, `send_json`, `receive_text`, `receive_bytes`, `receive_json`, `close`) by scheduling coroutines on the owning `asyncio.Runner`.
4. Helper `resolve_websocket_mount(mounts: Sequence[CompiledTestMount], path: str) -> tuple[CompiledTestMount, str, str] | None`:
   - Walks precompiled `mount.children` on nested `"vertebra"` `CompiledTestMount` entries without re-compiling `target.mounts` or re-invoking lazy factories.
   - Joins matched prefixes into `full_root_path` until reaching the leaf `"asgi"` mount and returns `(leaf_mount, full_root_path, stripped_path)` with the started `leaf_mount.lifespan_state` intact.

### Updates in `src/py/vertebra/testing/_client.py` and `src/py/vertebra/testing/__init__.py`

1. On `SyncTestClient`:
   ```python
   @contextlib.contextmanager
   def websocket_connect(
       self,
       url: str,
       *,
       subprotocols: Sequence[str] = (),
       params: _QueryParamsInput = None,
       headers: _HeadersInput = None,
       cookies: _CookiesInput = None,
       client: tuple[str, int] | None = None,
       extensions: Mapping[str, Mapping[str, Any]] | None = None,
   ) -> Iterator[SyncWebSocketTestSession]:
   ```
   - Uses `self._runner` when inside `with client:`; creates and closes a temporary `asyncio.Runner()` when used outside `with client:`, raising `RuntimeError` if an event loop is already running.
2. On `AsyncTestClient`:
   ```python
   @contextlib.asynccontextmanager
   async def websocket_connect(
       self,
       url: str,
       *,
       subprotocols: Sequence[str] = (),
       params: _QueryParamsInput = None,
       headers: _HeadersInput = None,
       cookies: _CookiesInput = None,
       client: tuple[str, int] | None = None,
       extensions: Mapping[str, Mapping[str, Any]] | None = None,
   ) -> AsyncIterator[AsyncWebSocketTestSession]:
   ```
3. In `src/py/vertebra/testing/__init__.py`, export `AsyncWebSocketTestSession`, `SyncWebSocketTestSession`, and `WebSocketDenialError` in `__all__`.

## Edge Cases & Error Semantics

- **No matching ASGI mount**: Raise `WebSocketDenialError(404, body=b"Not Found")` before opening a session.
- **Scheme mapping**: `http://` base URLs resolve to `ws` WebSocket scopes and `https://` base URLs resolve to `wss`; explicit `ws://` and `wss://` URLs pass through directly.
- **Subprotocol header synthesis**: When `subprotocols` is non-empty and `sec-websocket-protocol` is absent from headers, add `("sec-websocket-protocol", ", ".join(subprotocols))` alongside `scope["subprotocols"]`.
- **Close-code preservation**: Pre-accept and post-accept `websocket.close` events with `4401`, `4403`, or `1013` populate `WebSocketDisconnect.code` (and `session.close_code` when post-accept) without collapsing to `403` or `1008`.
- **Type mismatch on receive**: Receiving bytes in `receive_text` or text in `receive_bytes` raises `TypeError` describing the received frame type.
- **Server exception propagation**: If the ASGI task raises before accept or during session, re-raise the server exception when `raise_server_exceptions=True`; otherwise raise `WebSocketDisconnect(code=1011, reason="Internal Server Error")`.
- **Clean teardown**: Exiting the context manager sends `{"type": "websocket.disconnect", "code": 1000}` if still open and awaits or cancels the server task without leaking pending tasks.

## Public-Seam Test Blueprint

In `src/py/tests/unit/testing/test_client.py`, add tests covering both `SyncTestClient.websocket_connect` and `AsyncTestClient.websocket_connect`:

1. Full-duplex `send_text`/`receive_text`, `send_bytes`/`receive_bytes`, `send_json`/`receive_json`, `accepted_subprotocol`, and `close()` on a mounted ASGI WebSocket app, plus a nested `root -> /v1 -> /ws` mount verifying accumulated `root_path="/v1/ws"` and started `scope["state"]`.
2. Pre-upgrade HTTP denial (`websocket.http.response.*` returning `401`/`403`) raises `WebSocketDenialError` carrying `status_code`, `response`, and updated `Set-Cookie` jar entries.
3. Pre-accept and post-accept `websocket.close` preserve custom codes `4401`, `4403`, and `1013` on `WebSocketDisconnect` and `session.close_code`.
4. End-to-end mounted `LiveStateTicketMount` flow: `POST /_live/ticket` mints a ticket, `websocket_connect("/_live/doc", subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"))` connects, sends `SYNC_REQUEST`, receives `SYNC_RESPONSE`, and verifies denial when unauthorized (both HTTP denial with default extensions and close codes `4401`/`4403`/`1013` with `extensions={}`).
5. Cookie forwarding into `scope["headers"]` and unmatched WebSocket path raising `WebSocketDenialError` with `status_code == 404`.
6. Calling `SyncTestClient.websocket_connect` inside a running event loop raises `RuntimeError`.

## Verification

Run testing client tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/testing src/py/tests/unit/testing/test_client.py
uv run --no-sync mypy src/py/vertebra/testing src/py/tests/unit/testing/test_client.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [ ] `SyncTestClient.websocket_connect` and `AsyncTestClient.websocket_connect` work both inside and outside `with` / `async with` client blocks.
- [ ] `SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, and `WebSocketDenialError` are exported from `vertebra.testing`.
- [ ] Text, bytes, JSON, subprotocol negotiation, cookie forwarding, HTTP denials, and `4401`/`4403`/`1013` close codes pass for ASGI mounts and `LiveStateTicketMount`.
- [ ] All verification commands exit `0` with zero leaked asyncio tasks or inline `#` comments.

## Notes & Discoveries

- `server/_asgi/_websocket.py` maps pre-accept `websocket.close` to `status=403` and discards `code`, so `testing/_websocket.py` implements its own lightweight ASGI receive/send driver that preserves exact close codes.

[^src-client]: `src/py/vertebra/testing/_client.py` — SyncTestClient and AsyncTestClient.
[^src-testing-init]: `src/py/vertebra/testing/__init__.py` — Public exports for vertebra.testing.
[^src-asgi-ws]: `src/py/vertebra/server/_asgi/_websocket.py` — ASGI WebSocket handshake and session protocol.
[^src-exceptions]: `src/py/vertebra/framework/_exceptions.py` — WebSocketException and WebSocketDisconnect.
[^src-realtime-auth]: `src/py/vertebra/framework/realtime_auth.py` — LiveStateTicketMount WebSocket upgrade and close codes.
