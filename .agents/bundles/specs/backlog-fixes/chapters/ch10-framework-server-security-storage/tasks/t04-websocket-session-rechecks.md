---
type: Task
id: "ch10:t04"
chapter_id: ch10-framework-server-security-storage
title: "Add periodic WebSocket session recheck hooks in AsgiWebSocketRegistry (#515)"
description: "Add optional periodic session/authorization recheck policy support to WebSocketSecurityConfig and enforce periodic connection rechecks with clean close frames in AsgiWebSocketRegistry."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch10:t03"
read_set:
  - "src/py/vertebra/framework/security/websocket.py:140-240"
  - "src/py/vertebra/framework/security/websocket.py:520-555"
  - "src/py/vertebra/server/protocols/asgi/ws_bridge.py:69-162"
  - "src/py/vertebra/server/protocols/asgi/ws_bridge.py:331-450"
  - "src/py/tests/unit/framework/security/test_websocket_security.py:1-120"
  - "src/py/tests/unit/server/test_websocket_route_security.py:1-120"
files:
  - src/py/vertebra/framework/security/websocket.py
  - src/py/vertebra/server/protocols/asgi/ws_bridge.py
tests:
  - src/py/tests/unit/framework/security/test_websocket_security.py
  - src/py/tests/unit/server/test_websocket_route_security.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: ws-sec
    resource: "repo:src/py/vertebra/framework/security/websocket.py::WebSocketSecurityConfig"
    title: "WebSocketSecurityConfig handshake and recheck policy"
  - id: ws-bridge
    resource: "repo:src/py/vertebra/server/protocols/asgi/ws_bridge.py::AsgiWebSocketRegistry"
    title: "AsgiWebSocketRegistry active WebSocket session driver"
tags:
  - security
  - websocket
  - sessions
  - issue-515
completed_at: 2026-12-17T01:01:20Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the WebSocket session recheck half of GitHub issue `#515` by adding periodic session validity recheck support on `WebSocketSecurityConfig` / `WebSocketSecurityPolicy` and enforcing clean closure on revoked or expired sessions in `AsgiWebSocketRegistry`[^ws-sec][^ws-bridge].

Scope boundaries:
- Do not modify `sessions.py` (owned by `ch10:t03`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/websocket.py:140-240`, `520-555` — `WebSocketHandshakeResult`, `WebSocketSecurityConfig` (`refresh_interval`, `current_security_epoch`, `revocation_source`, `snapshot_refresher`), `verify_handshake`, and `WebSocketConnectTokenService._lookup_security_epoch` / `_check_revoked`[^ws-sec]
- `src/py/vertebra/server/protocols/asgi/ws_bridge.py:69-162`, `331-450` — `WebSocketSecurityPolicy`, `AsgiWebSocketRegistry._handle_open`[^ws-bridge]
- `src/py/tests/unit/framework/security/test_websocket_security.py:1-120` — WebSocket security tests
- `src/py/tests/unit/server/test_websocket_route_security.py:1-120` — ASGI WebSocket route security tests

## Symbol & Signature Contracts

1. **`WebSocketSecurityConfig` (`src/py/vertebra/framework/security/websocket.py`)**:
   - Wire the existing `refresh_interval: timedelta | None`, `current_security_epoch`, `revocation_source`, and `snapshot_refresher` fields already declared and validated on `WebSocketSecurityConfig` (do not introduce parallel recheck fields).
   - Add `async def verify_active_session(self, authorization: Any) -> WebSocketHandshakeResult`. Check `self.current_security_epoch` against `authorization.security_epoch` using the same validation semantics as `WebSocketConnectTokenService._lookup_security_epoch`, and check `self.revocation_source` using `WebSocketConnectTokenService._check_revoked` semantics. Also check expiration (`expires_at <= now` when present) and invoke optional `self.snapshot_refresher(authorization)` (treating `False` as invalid), returning `WebSocketHandshakeResult(authorized=False, close_code=..., reason=...)` when revoked or expired.
2. **`WebSocketSecurityPolicy` & `AsgiWebSocketRegistry` (`src/py/vertebra/server/protocols/asgi/ws_bridge.py`)**:
   - Extend `WebSocketSecurityPolicy` (optional attributes/method checked via `getattr` so existing custom policies remain compatible) to expose `refresh_interval` (`timedelta | None`) and `verify_active_session(authorization)`.
   - In `_handle_open` after handshake acceptance (`submit_stream(101)`), if `security_config` configures a positive `refresh_interval`, compute `interval_seconds = refresh_interval.total_seconds()` and spawn a tracked periodic recheck task (`_watch_session_validity(session, security_config, authorization, interval_seconds)`) alongside `_pump_outgoing`.
   - When `verify_active_session` returns `authorized=False` (or raises), emit a WebSocket close frame (`outgoing.put_nowait({"type": "websocket.close", "code": close_code, "reason": reason})` + enqueue disconnect to app) and cancel/clean up the watcher cleanly when the session closes.

## Edge Cases & Error Semantics

- **Zero overhead when unconfigured**: When `refresh_interval is None` or `security_config is None`, spawn zero watcher tasks.
- **Task lifecycle**: Cancel the recheck watcher task in `_drop_session` and `close_all` so closed connections never leak background tasks.
- **Fail-closed recheck errors**: If `verify_active_session` raises an unexpected error, close the connection cleanly with policy/server close code (`1008` or `1011`) rather than leaving an unverified session open.
- **Native route boundary**: `validate_websocket_options` in `src/py/vertebra/framework/routing/router.py` continues rejecting `refresh_interval` and `snapshot_refresher` on non-ASGI native WebSocket routes that do not run under `AsgiWebSocketRegistry`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/framework/security/test_websocket_security.py`**:
  - Verify `WebSocketSecurityConfig.verify_active_session` detects revoked tokens via `revocation_source`, advanced security epochs via `current_security_epoch`, and `snapshot_refresher` returning `False`.
- **`src/py/tests/unit/server/test_websocket_route_security.py`**:
  - Open a long-lived ASGI WebSocket through `AsgiWebSocketRegistry` with a short `refresh_interval` (`timedelta`), revoke the session mid-connection, and verify the registry emits a close frame and tears down the session cleanly.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/security/websocket.py src/py/vertebra/server/protocols/asgi/ws_bridge.py src/py/tests/unit/framework/security/test_websocket_security.py src/py/tests/unit/server/test_websocket_route_security.py`
- `uv run --no-sync mypy src/py/vertebra/framework/security/websocket.py src/py/vertebra/server/protocols/asgi/ws_bridge.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_websocket_security.py src/py/tests/unit/server/test_websocket_route_security.py -q --tb=short`

## Acceptance Criteria

- Long-lived WebSocket connections configured with periodic session recheck close cleanly upon session revocation or epoch bump.
- Connections without periodic recheck enabled incur zero extra tasks.
- Ruff, Mypy, and both WebSocket test suites pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` line 113 (`AsgiWebSocketRegistry runs no background periodic recheck watcher`) once this task lands.
- `WebSocketConnectAuthorization.expires_at` is the single-use connect-token handshake deadline (<= 120s), so `verify_active_session` checks `credential_expires_at` on `WebSocketConnectAuthorization` and `expires_at` on custom non-`WebSocketConnectAuthorization` objects.
- Added `WebSocketSessionRecheckPolicy(WebSocketSecurityPolicy, Protocol)` and `getattr` lookup in `AsgiWebSocketRegistry` so existing custom `WebSocketSecurityPolicy` implementations remain compatible.
