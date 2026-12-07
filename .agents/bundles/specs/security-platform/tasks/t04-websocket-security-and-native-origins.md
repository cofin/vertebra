---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t04
title: WebSocket Connect Tokens, Epoch Checks, and WebViewOriginPolicy.allowed_native_origins
state: completed
commit: ad84e8a5
sources:
  - id: realtime_auth
    path: ../../../../../src/py/vertebra/framework/realtime_auth.py
  - id: ws_bridge
    path: ../../../../../src/py/vertebra/server/_asgi/_ws_bridge.py
---

# t04: WebSocket Connect Tokens, Epoch Checks, and WebViewOriginPolicy.allowed_native_origins

## Scope

Implement `#271` and `litestar-security 0.10.0` `WebViewOriginPolicy.allowed_native_origins`[^realtime_auth][^ws_bridge]:
- Add `allowed_native_origins: tuple[str, ...] = ()` to `WebViewOriginPolicy` with strict RFC canonical custom-scheme validation (rejecting special schemes `http/https/ws/wss/file/ftp`, ports, userinfo, path/query/fragment, wildcards).
- Add `src/py/vertebra/framework/security/websocket.py` with `WebSocketCloseCodes(4401, 4403, 1013)`, `WebSocketSecurityConfig`, `WebSocketConnectAuthorization` (separate `expires_at` handshake deadline vs `credential_expires_at`), `WebSocketConnectTokenStore`, `MemoryWebSocketConnectTokenStore`, `WebSocketConnectTokenService`, `WebSocketConnectTokenIssuer`, and `extract_websocket_handshake` rejecting reusable URL query tokens (`access_token`/`authorization`/`bearer`/`jwt`/`token`) and enforcing origin + single-use consumption + epoch/revocation checks.
- Wire optional `WebSocketSecurityConfig` enforcement into `LiveStateTicketMount` and `server/_asgi/_ws_bridge.py`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_websocket_security.py -v`

[^realtime_auth]: `src/py/vertebra/framework/realtime_auth.py`
[^ws_bridge]: `src/py/vertebra/server/_asgi/_ws_bridge.py`
