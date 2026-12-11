---
type: Task
id: aistudio-acp-relay:t01
chapter_id: null
title: Relay ACP WebSocket upgrades in the generated server.ts
description: Add a Node built-in WebSocket upgrade tunnel from /api/acp to VERTEBRA_URL plus the ACP path, lazy-load @google/genai, and cover the relay with Node-driven tests against a real ACPMount.
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/aistudio/exporter.py
  - src/py/tests/unit/agent/test_aistudio_export.py
  - src/py/vertebra/agent/acp/routes.py
  - src/py/vertebra/agent/acp/client.py
  - src/py/vertebra/agent/plugin.py
  - src/py/tests/unit/agent/acp/test_mount_ws.py
  - src/py/tests/integration/framework/test_passkey_browser.py
  - src/py/tests/conftest.py
  - src/py/vertebra/framework/security/websocket.py
files:
  - src/py/vertebra/agent/aistudio/exporter.py
tests:
  - src/py/tests/unit/agent/test_aistudio_export.py
estimated_loc: 300
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: web-server-ts
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts
    title: Generated Node 22 server.ts template
  - id: acp-mount
    resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
    title: Upstream ACP WebSocket mount used as the real test peer
  - id: py-acp-client
    resource: repo:src/py/vertebra/agent/acp/client.py::ACPClient
    title: Python ACP client driving the relay in tests
  - id: plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: AgentPlugin exposing acp_mount for the test upstream
  - id: export-tests
    resource: repo:src/py/tests/unit/agent/test_aistudio_export.py::test_export_aistudio_app_directory_and_zip_both_runtimes
    title: Canonical exporter test module
  - id: ws-handshake
    resource: repo:src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake
    title: ws_security handshake requiring an allowed Origin and an origin-bound connect token
  - id: node-upgrade
    resource: https://nodejs.org/api/http.html#event-upgrade
    title: Node.js upgrade events
tags: [agent, acp, ai-studio, websocket, bugfix]
---

# Task: Relay ACP WebSocket upgrades in the generated server.ts

## Objective & Scope Boundary

Make the generated `server.ts` accept WebSocket upgrades on `/api/acp` and tunnel them to the upstream ACP endpoint [^web-server-ts] [^node-upgrade].
This task covers spec requirements R1 to R5 and keeps R8.
It does not touch `/api/mcp`, `App.tsx`, or the HTTP `proxyUpstream` body handling; `t02` owns those.

## Bounded Read Manifest

- `src/py/vertebra/agent/aistudio/exporter.py` — `_render_web_server_ts`, `_render_web_bundle`, `_InspectedApp`.
- `src/py/tests/unit/agent/test_aistudio_export.py` — `_make_export_app`, `_read_bundle_files`, the both-runtimes test [^export-tests].
- `src/py/vertebra/agent/acp/routes.py::ACPMount` — admission order: Host, then `ws_security` or Origin, then accept [^acp-mount].
- `src/py/vertebra/agent/acp/client.py::ACPClient.from_websocket` and `initialize` [^py-acp-client].
- `src/py/vertebra/agent/plugin.py::AgentPlugin` — `acp_mount` attribute built from `AgentPluginConfig(acp=...)` [^plugin].
- `src/py/tests/unit/agent/acp/test_mount_ws.py` — stub model provider pattern.
- `src/py/tests/integration/framework/test_passkey_browser.py` — uvicorn on a pre-bound socket.
- `src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake` and `WebSocketConnectTokenService.issue` — Origin requirement and origin-bound tokens [^ws-handshake].

## Contracts & Edge Cases

Follow spec Section 2.2 for the generated function names and Section 2.4 for every status code. Changes inside the `_render_web_server_ts` f-string:

- Replace the static `import { GoogleGenAI } from "@google/genai";` with `const { GoogleGenAI } = await import("@google/genai");` inside `handleChat`.
- Add `import { request as httpRequest, STATUS_CODES } from "node:http";`, `import { request as httpsRequest } from "node:https";`, and `import type { Duplex } from "node:stream";` alongside the existing `node:http` import.
- Add `vertebraBaseUrl()` and use it in `handleChat` and `proxyUpstream`.
- Add `ACP_RELAY_PATH`, `RELAY_CONNECT_TIMEOUT_MS`, `rejectUpgrade`, and `relayAcpUpgrade`, and register `server.on("upgrade", relayAcpUpgrade)` before `listen`.
- `relayAcpUpgrade` steps, in order:
  1. Attach `socket.on("error", ...)` that destroys the socket and aborts any pending upstream request.
  2. Parse the path from `req.url`; any path other than `ACP_RELAY_PATH` gets `404`.
  3. Empty `vertebraBaseUrl()` gets `503` with `Configure VERTEBRA_URL to relay live ACP sessions.`
  4. Build `new URL(`${base}${ACP_PATH}${search}`)`; a thrown error or a protocol other than `http:` or `https:` gets `502` naming `VERTEBRA_URL`.
  5. Send the upstream request with `Connection: Upgrade`, `Upgrade: websocket`, and only the client's `origin`, `sec-websocket-key`, `sec-websocket-version`, `sec-websocket-protocol`, `sec-websocket-extensions`, and `user-agent` when present, all unchanged. Never forward `cookie`. Set `timeout: RELAY_CONNECT_TIMEOUT_MS`.
  6. On upstream `upgrade(res, upstreamSocket, upstreamHead)`, write the `101` status line and `res.rawHeaders` pairs to the client. Write `upstreamHead` to the client and `head` to the upstream when non-empty. Call `setNoDelay(true)` on both, pipe both ways, and destroy each side on the other's `close` or `error`.
  7. On upstream `response(res)` (non-`101`), call `res.resume()` and reject with `res.statusCode ?? 502`.
  8. On upstream `timeout`, destroy the request and reject with `504`; on `error`, reject with `502` unless already rejected.
- `rejectUpgrade` is idempotent: it returns early when the socket is already destroyed.
- The generated file stays parseable by Node type stripping: no `enum`, no `namespace`, no parameter properties, and type-only imports use `import type` or inline `type`.
- Keep Python free of inline `#` comments; generated TypeScript follows the existing template style.

## Test Matrix

Add to `src/py/tests/unit/agent/test_aistudio_export.py`. Use the `anyio` marker; `conftest.py` already pins the asyncio backend.

Module helpers (private, at the bottom of the module):

- `_node_command() -> list[str] | None`: find `node` with `shutil.which`, parse `node --version`. Return `[node]` for 23.6 and later and `[node, "--experimental-strip-types"]` for 22.6 up to 23.5. Return `None` otherwise.
- `_serve_asgi(app)`: async context manager that binds `127.0.0.1:0`, runs `uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error")).serve(sockets=[listener])` in a task, yields the port, and sets `should_exit` on exit.
- `_run_generated_server(bundle_dir, env)`: async context manager that picks a free port and starts the Node command with `server.ts`, `cwd=bundle_dir`, and `NODE_ENV=production`, `PORT`, plus `env`. It waits up to 15 s for the `listening on` stdout line, yields the port, then terminates and waits for the process.
- `_relay_upstream_app(acp_path, mount)`: a small ASGI callable that hands `websocket` and `http` scopes whose `path` equals `acp_path` to `mount`. It closes other WebSocket scopes with code `4404` and answers other HTTP scopes with `404`. This proves the relay maps `/api/acp` to the source ACP path.

Export app: `AgentPlugin(AgentPluginConfig(runtime=AgentRuntime(agent=Agent(name="relay-agent"), model_provider=<stub>), acp=ACPConfig(path="/agent/acp", allowed_origins=("https://studio.example",))))` inside `Vertebra(plugins=[plugin])`. The `ws_security` test builds a second plugin with `ACPConfig(path="/agent/acp", ws_security=WebSocketSecurityConfig(allowed_origins=("https://studio.example",), connect_token_store=MemoryWebSocketConnectTokenStore()))` and mints each token with `issued = await WebSocketConnectTokenService(ws_security).issue(subject_id="alice", route_name="acp", origin="https://studio.example")`. `issue` rejects origins outside the allow-list with `ValueError`, so every token uses the allowed origin. Tokens are single-use, so each connection attempt mints a fresh one. Export with `runtime="web"`, then serve `plugin.acp_mount` through `_relay_upstream_app("/agent/acp", ...)`.

Skip every Node-driven test with `pytest.skip` when `_node_command()` returns `None`.

| Test | Setup | Assertion |
| --- | --- | --- |
| `test_web_server_relays_acp_websocket_to_vertebra_url` | Upstream served; Node started with `VERTEBRA_URL=http://127.0.0.1:<upstream>` | `ACPClient.from_websocket(f"ws://127.0.0.1:{port}/api/acp", headers={"Origin": "https://studio.example"})` completes `initialize()` and returns `protocolVersion == 1` |
| `test_web_server_acp_relay_without_vertebra_url_rejects_upgrade_and_serves_mock` | Node started without `VERTEBRA_URL` | WebSocket connect to `/api/acp` raises `websockets.exceptions.InvalidStatus` with status `503`; `httpx` `GET /api/acp` returns JSON with `status == "mock"` |
| `test_web_server_acp_relay_forwards_origin_to_ws_security_upstream` | `ws_security` upstream served; Node started with `VERTEBRA_URL` set | With a fresh `issued`, `connect(f"ws://127.0.0.1:{port}/api/acp?connect_token={issued.token}", origin="https://studio.example")` completes the `101` handshake, and an `initialize` frame returns `protocolVersion == 1`. With a second fresh `issued` (minted for `https://studio.example`), the same URL with `origin="https://evil.example"` raises `InvalidStatus` with status `403`. That status is the upstream Origin-header refusal passed through. |
| `test_web_server_acp_relay_rejects_invalid_vertebra_url` | Node started with `VERTEBRA_URL=ftp://x` | WebSocket connect raises `InvalidStatus` with status `502` |
| `test_web_server_acp_relay_reports_unreachable_upstream` | `VERTEBRA_URL` points at a port bound then closed | WebSocket connect raises `InvalidStatus` with status `502` |
| `test_web_server_rejects_upgrade_on_unknown_path` | Node started with `VERTEBRA_URL` set | WebSocket connect to `/api/other` raises `InvalidStatus` with status `404` |
| Existing both-runtimes test | Unchanged inputs | Add one assertion that `server.ts` registers the upgrade relay (`server.on("upgrade"`), and keep the python-runtime branch untouched |

Use `websockets.asyncio.client.connect` directly for the rejection cases so the handshake status is observable. Do not mock `ACPMount`, the exporter, or the Node process.
The `504` timeout path stays untested because `RELAY_CONNECT_TIMEOUT_MS` is a fixed 10 s.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/aistudio/exporter.py src/py/tests/unit/agent/test_aistudio_export.py
uv run --no-sync ruff format --check src/py/vertebra/agent/aistudio/exporter.py src/py/tests/unit/agent/test_aistudio_export.py
uv run --no-sync mypy src/py/vertebra/agent/aistudio/exporter.py
uv run --no-sync pytest src/py/tests/unit/agent/test_aistudio_export.py -q --tb=short
```

## Acceptance Criteria

- An exported `server.ts` relays a live ACP `initialize` round trip from `/api/acp` to the source ACP path, forwarding the browser `Origin` so the upstream allow-list applies.
- A `ws_security` upstream accepts an allowed `Origin` with a valid connect token through the relay, and its `403` refusal for a disallowed `Origin` reaches the client.
- Unset, invalid, unreachable, and wrong-path cases return `503`, `502`, `502`, and `404` in the handshake.
- `GET /api/acp` without `VERTEBRA_URL` still returns the mock payload.
- `server.ts` has no top-level `@google/genai` import.
- The python-runtime export output is unchanged, and all tests in the module pass.

[^web-server-ts]: `src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts` — Template that gains the upgrade relay.
[^acp-mount]: `src/py/vertebra/agent/acp/routes.py::ACPMount` — Real upstream peer; closes before accept on a disallowed `Origin`, which uvicorn answers with `403`.
[^ws-handshake]: `src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake` — Requires one allowed `Origin` before validating the origin-bound connect token.
[^py-acp-client]: `src/py/vertebra/agent/acp/client.py::ACPClient` — `from_websocket` plus `initialize` drive the relay.
[^plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin` — Builds `acp_mount` from `AgentPluginConfig.acp`.
[^export-tests]: `src/py/tests/unit/agent/test_aistudio_export.py::test_export_aistudio_app_directory_and_zip_both_runtimes` — Canonical exporter tests extended here.
[^node-upgrade]: Node.js `http` documentation — Server and ClientRequest `'upgrade'` events.
