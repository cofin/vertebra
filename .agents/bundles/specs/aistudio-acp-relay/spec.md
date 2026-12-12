---
type: Spec
flow_id: aistudio-acp-relay
title: AI Studio Web Export ACP WebSocket Relay
description: The generated Node 22 server relays the frontend's ACP WebSocket and MCP Streamable HTTP traffic to VERTEBRA_URL instead of falling back to preview mode.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: aistudio-acp-relay:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: exporter
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::export_aistudio_app
    title: Google AI Studio Build exporter entry point
  - id: web-server-ts
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts
    title: Generated Node 22 server.ts template
  - id: web-app-tsx
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_web_app_tsx
    title: Generated React App.tsx template opening the ACP WebSocket
  - id: python-app-py
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_python_app_py
    title: Generated Python runtime app.py serving ACP natively
  - id: acp-mount
    resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
    title: ACP WebSocket mount with Host and Origin admission checks
  - id: acp-config
    resource: repo:src/py/vertebra/agent/acp/models.py::ACPConfig
    title: ACP configuration with opt-in HTTP transport
  - id: origin-check
    resource: repo:src/py/vertebra/agent/core/_validation.py::origin_allowed
    title: Origin check against ACPConfig.allowed_origins or same-origin with Host
  - id: ws-handshake
    resource: repo:src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake
    title: ws_security handshake requiring one allowed Origin and an origin-bound connect token
  - id: ts-acp-client
    resource: repo:src/ts/vertebra-client/src/acp.ts::ACPClient
    title: Browser ACP client (WebSocket transport only)
  - id: ts-mcp-client
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
    title: TypeScript MCP client reading the mcp-session-id response header
  - id: webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: WebMCP registration posting tool calls to manifest.mcpEndpoint
  - id: py-acp-client
    resource: repo:src/py/vertebra/agent/acp/client.py::ACPClient
    title: Python ACP client used as the test-side WebSocket peer
  - id: export-tests
    resource: repo:src/py/tests/unit/agent/test_aistudio_export.py::test_export_aistudio_app_directory_and_zip_both_runtimes
    title: Existing exporter test module
  - id: mcp-limitations
    resource: repo:.agents/bundles/knowledge/domains/agent/mcp-limitations.md
    title: Knowledge chapter holding the AI Studio relay limitation
  - id: aistudio-knowledge
    resource: repo:.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md
    title: Knowledge chapter describing the AI Studio exporter
  - id: node-upgrade
    resource: https://nodejs.org/api/http.html#event-upgrade
    title: Node.js http.Server and ClientRequest upgrade events
  - id: node-strip-types
    resource: https://nodejs.org/api/typescript.html#type-stripping
    title: Node.js TypeScript type stripping
  - id: rfc6455
    resource: https://www.rfc-editor.org/rfc/rfc6455
    title: The WebSocket Protocol (opening handshake)
tags: [agent, acp, ai-studio, export, websocket, bugfix]
---

# AI Studio Web Export ACP WebSocket Relay

<!-- truth: start -->
- `vtb ai export aistudio --runtime web` writes a `server.ts` that accepts WebSocket upgrades on `/api/acp` and tunnels them byte-for-byte to `VERTEBRA_URL` plus the source app's ACP path and the original query string [^web-server-ts] [^node-upgrade].
- The relay forwards the WebSocket handshake headers, `User-Agent`, and the browser `Origin` unchanged; it drops `Cookie` and lets `Host` follow the target URL, so the upstream `ACPMount` Origin allow-list and `ws_security` connect tokens keep working [^acp-mount] [^origin-check] [^ws-handshake].
- Operators add the AI Studio app origin to `ACPConfig.allowed_origins` (or `ws_security.allowed_origins`); otherwise the upstream refuses the handshake with `403`.
- With `VERTEBRA_URL` unset the relay rejects the upgrade with `503`, `GET /api/acp` still returns the mock payload, and the frontend shows `ACP: preview` [^web-app-tsx].
- Upstream refusals pass their HTTP status through; connection errors return `502`, no `101` within 10 seconds returns `504`, and any other upgrade path returns `404`.
- `server.ts` loads `@google/genai` lazily inside the chat handler, so the relay runs without the Gemini SDK installed.
- The frontend's WebMCP manifest points at `/api/mcp`, and the HTTP proxy for `/api/mcp` and `/api/acp` streams the upstream body and forwards session headers in both directions [^webmcp] [^ts-mcp-client].
- The browser keeps the WebSocket transport: `@vertebra/client` `ACPClient` is WebSocket-only and the upstream ACP HTTP transport is off by default [^ts-acp-client] [^acp-config].
- The `--runtime python` export already serves ACP from its own Vertebra app and does not change [^python-app-py].
- Tests run the generated `server.ts` under Node type stripping against a real `ACPMount` served by uvicorn and skip when Node older than 22.6 is on `PATH` [^node-strip-types] [^export-tests].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

The `--runtime web` export generates a Node 22 project whose React frontend opens an ACP WebSocket to `/api/acp`.
The generated `server.ts` registers no `upgrade` listener.
Current Node releases then handle the upgrade as a normal request (the mock JSON, or the proxied upstream reply when `VERTEBRA_URL` is set); older releases destroy the socket.
In both cases no `101` is ever sent, so `ACPClient.initialize()` rejects.
The frontend then shows `ACP: preview` even when `VERTEBRA_URL` points at a live Vertebra app [^web-server-ts] [^web-app-tsx].

Objectives:

- Relay the ACP WebSocket from the browser to the upstream Vertebra ACP endpoint.
- Keep the mock fallback when `VERTEBRA_URL` is unset.
- Fix the MCP path that has the same defect class: the WebMCP endpoint and the session headers.
- Remove the known-limitation note from knowledge once the relay works.

### 1.2 Upstream Execution Baseline

There is no GitHub issue; the defect came from a review of the AI Studio exporter.
Reading the templates confirms it and finds two adjacent defects in the same generated project:

| Finding | Evidence | Effect |
| --- | --- | --- |
| No WebSocket upgrade handling | `_render_web_server_ts` builds `createServer(...)` with a request handler only; `/api/acp` goes through `proxyUpstream`, which calls `fetch` [^web-server-ts] | Browser ACP never connects; status stays `preview` |
| WebMCP endpoint points at the upstream path | `_render_web_app_tsx` passes `mcpEndpoint: MCP_PATH` (for example `/mcp`); the Node server does not route `/mcp`, so tool calls receive the SPA `index.html` [^web-app-tsx] [^webmcp] | Browser WebMCP tool calls fail |
| HTTP proxy drops session headers and buffers bodies | `proxyUpstream` copies only `Content-Type` back and reads `arrayBuffer()` before replying [^web-server-ts] | `MCPClient` session mode loses `mcp-session-id`; SSE streams hang until upstream closes [^ts-mcp-client] |

The `--runtime python` export is not affected: `app.py` mounts ACP through `AgentPlugin` on the Vertebra app itself, and `static/index.html` never opens ACP [^python-app-py].
The TypeScript `ACPClient` supports only WebSocket, so the fix belongs in the generated server and not in the client [^ts-acp-client].

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Exporter templates | `src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts`, `::_render_web_app_tsx`, `::_render_python_app_py` [^web-server-ts] | `export_aistudio_app` signature unchanged; private renderers change; in-process | `a2ui-aistudio-and-gemini-live.md`, `docs/usage/agent-protocols.md` |
| CLI | `src/py/vertebra/cli/ai/export.py` | No change; passes `runtime` through | None |
| Upstream ACP | `src/py/vertebra/agent/acp/routes.py::ACPMount`, `models.py::ACPConfig`, `core/_validation.py::origin_allowed` [^acp-mount] [^acp-config] [^origin-check] | Remote-owned peer reached through the relay; Host and Origin admission | `mcp-limitations.md` |
| Browser clients | `src/ts/vertebra-client/src/acp.ts::ACPClient`, `agent/mcp.ts::MCPClient`, `webmcp.ts::registerWebMCPTools` [^ts-acp-client] [^ts-mcp-client] [^webmcp] | No change; drive the transport choice | None |
| Tests | `src/py/tests/unit/agent/test_aistudio_export.py` [^export-tests] | Canonical exporter module; gains Node-driven relay tests | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md` (Section 3 describes the web runtime) [^aistudio-knowledge].
- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` (truth bullet for the AI Studio relay) [^mcp-limitations].
- `.agents/skills/python-framework/SKILL.md` (module layout, zero inline comments, serializers).
- `.agents/skills/typescript-client/SKILL.md` (ACP and WebMCP client behavior; no client edits here).

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1**: The generated `server.ts` accepts WebSocket upgrades on `/api/acp` and tunnels them to `VERTEBRA_URL` + ACP path + original query string, passing frames through unchanged.
- **R2**: The relay forwards `Origin`, `Sec-WebSocket-Key`, `Sec-WebSocket-Version`, `Sec-WebSocket-Protocol`, `Sec-WebSocket-Extensions`, and `User-Agent` unchanged; it drops `Cookie` and every other client header; `Host` comes from the target URL [^rfc6455]. Upstream Origin and connect-token checks therefore see the browser's real origin [^ws-handshake].
- **R3**: With `VERTEBRA_URL` unset, the upgrade is rejected with `503`, `GET /api/acp` returns the existing mock payload, and the frontend falls back to `preview`.
- **R4**: Upstream non-`101` responses pass their status through; connection errors return `502`; an invalid `VERTEBRA_URL` returns `502`; no upgrade within 10 seconds returns `504`; other upgrade paths return `404`. Closing or erroring either socket destroys the other.
- **R5**: `server.ts` imports `@google/genai` dynamically inside `handleChat`, so the relay and proxy routes start without that package.
- **R6**: The frontend registers WebMCP tools with `mcpEndpoint: "/api/mcp"`.
- **R7**: The HTTP proxy for `/api/mcp` and `/api/acp` forwards `mcp-session-id`, `mcp-protocol-version`, `acp-session-id`, and `last-event-id` request headers and `mcp-session-id`, `mcp-protocol-version`, and `acp-session-id` response headers, streams the upstream body, and aborts the upstream fetch when the client disconnects.
- **R8**: The `--runtime python` output and `export_aistudio_app` signature stay unchanged.
- **R9**: Knowledge and docs describe the relay, and the limitation bullet is removed.

### 2.2 Concrete Contracts

Public Python API (unchanged) [^exporter]:

```python
def export_aistudio_app(
    app: Any,
    output_path: str | Path,
    *,
    runtime: AIStudioRuntime = "web",
    include_mocks: bool = True,
    force: bool = False,
    app_name: str | None = None,
    description: str | None = None,
) -> AIStudioExportResult:
    """Export a Vertebra application into a turnkey Google AI Studio Build bundle."""
```

Private renderers:

```python
def _render_web_server_ts(config: AIStudioExportConfig, inspected: _InspectedApp) -> str:
    """Render the Node 22 server with the ACP WebSocket relay and streaming HTTP proxy."""


def _render_web_app_tsx(config: AIStudioExportConfig) -> str:
    """Render the React frontend; WebMCP targets the local /api/mcp proxy."""
```

`_render_web_app_tsx` drops its `inspected` parameter because the frontend no longer needs the upstream MCP path; `_render_web_bundle` updates its call.

Generated `server.ts` functions (TypeScript, Node built-ins only: `node:http`, `node:https`, `node:stream`, `node:fs`, `node:path`):

```ts
const ACP_RELAY_PATH = "/api/acp";
const RELAY_CONNECT_TIMEOUT_MS = 10_000;

function vertebraBaseUrl(): string;
function rejectUpgrade(socket: Duplex, status: number, message: string): void;
function relayAcpUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void;
async function proxyUpstream(
  req: IncomingMessage,
  res: ServerResponse,
  upstreamPath: string,
  fallbackPayload: unknown,
): Promise<void>;
```

- `vertebraBaseUrl()` returns `VERTEBRA_URL` trimmed with trailing slashes removed, or `""`. It replaces the three inline copies in `handleChat` and `proxyUpstream`.
- `rejectUpgrade` writes `HTTP/1.1 <status> <STATUS_CODES[status]>`, `Connection: close`, `Content-Type: text/plain; charset=utf-8`, and `Content-Length`, then the message, then destroys the socket.
- `relayAcpUpgrade` is registered with `server.on("upgrade", relayAcpUpgrade)` and implements R1 to R4 with `http.request` or `https.request` chosen by the target protocol.
- On the upstream `upgrade` event, the relay writes `HTTP/1.1 101 Switching Protocols` plus the upstream `rawHeaders` to the client, flushes both `head` buffers, and pipes the two sockets in both directions.
- `handleChat` uses `const { GoogleGenAI } = await import("@google/genai");`.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Browser `ACPClient` (`ws(s)://<host>/api/acp`) | `relayAcpUpgrade` | Upstream `ACPMount` at `VERTEBRA_URL` + ACP path |
| Browser WebMCP / `MCPClient` (`POST /api/mcp`) | `proxyUpstream(req, res, MCP_PATH, mock)` | Upstream MCP Streamable HTTP endpoint |
| Browser `GET /api/acp` | `proxyUpstream(req, res, ACP_PATH, mock)` | Upstream ACP (426 unless HTTP transport is enabled) or the mock payload |
| Browser `POST /api/chat` | `handleChat` | `@google/genai` (lazy import), upstream MCP as a remote tool |
| `vtb ai export aistudio` | `export_aistudio_app` | `_render_web_server_ts`, `_render_web_app_tsx` |

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Relay or proxy behavior | Browser result |
| --- | --- | --- |
| `VERTEBRA_URL` unset, upgrade on `/api/acp` | `503` and socket destroyed | `ACPClient` rejects; `ACP: preview` |
| `VERTEBRA_URL` unset, `GET /api/acp` | Mock JSON (`status: "mock"`) | Unchanged |
| `VERTEBRA_URL` not an `http:` or `https:` URL | `502` with a message naming `VERTEBRA_URL` | `preview` |
| Upstream refuses (Host, Origin not allowed, auth, missing or wrong-origin token) | Upstream status passed through (for example `403`) | `preview` |
| Upstream unreachable | `502` | `preview` |
| No upstream `101` within 10 seconds | Upstream request aborted, `504` (untested: the timeout is a fixed 10 s) | `preview` |
| Upgrade on any other path | `404` | Not used by the generated frontend |
| Browser sends `Origin` and `Cookie` | `Origin` forwarded unchanged; `Cookie` dropped | Upstream allow-list decides; the app origin must be listed |
| Browser passes `?connect_token=...` with an allowed `Origin` | Query string and `Origin` forwarded unchanged | Upstream `ws_security` validates the origin-bound token; `101` relayed |
| `ws_security` upstream, `Origin` not in its allow-list | Upstream refusal passed through (`403`) | `preview` |
| Client or upstream socket closes or errors after `101` | Other socket destroyed; `error` listeners prevent a process crash | Normal close event |
| `VERTEBRA_URL` has a path prefix (`https://host/base`) | Target is `<base><ACP_PATH><search>` | Works behind a prefix |
| Upstream MCP responds with SSE | Body streamed as it arrives; `mcp-session-id` copied back | Session-mode `MCPClient` works |
| Browser disconnects during a proxied fetch | Upstream fetch aborted | None |

### 2.5 Acceptance Scenarios

1. Given a web export of an app with ACP at `/agent/acp`, `ACPConfig.allowed_origins=("https://studio.example",)`, and `VERTEBRA_URL` pointing at that app, when a WebSocket client sends `Origin: https://studio.example` to `/api/acp` and calls ACP `initialize`, then it receives `protocolVersion: 1` from the upstream agent [^py-acp-client].
2. Given an upstream with `ws_security` allowing `https://studio.example`, when a client sends that `Origin` with a valid connect token, then the relay returns `101`; when it sends `Origin: https://evil.example` with a fresh token minted for the allowed origin, then the handshake fails with the upstream's `403`.
3. Given the same export with `VERTEBRA_URL` unset, when a client opens `/api/acp` as a WebSocket, then the handshake fails with `503`; and `GET /api/acp` returns JSON with `status: "mock"`.
4. Given `VERTEBRA_URL` pointing at a closed port, or set to `ftp://x`, when a client opens `/api/acp`, then the handshake fails with `502`.
5. Given an upstream MCP endpoint that returns `mcp-session-id: s-1` with a `text/event-stream` body, when a client posts to `/api/mcp`, then the response carries `mcp-session-id: s-1` and the full streamed body, and the upstream saw the client's `mcp-session-id` request header.
6. Given a web export, when `src/App.tsx` is read, then the WebMCP manifest uses `mcpEndpoint: "/api/mcp"`.

### 2.6 Alternatives Considered

| Option | Depth and locality | Verdict |
| --- | --- | --- |
| **A. Byte tunnel on `http.Server` `upgrade` (chosen)** | About 80 lines in the template, Node built-ins only, frames and extension negotiation pass end to end, no new dependency in the generated `package.json` | Chosen: smallest correct change that matches the transport the frontend already uses |
| B. Terminate and re-originate with the `ws` package | Adds a runtime dependency, re-frames messages, and must map close codes and backpressure by hand | Rejected: more code and more failure modes for no gain |
| C. Switch the browser to ACP Streamable HTTP + SSE | Needs a new HTTP transport in `@vertebra/client` (`ACPClient` is WebSocket-only) and requires users to set `ACPConfig.enable_http_transport=True`, which is off by default while the ACP HTTP RFD is unfinalized [^ts-acp-client] [^acp-config] | Rejected: changes two packages and forces an opt-in upstream setting |
| D. Browser connects straight to `VERTEBRA_URL` | Exposes the upstream to the browser and breaks on mixed content | Rejected |

### 2.7 Non-Goals / Out-of-Scope

- Relay-side origin enforcement or authentication; the upstream `ACPMount` owns both through `allowed_origins` and `ws_security`.
- Changes to `@vertebra/client`, `ACPMount`, or the `--runtime python` export.
- Vite HMR over the AI Studio proxy and the dev-mode HMR socket.
- Mock answers for `tools/call` on `/api/mcp` when `VERTEBRA_URL` is unset.
- CLI flags or `docs/reference/cli.md`, since the CLI surface does not change.

### 2.8 Failure Modes / Invariants

- The relay forwards the browser `Origin` unchanged, never forwards `Cookie`, and never sends `GEMINI_API_KEY` upstream or to the browser.
- The relay never weakens upstream admission: the upstream Origin allow-list and connect-token origin binding apply as if the browser connected directly.
- Every relay socket has an `error` listener, so a peer reset never crashes the Node process.
- Each side's close or error destroys the other side; no half-open tunnels remain.
- The mock fallback works with no environment variables set.
- This change touches only generated project text; the Vertebra request hot path is not involved.

## 3. Documentation & OKF Knowledge Plan

[0/3 files documented]

- [ ] `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` — remove the AI Studio relay truth bullet, its `aistudio-exporter` source entry, and its footnote [^mcp-limitations].
- [ ] `.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md` — rewrite the `--runtime web` bullet and truth line for the WebSocket relay, status codes, header policy (forwarded `Origin`, dropped `Cookie`), the need to list the app origin in `ACPConfig.allowed_origins` or `ws_security.allowed_origins`, the `/api/mcp` WebMCP endpoint, and the streaming proxy [^aistudio-knowledge].
- [ ] `docs/usage/agent-protocols.md` — state in the AI Studio bullet that `VERTEBRA_URL` connects the web export's ACP WebSocket and MCP calls to a running Vertebra app, and that the app's origin goes in `ACPConfig.allowed_origins`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1, R2, R3, R4, R5 | `aistudio-acp-relay:t01` | Node-driven relay tests against a real `ACPMount` |
| R6, R7 | `aistudio-acp-relay:t02` | Node-driven proxy test plus App.tsx content check |
| R8 | `aistudio-acp-relay:t01`, `aistudio-acp-relay:t02` | Existing python-runtime export test stays green |
| R9 | `aistudio-acp-relay:t03` | `flow okf validate` and `make review-check` |

## 5. Implementation Plan

- [ ] aistudio-acp-relay:t01 — Relay ACP WebSocket upgrades in the generated server.ts (tasks/t01-acp-websocket-relay.md)
- [ ] aistudio-acp-relay:t02 — Point WebMCP at /api/mcp and stream the HTTP proxy with session headers (tasks/t02-mcp-proxy-streaming.md)
- [ ] aistudio-acp-relay:t03 — Update knowledge and usage docs and remove the limitation note (tasks/t03-knowledge-and-docs.md)

`t02` depends on `t01` because both edit the same template and test module; `t03` depends on both.
No Rust or `src/ts/` files change, so no `make dev` rebuild and no `make lint-ts` run is needed.

**Chapter / Phase Recovery Checkpoint** (`< 60s`):

```bash
uv run --no-sync ruff check src/py/vertebra/agent/aistudio/exporter.py src/py/tests/unit/agent/test_aistudio_export.py
uv run --no-sync ruff format --check src/py/vertebra/agent/aistudio/exporter.py src/py/tests/unit/agent/test_aistudio_export.py
uv run --no-sync mypy src/py/vertebra/agent/aistudio/exporter.py
uv run --no-sync pytest src/py/tests/unit/agent/test_aistudio_export.py -q --tb=short
make review-check
flow okf validate .agents/bundles
```

## 6. Current State & Remaining Plan Snapshot

- State: planned; no task has started.
- Next: `aistudio-acp-relay:t01`.
- Remaining: `t01`, `t02`, `t03`; documentation `[0/3 files documented]`.
- Open questions for the user are listed in `planner-notes.md`.

[^exporter]: `src/py/vertebra/agent/aistudio/exporter.py::export_aistudio_app` — Public exporter entry point; signature stays unchanged.
[^web-server-ts]: `src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts` — Generated `server.ts` with request handler, `proxyUpstream`, and no upgrade listener.
[^web-app-tsx]: `src/py/vertebra/agent/aistudio/exporter.py::_render_web_app_tsx` — Generated `App.tsx` opening `ACPClient` on `/api/acp` and registering WebMCP at the upstream MCP path.
[^python-app-py]: `src/py/vertebra/agent/aistudio/exporter.py::_render_python_app_py` — Python runtime app mounting ACP through `AgentPlugin`.
[^acp-mount]: `src/py/vertebra/agent/acp/routes.py::ACPMount` — WebSocket admission: Host allow-list, Origin same-origin check, optional `ws_security`.
[^acp-config]: `src/py/vertebra/agent/acp/models.py::ACPConfig` — `enable_http_transport` defaults to `False`.
[^origin-check]: `src/py/vertebra/agent/core/_validation.py::origin_allowed` — Accepts an `Origin` listed in `allowed_origins` or same-origin with `Host`; an absent `Origin` would bypass the list, so the relay forwards it.
[^ws-handshake]: `src/py/vertebra/framework/security/websocket.py::extract_websocket_handshake` — Requires exactly one allowed `Origin` before reading the connect token (`4403` otherwise).
[^ts-acp-client]: `src/ts/vertebra-client/src/acp.ts::ACPClient` — Browser ACP client built on `WebSocket` only.
[^ts-mcp-client]: `src/ts/vertebra-client/src/agent/mcp.ts::MCPClient` — Reads `mcp-session-id` from responses in session mode.
[^webmcp]: `src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools` — Sends tool calls to `manifest.mcpEndpoint`.
[^py-acp-client]: `src/py/vertebra/agent/acp/client.py::ACPClient` — `ACPClient.from_websocket` drives the relay in tests.
[^export-tests]: `src/py/tests/unit/agent/test_aistudio_export.py::test_export_aistudio_app_directory_and_zip_both_runtimes` — Canonical exporter tests.
[^mcp-limitations]: `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` — Holds the AI Studio relay limitation bullet.
[^aistudio-knowledge]: `.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md` — Section 3 describes the web runtime proxy.
[^node-upgrade]: Node.js `http` documentation — `'upgrade'` events on `http.Server` and `http.ClientRequest`.
[^node-strip-types]: Node.js TypeScript documentation — type stripping (`--experimental-strip-types` on 22.6+, default on 23.6+).
[^rfc6455]: RFC 6455 — WebSocket opening handshake headers relayed by the tunnel.
