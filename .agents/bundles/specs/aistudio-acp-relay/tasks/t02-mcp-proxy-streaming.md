---
type: Task
id: aistudio-acp-relay:t02
chapter_id: null
title: Point WebMCP at /api/mcp and stream the HTTP proxy with session headers
description: Route the generated frontend's WebMCP calls through the local /api/mcp proxy, forward MCP and ACP session headers both ways, stream upstream bodies, and abort upstream fetches on client disconnect.
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: [aistudio-acp-relay:t01]
read_set:
  - src/py/vertebra/agent/aistudio/exporter.py
  - src/py/tests/unit/agent/test_aistudio_export.py
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
files:
  - src/py/vertebra/agent/aistudio/exporter.py
tests:
  - src/py/tests/unit/agent/test_aistudio_export.py
estimated_loc: 120
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: web-server-ts
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts
    title: Generated server.ts proxyUpstream
  - id: web-app-tsx
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_web_app_tsx
    title: Generated App.tsx WebMCP registration
  - id: webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: WebMCP registration posting to manifest.mcpEndpoint
  - id: ts-mcp-client
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
    title: MCP client reading mcp-session-id from responses
tags: [agent, mcp, ai-studio, webmcp, bugfix]
---

# Task: Point WebMCP at /api/mcp and stream the HTTP proxy with session headers

## Objective & Scope Boundary

Fix the MCP half of the generated web project, which has the same defect class as ACP: the frontend cannot reach the live upstream.
This task covers spec requirements R6 and R7.
It does not change the WebSocket relay from `t01` or the mock payloads returned when `VERTEBRA_URL` is unset.

## Bounded Read Manifest

- `src/py/vertebra/agent/aistudio/exporter.py` — `_render_web_server_ts` (`proxyUpstream`), `_render_web_app_tsx`, `_render_web_bundle` [^web-server-ts] [^web-app-tsx].
- `src/py/tests/unit/agent/test_aistudio_export.py` — helpers added by `t01` (`_node_command`, `_serve_asgi`, `_run_generated_server`).
- `src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools` — `manifest.mcpEndpoint` resolution against the page origin [^webmcp].
- `src/ts/vertebra-client/src/agent/mcp.ts::MCPClient` — request and response session headers [^ts-mcp-client].

## Contracts & Edge Cases

- `_render_web_app_tsx(config: AIStudioExportConfig) -> str` drops the `inspected` parameter and the `MCP_PATH` constant. The manifest uses `mcpEndpoint: "/api/mcp"`. Update the call in `_render_web_bundle`.
- `proxyUpstream` (signature in spec Section 2.2) changes:
  - Request headers forwarded when present: `content-type`, `accept`, `mcp-protocol-version`, `mcp-session-id`, `acp-session-id`, `last-event-id`. Drive them from one lowercase name list instead of one `if` per header.
  - Create an `AbortController`, pass its `signal` to `fetch`, and abort on `res.on("close")` when the response has not finished.
  - Response headers copied when present: `content-type` (default `application/json`), `cache-control`, `mcp-session-id`, `mcp-protocol-version`, `acp-session-id`.
  - Stream the body with `Readable.fromWeb(upstream.body)` piped to `res`, importing `Readable` from `node:stream`. A `null` body ends the response with no content.
  - An upstream fetch error before headers are sent bubbles to the existing `500` handler. A stream error after headers are sent destroys `res`.
- The unset-`VERTEBRA_URL` branch keeps returning `fallbackPayload` with `200`.

## Test Matrix

| Test | Setup | Assertion |
| --- | --- | --- |
| `test_web_server_proxies_mcp_session_headers_and_streams_body` | `_serve_asgi` runs a raw ASGI app that records request headers. It answers `POST` to the source MCP path with `200`, `content-type: text/event-stream`, and `mcp-session-id: s-1`, sending the body in two chunks. Node runs with `VERTEBRA_URL` set. | `httpx` `POST /api/mcp` with `mcp-session-id: s-0` returns `200`, header `mcp-session-id == "s-1"`, `content-type` starting with `text/event-stream`, and the full two-chunk body. The upstream recorded `mcp-session-id == "s-0"` and saw no `cookie` header. |
| Existing both-runtimes test | Unchanged inputs | `src/App.tsx` contains `mcpEndpoint: "/api/mcp"` |

Skip the Node-driven test when `_node_command()` returns `None`. Do not mock the proxy or the exporter.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/aistudio/exporter.py src/py/tests/unit/agent/test_aistudio_export.py
uv run --no-sync ruff format --check src/py/vertebra/agent/aistudio/exporter.py src/py/tests/unit/agent/test_aistudio_export.py
uv run --no-sync mypy src/py/vertebra/agent/aistudio/exporter.py
uv run --no-sync pytest src/py/tests/unit/agent/test_aistudio_export.py -q --tb=short
```

## Acceptance Criteria

- Browser WebMCP tool calls target `/api/mcp` on the Node server.
- `mcp-session-id` and `acp-session-id` round-trip through the proxy, and SSE bodies arrive as a stream.
- Without `VERTEBRA_URL`, `/api/mcp` and `GET /api/acp` return the same mock payloads as before.
- All tests in the module pass, including the `t01` relay tests.

[^web-server-ts]: `src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts` — `proxyUpstream` buffers bodies and copies only `Content-Type` today.
[^web-app-tsx]: `src/py/vertebra/agent/aistudio/exporter.py::_render_web_app_tsx` — Registers WebMCP with the upstream MCP path today.
[^webmcp]: `src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools` — Resolves `mcpEndpoint` against the page and posts tool calls there.
[^ts-mcp-client]: `src/ts/vertebra-client/src/agent/mcp.ts::MCPClient` — Sends and reads `mcp-session-id` in session mode.
