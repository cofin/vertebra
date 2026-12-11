# Planner Notes: aistudio-acp-relay

## Files Written

- `spec.md`
- `tasks/t01-acp-websocket-relay.md`
- `tasks/t02-mcp-proxy-streaming.md`
- `tasks/t03-knowledge-and-docs.md`

## Task Summaries

- `aistudio-acp-relay:t01` — Add a Node built-in upgrade tunnel from `/api/acp` to `VERTEBRA_URL` plus the ACP path, lazy-load `@google/genai`, and forward the browser `Origin` to the upstream allow-list. Test it by running the generated `server.ts` under Node against a real `ACPMount` (about 300 LOC, `exporter.py` and its test module).
- `aistudio-acp-relay:t02` — Point WebMCP at `/api/mcp`, forward MCP and ACP session headers both ways, stream upstream bodies, and abort on disconnect (about 120 LOC, same files; depends on `t01`).
- `aistudio-acp-relay:t03` — Rewrite the AI Studio knowledge chapter and usage doc, and remove the limitation bullet with its source and footnote (about 30 LOC; depends on `t01` and `t02`).

## Root Spec Issues

None.

## Open Questions

1. **Scope of `t02`.** The brief asked for the ACP relay. The same review found that WebMCP posts to the upstream path (`/mcp`), which the Node server does not route, and that the proxy drops `mcp-session-id` and buffers SSE. The plan fixes both in `t02`. Drop `t02` if the user wants an ACP-only change.
2. **Origin forwarding (resolved).** The relay forwards the browser `Origin` unchanged and drops `Cookie`. The upstream `ACPMount` then applies `ACPConfig.allowed_origins` and `ws_security` origin-bound connect tokens as if the browser connected directly. Operators must add the AI Studio app origin to that allow-list, or the upstream refuses with `403`.
3. **Node-driven tests in the unit suite.** The relay tests start `node` and uvicorn as subprocesses and skip without Node 22.6 or later. They take about 1 to 2 seconds. Confirm they belong in `src/py/tests/unit/agent/test_aistudio_export.py` rather than under `src/py/tests/integration/`.
