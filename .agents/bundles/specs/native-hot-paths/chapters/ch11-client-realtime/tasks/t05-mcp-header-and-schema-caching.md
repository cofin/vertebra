---
type: Task
id: native-hot-paths:ch11:t05
chapter_id: ch11-client-realtime
title: MCP header and schema caching
description: Filter reserved MCP headers once per client, walk each tool schema once, and share one McpClient per WebMCP endpoint.
status: draft
state: completed
priority: medium
verification_strategy: unit
worksheet_format: compact
planning_quality: standard
planning_degraded_reason: null
depends_on: []
read_set:
  - src/ts/vertebra-client/src/agent/index.ts
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/telemetry.ts
  - src/ts/vertebra-client/tests/agent.test.ts
files:
  - src/ts/vertebra-client/src/agent/index.ts
  - src/ts/vertebra-client/src/webmcp.ts
tests:
  - src/ts/vertebra-client/tests/agent.test.ts
estimated_loc: 120
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 4
  - id: agent-ts
    resource: src/ts/vertebra-client/src/agent/index.ts
    title: MCP client request path
tags: [typescript-client, mcp, webmcp, caching]
---
# t05 — MCP header and schema caching

## Objective & Scope Boundary

An MCP call copies configured headers once, and a repeated WebMCP tool call reuses its client and its parsed schema headers. [^research] The task changes `McpClient` header and schema handling and the `execute` closure in `registerWebMCPTools`. It does not touch the SSE readers; t07 owns those. Use the ch01 names (`sessionMode`, `"stateless"`, `"session"`, `MCP_SESSION_NAMES`).

## Bounded Read Manifest

In `agent/index.ts` read the `McpClient` constructor, `requestHeaders`, `post`, `sendJsonRpc`, `rememberTools`, `refreshTool`, and `close`. [^agent-ts] In `webmcp.ts` read `registerWebMCPTools` from the `candidateTools` map to `dispose`. In `telemetry.ts` read `TraceContext.injectHeader`.

## Contracts & Edge Cases

`McpClient`:

- The constructor builds `configuredHeaders` and deletes `mcp-session-id`, `mcp-protocol-version`, `mcp-method`, `mcp-name`, and every `mcp-param-*` name there, once.
- `requestHeaders` makes one `new Headers(this.configuredHeaders)`, sets `authorization` from `tokenProvider`, sets `traceparent` to `TraceContext.injectHeader({}, this.traceContext).traceparent`, and returns that object.
- Add private `toolSchemas: Map<string, JsonObject>`. In `sendJsonRpc`, run `mcpParameterHeaders(options.inputSchema)` only when `toolSchemas.get(name)` is a different object, then store the schema reference.
- `rememberTools` and `refreshTool` delete the `toolSchemas` entry for each tool they overwrite or drop, so a server-side schema change wins.
- A schema that throws `McpClientError` is not stored, so the next call throws again.

`registerWebMCPTools`:

- Keep a `Map<string, McpClient>` per registration, keyed by resolved endpoint string, filled on first `execute`.
- The shared transport reads the signal from the request: `fetchFn(request.url, { method, headers, body, signal: request.signal })`.
- `execute` still passes `signal: activeSignal` and `inputSchema: descriptor.inputSchema` to `callTool`.
- `dispose` clears the map.

| Case | Behavior |
| --- | --- |
| Caller passes `Mcp-Method` or `Mcp-Param-X` in `headers` | Never sent, as today |
| Two tools on one endpoint | One `McpClient`; each tool has its own header declarations |
| Two concurrent calls with different abort signals | Each fetch receives its own signal; aborting one leaves the other running |
| Same tool name, new schema object | The schema is walked again |
| Tool with a per-tool `endpoint` | A second client for that endpoint |

## Test Matrix

All in `tests/agent.test.ts`.

| Test | Assertion |
| --- | --- |
| Reserved headers filtered | A client built with `headers: { "Mcp-Method": "x", "X-App": "1" }` sends `x-app` and the real `mcp-method` on two calls |
| Trace header | Each request carries a `traceparent`, and two requests carry different span ids |
| Schema walked once | Pass a schema whose `properties` is a `Proxy` counting `ownKeys` traps; three `callTool` calls with the same object count one walk; a new object counts a second |
| Invalid schema | Throws `McpClientError` on each of two calls |
| WebMCP shared client | Call one registered tool three times with a fake fetch; the `Mcp-Param-*` header from `x-mcp-header` is present each time and the schema walk counter is 1 |
| WebMCP abort isolation | Two concurrent `execute` calls with separate signals; abort one; the other resolves |

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/agent.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- The test matrix passes and the existing WebMCP confirmation and disposal tests pass unchanged.
- Measurement, run before and after from `src/ts/vertebra-client`:

```bash
bun -e 'import { McpClient } from "./src/agent/index.ts"; let walks = 0; const props = new Proxy({ q: { type: "string", "x-mcp-header": "Q" } }, { ownKeys(t) { walks++; return Reflect.ownKeys(t); } }); const schema = { type: "object", properties: props }; const c = new McpClient({ baseUrl: "http://x", headers: { a: "1", b: "2", c: "3" }, transport: async () => Response.json({ jsonrpc: "2.0", id: null, result: {} }) }); const t0 = performance.now(); for (let i = 0; i < 2000; i++) { try { await c.callTool("t", { q: "v" }, { inputSchema: schema }); } catch {} } console.log("ms:", (performance.now() - t0).toFixed(1), "schema walks:", walks);'
```

Before the change the script prints 2000 schema walks. After the change it prints 1 and a lower time. The calls reject on the mismatched response id, which the script ignores.

- Measured: before pending, after pending.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 4.
[^agent-ts]: [`agent/index.ts`](../../../../../../../src/ts/vertebra-client/src/agent/index.ts).

## Notes & Discoveries

- Measurement (acceptance script, three runs each, Bun on darwin): before 57.3, 52.3, 52.0 ms with 2000 schema walks; after 33.9, 35.4, 34.9 ms with 1 schema walk.
- `TraceContext.injectHeader` returns `Record<string, string>`, so `.traceparent` types as `string | undefined` under `noUncheckedIndexedAccess`. `requestHeaders` destructures it and sets the header behind a truthiness guard.
- The shared WebMCP transport passes `request.signal`, which is the `Request`'s own signal following the caller's signal. `fetchImpl` no longer receives the caller's `AbortSignal` object by identity. The existing test `registerWebMCPTools prioritizes document.modelContext, forwards signal, isolates errors, and supports HMR disposal` asserted `toBe(execAbort.signal)`; that one assertion now checks that the captured signal is live and aborts when `execAbort` aborts. The confirmation and browser-`registerTool` tests are unchanged.
- The per-registration client map keys on `new URL(endpoint, globalThis.location?.href).href`, the same resolution `McpClient` applies to `endpoint`.
