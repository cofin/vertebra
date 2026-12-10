---
type: Task
id: "ch04-build-pipeline-and-webmcp:t09"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Implement WebMCP -32003 confirmation loop, ./csrf fallback subpath, and bundle sync"
description: "Add server confirmation challenge handling, CSRF decision POST, single token retry, cross-realm signal bridging in webmcp.ts, export new types in index.ts, add ./csrf to _FALLBACK_CLIENT_SUBPATHS, and sync _js/bundle via make ts-build."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch04-build-pipeline-and-webmcp:t08"
read_set:
  - "src/ts/vertebra-client/src/webmcp.ts:1-357"
  - "src/ts/vertebra-client/src/index.ts:90-111"
  - "src/py/vertebra/build/_import_map.py:15-61"
  - "src/py/vertebra/agent/mcp/_core/tools.py:1070-1114"
  - "src/py/vertebra/agent/controller.py:105-110"
  - "src/py/vertebra/agent/controller.py:299-318"
  - "src/py/vertebra/agent/controller.py:426-443"
  - "src/ts/vertebra-client/tests/agent/mcp.test.ts:710-750"
files:
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/index.ts
  - src/py/vertebra/build/_import_map.py
tests:
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
  - src/py/tests/unit/build/test_import_map.py
estimated_loc: 235
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-webmcp
    resource: src/ts/vertebra-client/src/webmcp.ts
    title: "TypeScript WebMCP registration and tool dispatch"
  - id: src-ts-index
    resource: src/ts/vertebra-client/src/index.ts
    title: "Root @vertebra/client exports"
  - id: src-import-map
    resource: src/py/vertebra/build/_import_map.py
    title: "Import map generator and fallback client subpaths"
  - id: src-mcp-tools
    resource: src/py/vertebra/agent/mcp/_core/tools.py
    title: "Server MCP confirmation challenge and token verification"
  - id: src-agent-controller
    resource: src/py/vertebra/agent/controller.py
    title: "AgentChatController confirmation decision endpoint"
tags:
  - typescript
  - webmcp
  - csrf
  - bundle-sync
completed_at: 2026-12-09T23:13:19Z
blocked_reason: null
---

# Task t09: Implement WebMCP `-32003` Confirmation Loop, `./csrf` Fallback Subpath, and Bundle Sync

## Objective & Scope Boundary

Complete issue `#310` across `src/ts/vertebra-client/src/webmcp.ts` [^src-webmcp], `src/ts/vertebra-client/src/index.ts` [^src-ts-index], and `src/py/vertebra/build/_import_map.py` [^src-import-map]. Implement server `-32003` confirmation challenge handling with CSRF-protected approval/rejection and single token-authenticated retry, bridge cross-realm `AbortSignal` instances, restore `./csrf` in `_FALLBACK_CLIENT_SUBPATHS`, and run `make ts-build` to sync `src/py/vertebra/server/_js/bundle/`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/webmcp.ts:1-357`: Inspect `RegisterWebMCPOptions`, `resolveConfirmation`, `createMcpClientResolver`, `buildCandidateTool`, and `registerWebMCPTools`.
- `src/ts/vertebra-client/src/index.ts:90-111`: Inspect WebMCP root re-exports.
- `src/py/vertebra/build/_import_map.py:15-61`: Inspect `_FALLBACK_CLIENT_SUBPATHS` and `load_client_subpaths`.
- `src/py/vertebra/agent/mcp/_core/tools.py:1070-1114`: Inspect `-32003` error shape (`data.confirmationToken`) and `_meta["vertebra/confirmationToken"]`.
- `src/py/vertebra/agent/controller.py:105-110`, `299-318`, `426-443`: Inspect `POST /agent/confirmations/{token}` and `ConfirmationDecisionRequest` (`decision: "approve" | "reject"`, `forbid_unknown_fields=True`).
- `src/ts/vertebra-client/tests/agent/mcp.test.ts:710-750`: Inspect custom `fetchImpl` signal forwarding expectations.

## Symbol & Signature Contracts

Update `src/ts/vertebra-client/src/webmcp.ts` [^src-webmcp]:

- Export types:
  - `export type WebMCPConfirmationMode = "auto" | "client" | "server";`
  - Extend `WebMCPConfirmationRequest` with optional `readonly confirmationToken?: string;` and `readonly reason?: string;`.
  - Export `WebMCPConfirmationDecisionContext` (`token`, `decision: "approve" | "reject"`, `tool`, `args`, `endpoint`, `signal?`, `reason?`) and `type WebMCPConfirmationApprover = (context: WebMCPConfirmationDecisionContext) => void | Promise<void>;`.
- Extend `RegisterWebMCPOptions`:
  - `confirmationEndpoint?: string;` (defaults to `"/agent/confirmations/{token}"`)
  - `confirmationMode?: WebMCPConfirmationMode;` (defaults to `"auto"`)
  - `csrf?: CsrfFetchOptions | false;` (defaults to using `csrfFetch` with `fetch: fetchFn`)
  - `approveConfirmation?: WebMCPConfirmationApprover;`
- Validate `confirmationMode` in `registerWebMCPTools`: reject values outside `"auto" | "client" | "server"` with `TypeError`.
- Add cross-realm-safe fetch helper `fetchWithCrossRealmSignal(fetchFn, input, init, signal)`:
  - Call `assertNotAborted(signal)` before invoking `fetchFn`.
  - Strip `signal` from `init` and wrap with `raceWithAbort(..., signal)` only when `signal !== undefined && fetchFn === globalThis.fetch && !isRequestCompatibleSignal(signal)`.
  - Preserve `init.signal` whenever a custom `fetchImpl` is provided (`fetchFn !== globalThis.fetch`) so custom fetch tests (`src/ts/vertebra-client/tests/agent/mcp.test.ts:719-728`) keep receiving `init.signal`.
- Update `loadWebMCPManifest` (`src/ts/vertebra-client/src/webmcp.ts:136-140`) to route manifest fetches through `fetchWithCrossRealmSignal(fetchFn, url, { method: "GET", headers }, resolvedOptions.signal)`.
- Update `forwardAbort(source: AbortSignal, target: AbortController): () => void` to return a cleanup function that detaches its `"abort"` listener.
- In `buildCandidateTool` execution:
  - Create a per-call `AbortController` bridged from both `toolController.signal` (disposal) and `execOptions?.signal` (caller abort) via `forwardAbort`, and invoke both cleanup functions in a `try { ... } finally { ... }` block so listeners never leak.
  - Mode `"client"`: run pre-call `resolveConfirmation` only when `descriptor.requiresConfirmation === true`; never catch `-32003`.
  - Mode `"server"`: skip pre-call prompt; catch `-32003` [^src-mcp-tools] with non-empty string `error.data.confirmationToken`, prompt once via `resolveConfirmation(..., { confirmationToken, reason: error.message })`, submit decision, and on approval retry once with `meta: { "vertebra/confirmationToken": token }`.
  - Mode `"auto"` (default):
    - When `descriptor.requiresConfirmation === true`, run pre-call `resolveConfirmation` once before calling `MCPClient.callTool`; if declined, throw `"WebMCP tool call '<name>' cancelled: user confirmation declined"` with zero network requests; if approved, mark `alreadyConfirmed = true`.
    - When `MCPClient.callTool` throws `MCPClientError` with `code === -32003` and non-empty string `data.confirmationToken` [^src-mcp-tools]:
      - If `!alreadyConfirmed`, prompt once via `resolveConfirmation(..., { confirmationToken, reason: error.message })`.
      - If approved (either pre-confirmed or newly approved): submit decision `"approve"` and retry `MCPClient.callTool` exactly once with `meta: { "vertebra/confirmationToken": token }`.
      - If declined: best-effort submit decision `"reject"` (ignoring network/HTTP errors on the reject notification) and throw `"WebMCP tool call '<name>' cancelled: user confirmation declined"`.
- Decision submission helper `submitConfirmationDecision(...)`:
  - Expand `confirmationEndpoint` by replacing `{token}` with `encodeURIComponent(token)`. When `{token}` is absent, strip trailing slashes (`template.replace(/\/+$/, "")`) before appending `/${encodeURIComponent(token)}` so `/agent/confirmations/` never produces a double slash against `AgentChatController` [^src-agent-controller].
  - Keep a single-slash relative `confirmationEndpoint` as a single-slash relative URL when targeting the current origin (`globalThis.location` is present or `mcpEndpoint` is relative) so `csrfFetch` treats it as same-origin. Resolve relative `confirmationEndpoint` against an absolute `mcpEndpoint` only when `globalThis.location` is absent and `mcpEndpoint` is absolute `http:`/`https:`.
  - Note: absolute cross-origin or headless confirmation URLs require matching `globalThis.location` or `csrf.trustedOrigins` for `csrfFetch` to inject `x-csrf-token`.
  - When `resolvedOptions.approveConfirmation` is set, call it with `{ token, decision, tool: descriptor, args: normalizedArgs, endpoint: confirmationUrl, signal: callSignal, ...(reason !== undefined ? { reason } : {}) }`, forwarding `reason` (`error.message`).
  - Otherwise `POST` `JSON.stringify({ decision })` (only `decision`, respecting `ConfirmationDecisionRequest` `forbid_unknown_fields=True` [^src-agent-controller]) with `{ "Content-Type": "application/json", Accept: "application/json", ...(resolvedOptions.headers ?? {}) }`. Route through `csrfFetch` (with `fetch: fetchFn` and any `CsrfFetchOptions`) unless `resolvedOptions.csrf === false` (which routes through `fetchWithCrossRealmSignal`).
  - On `"approve"`, if `!response.ok`, throw `new MCPClientError(\`Failed to submit WebMCP confirmation decision: HTTP ${response.status}\`, { status: response.status })`.
- Update `createMcpClientResolver`:
  - Accept `(request, signal)` in `MCPClient` `transport` and route through `fetchWithCrossRealmSignal(fetchFn, request.url, { method, headers, body }, signal ?? request.signal)`.
- In `registerWebMCPTools` disposal, detach the `dispose` listener from `resolvedOptions.signal` when `dispose()` runs early.

Update `src/ts/vertebra-client/src/index.ts` [^src-ts-index]:

- Re-export `WebMCPConfirmationApprover`, `WebMCPConfirmationDecisionContext`, `WebMCPConfirmationHandler`, `WebMCPConfirmationMode`, and `WebMCPConfirmationRequest` from `./webmcp`.

Update `src/py/vertebra/build/_import_map.py` [^src-import-map]:

- Add `("./csrf", "./csrf.js", "./csrf.d.ts"),` to `_FALLBACK_CLIENT_SUBPATHS` immediately after `(".", "./index.js", "./index.d.ts"),` to match `src/ts/vertebra-client/package.json`.

Run `make ts-build` after edits to rebuild `src/ts/vertebra-client/dist/` and sync `src/py/vertebra/server/_js/bundle/`.

## Edge Cases & Error Semantics

- No double prompt: in `"auto"` mode when `requiresConfirmation: true` and the server returns `-32003`, `onConfirm` is invoked exactly once, then `POST` approval and retry run automatically.
- No infinite retry loop: if the single retry still returns `-32003`, rethrow `MCPClientError` immediately without prompting or posting a second time.
- Malformed `-32003` errors missing a non-empty string `data.confirmationToken` rethrow the original `MCPClientError` without invoking `onConfirm` or posting.
- Failed approval `POST` (for example HTTP `403` or `404`) aborts before retrying `callTool` and throws `MCPClientError` with `status`.
- `csrf: false` bypasses `csrfFetch` and calls `fetchWithCrossRealmSignal`. Default CSRF behavior injects `x-csrf-token` for single-slash relative current-origin URLs and for absolute URLs matching `globalThis.location` or `csrf.trustedOrigins`, while withholding tokens on untrusted origins.
- Trailing slashes on `confirmationEndpoint` without `{token}` (such as `"/agent/confirmations/"`) strip cleanly to a single slash before the encoded token.
- Both `node` and synthetic non-`instanceof` `AbortSignal` instances cancel manifest fetches, confirmation POSTs, and tool calls without throwing `TypeError` or leaking listeners, while custom `fetchImpl` continues receiving `init.signal`.

## Public-Seam Test Blueprint

- `src/ts/vertebra-client/tests/agent/mcp.test.ts`:
  - Test `"auto"` mode when `requiresConfirmation` is absent and the server returns `-32003`: prompt once with `confirmationToken` and `reason`, post `{"decision":"approve"}` with `x-csrf-token`, retry once with `_meta["vertebra/confirmationToken"]`, and return the tool result. Cover both a relative same-origin endpoint with `globalThis.location` and a headless absolute endpoint with `csrf: { trustedOrigins: [...] }`.
  - Test headless absolute confirmation URL without matching `globalThis.location` or `csrf.trustedOrigins` omits `x-csrf-token` fail-closed.
  - Test trailing-slash base `confirmationEndpoint: "/agent/confirmations/"` without `{token}` posts to `/agent/confirmations/<encoded-token>` with a single slash.
  - Test `"auto"` mode when `requiresConfirmation: true` and server returns `-32003`: asserts `onConfirm` call count is `1` (no double prompt), approval `POST` succeeds, and single retry succeeds.
  - Test decline on `-32003`: posts `{"decision":"reject"}` and rejects with cancellation error without retrying `callTool`.
  - Test repeated `-32003` on retry: rejects after 1 retry with `MCPClientError` (`code === -32003`) and makes no third call.
  - Test `"client"` mode (ignores `-32003`), `"server"` mode (skips pre-call prompt even when `requiresConfirmation: true`), custom `confirmationEndpoint`, `csrf: false`, `approveConfirmation` callback (verifying `reason` is forwarded), and malformed `-32003` without `confirmationToken`.
  - Test synthetic non-`instanceof` `AbortSignal` passed to `registerWebMCPTools` (manifest fetch and disposal) and `tool.execute`, verifying abort propagation, listener cleanup across repeated calls, and custom `fetchImpl` still receiving `init.signal`.
- `src/py/tests/unit/build/test_import_map.py`:
  - Add a test asserting `_FALLBACK_CLIENT_SUBPATHS` matches `src/ts/vertebra-client/package.json` `exports` (including `"./csrf"`), and that `sync_wheel_client` copies `csrf.js` and `csrf.d.ts`.

## Verification

```bash
make ts-build
make lint-ts
make ts-test
uv run --no-sync pytest src/py/tests/unit/build/test_import_map.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/_import_map.py src/py/tests/unit/build/test_import_map.py
uv run --no-sync mypy src/py/vertebra/build/_import_map.py src/py/tests/unit/build/test_import_map.py
```

## Acceptance Criteria

- [ ] `registerWebMCPTools` supports `confirmationEndpoint`, `confirmationMode`, `csrf`, and `approveConfirmation`, handles `-32003` challenges without double prompts or infinite loops, and bridges cross-realm `AbortSignal` instances.
- [ ] `src/ts/vertebra-client/src/index.ts` re-exports all public WebMCP confirmation types.
- [ ] `_FALLBACK_CLIENT_SUBPATHS` includes `("./csrf", "./csrf.js", "./csrf.d.ts")` and `make ts-build` syncs `src/py/vertebra/server/_js/bundle/` cleanly.
- [ ] `make lint-ts`, `make ts-test`, `test_import_map.py`, Ruff, and Mypy pass cleanly.

## Notes & Discoveries

Keep helper functions in `webmcp.ts` modular so Biome's `noExcessiveCognitiveComplexity <= 25` check passes cleanly.

[^src-webmcp]: `src/ts/vertebra-client/src/webmcp.ts` — TypeScript WebMCP registration and tool dispatch.
[^src-ts-index]: `src/ts/vertebra-client/src/index.ts` — Root @vertebra/client exports.
[^src-import-map]: `src/py/vertebra/build/_import_map.py` — Import map generator and fallback client subpaths.
[^src-mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py` — Server MCP confirmation challenge and token verification.
[^src-agent-controller]: `src/py/vertebra/agent/controller.py` — AgentChatController confirmation decision endpoint.
