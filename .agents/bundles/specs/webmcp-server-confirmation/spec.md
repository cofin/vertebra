---
type: Spec
flow_id: webmcp-server-confirmation
title: WebMCP Server Confirmation Challenge Completion
description: Finish the browser WebMCP server confirmation loop with handler context, a typed decline error, manifest-advertised confirmation endpoints, and real jsdom coverage.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: webmcp-server-confirmation:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-310
    resource: https://github.com/cofin/vertebra/issues/310
    title: WebMCP server confirmation challenge-approval-retry loop request
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: Browser WebMCP registration and confirmation loop
  - id: ts-mcp-client
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
    title: TypeScript MCP client, callTool meta forwarding, and Request construction
  - id: ts-mcp-protocol
    resource: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::isRequestCompatibleSignal
    title: Cross-realm AbortSignal probe and confirmation protocol constants
  - id: ts-csrf
    resource: repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch
    title: CSRF token reader and fetch wrapper
  - id: ts-sync-bundle
    resource: repo:src/ts/vertebra-client/scripts/sync-bundle.mjs
    title: Copies built dist into the gitignored Python wheel bundle
  - id: ts-mcp-tests
    resource: repo:src/ts/vertebra-client/tests/agent/mcp.test.ts
    title: MCP client and WebMCP Vitest suite (node environment)
  - id: py-gate
    resource: repo:src/py/vertebra/agent/confirmation.py::ConfirmationGate
    title: Single-use owner- and argument-bound confirmation tickets
  - id: py-tool-handlers
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py::ToolHandlers
    title: MCP tools/call confirmation enforcement and -32003 challenge payload
  - id: py-controller
    resource: repo:src/py/vertebra/agent/controller.py::AgentChatController
    title: Confirmation decision HTTP route and decide_confirmation
  - id: py-decision
    resource: repo:src/py/vertebra/agent/controller.py::ConfirmationDecisionRequest
    title: Strict confirmation decision request body
  - id: py-webmcp
    resource: repo:src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig
    title: WebMCP manifest configuration and builder
  - id: py-plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: AgentPlugin MCP config wiring and agent chat routes
  - id: py-plugin-tests
    resource: repo:src/py/tests/unit/agent/test_plugin.py::test_agent_plugin_mcp_confirmation_uses_runtime_gate
    title: Server-side confirmation round trip through the shared runtime gate
  - id: kb-subpaths
    resource: repo:.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
    title: Client SDK root exports, subpaths, and build entries
  - id: kb-agent
    resource: repo:.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
    title: MCP and A2A protocol harness
tags: [webmcp, typescript-client, confirmation, mcp, csrf, agent]
---

# WebMCP Server Confirmation Challenge Completion

<!-- truth: start -->
- The `-32003` challenge, approve, and single retry loop already ships in `registerWebMCPTools`; this spec closes the remaining gaps from issue #310.
- `onConfirm` receives the call `signal` and the browser's `requestUserInteraction` for client pre-prompts and server challenges.
- Every declined confirmation throws the exported `WebMCPConfirmationDeclinedError`; its message text stays the same as today.
- `WebMCPManifest.confirmationEndpoint` lets the server advertise the decision route; precedence is option, then manifest, then `/agent/confirmations/{token}`.
- A manifest-advertised relative endpoint resolves against the manifest URL and is exempt from the default-endpoint cross-origin refusal.
- Python `WebMCPConfig.confirmation_endpoint` emits `confirmationEndpoint` (JSON `null` when unset).
- `AgentPlugin` fills `{agent_base_path}/confirmations/{token}` when it builds the MCP config with WebMCP enabled and no explicit endpoint.
- A new jsdom-environment Vitest file proves approve and reject round trips with signals from `globalThis.jsdom.window.AbortController`, jsdom `location`, and `document.cookie` CSRF forwarding.
- Vitest 5.1.2 keeps Node's `AbortController` on `globalThis` under jsdom, so the suite asserts `isRequestCompatibleSignal(signal) === false` before each round trip.
- `jsdom` joins `devDependencies`; runtime dependencies stay empty.
- `src/py/vertebra/server/_js/bundle/webmcp.js` is gitignored build output from `bun run build`; edit TypeScript sources only.
- The server wire contract is unchanged: decision bodies are exactly `{"decision": "approve"}` or `{"decision": "reject"}`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #310[^issue-310] asks `registerWebMCPTools` to complete Vertebra's server-enforced confirmation loop without a custom `fetchImpl` interceptor.
Most of that loop exists today in `webmcp.ts`[^ts-webmcp].
Four gaps remain:

1. `onConfirm` cannot reach the browser agent's `requestUserInteraction` or the call's abort signal, so a custom dialog cannot follow the WebMCP user-activation model or close on abort.
2. Declines throw a plain `Error`, so callers can only tell a decline from a failure by matching message text.
3. The confirmation route is hardcoded to `/agent/confirmations/{token}`; a custom `agent_base_path` or a cross-origin MCP endpoint needs manual `confirmationEndpoint` wiring.
4. The cross-realm signal handling is tested only with synthetic `EventTarget` signals under the `node` environment; no test uses a real jsdom-realm signal. Vitest 5.1.2 leaves Node's `AbortController` on `globalThis` under jsdom, so a jsdom-realm signal must come from `globalThis.jsdom.window.AbortController`.

Objective: close all four gaps while keeping the existing wire contract and test suite green.

### 1.2 Upstream Execution Baseline

The issue describes `vertebra` `0.11.0`. The code at `HEAD` disagrees with it, and this spec follows the code:

| Issue claim | Current code |
| --- | --- |
| Only client-side `requiresConfirmation` gating exists | `executeCandidateTool` handles `-32003`, prompts once, posts the decision, and retries once with `_meta["vertebra/confirmationToken"]`[^ts-webmcp] |
| No `confirmationEndpoint`, `csrf`, `approveConfirmation`, or `confirmationMode` | All four options exist on `RegisterWebMCPOptions`; `csrfFetch` wraps the decision `POST` by default[^ts-csrf] |
| Rejection is not reported | Declines post `{"decision": "reject"}` best-effort and throw a cancellation error |
| Cross-realm `AbortSignal` errors | `fetchWithCrossRealmSignal`, `combineCallSignals`, and `MCPClient.dispatchPost` strip or race incompatible signals[^ts-mcp-protocol][^ts-mcp-client] |
| Edit `server/_js/bundle/webmcp.js` | That directory is gitignored. `bun run build` runs `tsup`, then `scripts/sync-bundle.mjs` copies `dist/` into it[^ts-sync-bundle] |

The node-environment suite covers approval, rejection, CSRF forwarding, `csrf: false`, `approveConfirmation`, modes, the single-retry guard, and synthetic cross-realm signals[^ts-mcp-tests].
The server side of the loop is covered by `test_agent_plugin_mcp_confirmation_uses_runtime_gate`[^py-plugin-tests].

Verified server wire contract:

| Step | Shape |
| --- | --- |
| Challenge (`tools/call` error) | `{"code": -32003, "message": "Tool '<name>' requires confirmation", "data": {"confirmationToken": "<token>", "tool": "<name>"}}`[^py-tool-handlers] |
| Decision request | `POST {agent_base_path}/confirmations/{token}` with body `{"decision": "approve" \| "reject", "reason"?: string}`; unknown fields return `400`[^py-decision] |
| Decision response | `200 {"status": "ok", "decision": ..., "token": ...}`; `404 {"error": "not_found", ...}` for unknown, expired, non-pending, or wrong-owner tickets[^py-controller] |
| Retry | `tools/call` with `params._meta["vertebra/confirmationToken"]`; the ticket is single use and bound to tool name, arguments, and caller owner, with a `600` second default TTL[^py-gate] |
| Elicitation path | When the client advertises form elicitation, the server prefers elicitation or a continuation over `-32003`; that path goes through `inputHandlers`, not this loop |

`AgentPlugin` passes `runtime.confirmation_gate` to both the MCP core and the chat controller, so one gate issues and approves tickets[^py-plugin].

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| WebMCP registration | `src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools` | Public `./webmcp` subpath; in-process | `docs/reference/typescript-client.md`, `domains/frontend/bundler-and-client-sdk.md` |
| MCP client | `src/ts/vertebra-client/src/agent/mcp.ts::MCPClient` | Collaborator, unchanged; `fetchImpl` is the external boundary | None |
| Signal helpers | `src/ts/vertebra-client/src/agent/mcp_protocol.ts::isRequestCompatibleSignal` | Internal; touched only if jsdom exposes a defect | None |
| CSRF | `src/ts/vertebra-client/src/csrf.ts::csrfFetch` | Public `./csrf`; reads `document.cookie`; touched only if jsdom exposes a defect | None |
| Manifest builder | `src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig` | Public Python config and wire manifest | `docs/usage/a2a-and-workflows.md`, `domains/agent/mcp-and-a2a-protocol-harness.md` |
| Plugin wiring | `src/py/vertebra/agent/plugin.py::AgentPlugin` | Public plugin; owns `agent_base_path` | `domains/agent/mcp-and-a2a-protocol-harness.md` |
| Server contract | `confirmation.py`, `controller.py`, `mcp/_core/tools.py` | Remote-owned; read only | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `patterns/typescript/client-and-adapter-subpaths.md`: root and subpath exports stay in lockstep; the new error class is exported from `./webmcp` and the root barrel[^kb-subpaths].
- `domains/agent/mcp-and-a2a-protocol-harness.md`: `ConfirmationGate` single-use ticket rules and WebMCP manifest projection[^kb-agent].
- `domains/frontend/bundler-and-client-sdk.md` and `domains/frontend/client-and-packaging-limitations.md`: current WebMCP confirmation descriptions.
- `testing/polyglot-test-matrix.md`: Vitest suite layout.
- Skill `.agents/skills/typescript-client/SKILL.md`: zero runtime dependencies, `sideEffects: false`, no import-time side effects.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1**: `onConfirm` receives `signal` (the combined call signal) and `requestUserInteraction` (when the browser supplies it) for client pre-prompts and server challenges.
- **R2**: Every declined confirmation throws `WebMCPConfirmationDeclinedError`. It carries `tool` and, for server challenges, `confirmationToken`. The message stays `WebMCP tool call '<name>' cancelled: user confirmation declined`. The best-effort reject `POST` is unchanged.
- **R3**: `WebMCPManifest.confirmationEndpoint` is read when it is a non-empty string. Precedence: `options.confirmationEndpoint`, then the manifest value, then `/agent/confirmations/{token}`.
- **R4**: A manifest-advertised endpoint counts as server-declared. A relative value resolves against the absolute manifest URL when the manifest was fetched. It bypasses the cross-origin refusal that guards the default endpoint.
- **R5**: Python `WebMCPConfig.confirmation_endpoint: str | None` is emitted as manifest `confirmationEndpoint`.
- **R6**: `AgentPlugin` sets `confirmation_endpoint` to `{agent_base_path}/confirmations/{token}` when it builds the MCP config from `MCPConfig` with a `WebMCPConfig` and no explicit endpoint. A pre-built `MCPServer` keeps its own config.
- **R7**: A jsdom-environment Vitest file runs approve and reject round trips with signals built from `globalThis.jsdom.window.AbortController`, jsdom `location`, and a `vtb_csrf` cookie. It first asserts `isRequestCompatibleSignal(signal)` is `false`, so a Vitest change that removes the realm split fails loudly. It then asserts the CSRF header, the decision bodies, the `_meta` retry, and the absence of cross-realm `TypeError`s.
- **R8**: Docs and knowledge chapters describe the handler context, the decline error, and endpoint discovery.

### 2.2 TypeScript Contracts (`src/ts/vertebra-client/src/webmcp.ts`)

```typescript
export interface WebMCPManifest {
  protocolVersion: string;
  mcpEndpoint: string;
  confirmationEndpoint?: string | null;
  tools: WebMCPToolDescriptor[];
}

export interface WebMCPConfirmationRequest {
  readonly tool: WebMCPToolDescriptor;
  readonly args: Record<string, unknown>;
  readonly confirmationToken?: string;
  readonly reason?: string;
  readonly signal?: AbortSignal;
  readonly requestUserInteraction?: BrowserModelContextExecuteOptions["requestUserInteraction"];
}

/** Thrown when the user, or a missing confirmation UI, declines a WebMCP tool call. */
export class WebMCPConfirmationDeclinedError extends Error {
  readonly tool: string;
  readonly confirmationToken?: string;

  constructor(tool: string, confirmationToken?: string) {
    super(`WebMCP tool call '${tool}' cancelled: user confirmation declined`);
    this.name = "WebMCPConfirmationDeclinedError";
    this.tool = tool;
    this.confirmationToken = confirmationToken;
  }
}
```

`src/index.ts` re-exports `WebMCPConfirmationDeclinedError` next to the other `./webmcp` exports.
The `confirmationEndpoint` option keeps its current type. The default prompt path (`globalThis.confirm` wrapped by `requestUserInteraction`) is unchanged.

### 2.3 Python Contracts (`src/py/vertebra/agent/mcp/webmcp.py`, `src/py/vertebra/agent/plugin.py`)

```python
class WebMCPConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for browser WebMCP (navigator.modelContext) tool advertisement."""

    enabled: bool = True
    manifest_path: str = "/.well-known/webmcp.json"
    mcp_endpoint: str = "/mcp"
    confirmation_endpoint: str | None = None
    """Confirmation decision route template advertised to browser tools; `{token}` marks the challenge token."""


class WebMCPManifest(
    msgspec.Struct,
    frozen=True,
    gc=False,
    kw_only=True,
    rename={
        "protocol_version": "protocolVersion",
        "mcp_endpoint": "mcpEndpoint",
        "confirmation_endpoint": "confirmationEndpoint",
    },
):
    """Discovery payload served at /.well-known/webmcp.json."""

    protocol_version: str = MCP_PROTOCOL_VERSION
    mcp_endpoint: str = "/mcp"
    confirmation_endpoint: str | None = None
    """Confirmation decision route template, or `None` when the server advertises none."""
    tools: tuple[WebMCPToolDescriptor, ...] = ()


def _advertise_confirmation_endpoint(config: MCPConfig, agent_base_path: str) -> MCPConfig:
    """Return ``config`` with its WebMCP manifest naming the agent confirmation route.

    Args:
        config: MCP configuration supplied to ``AgentPluginConfig.mcp``.
        agent_base_path: Prefix of the mounted agent chat routes.

    Returns:
        ``config`` unchanged when WebMCP is disabled or already names an endpoint; otherwise a copy
        whose ``webmcp.confirmation_endpoint`` is ``{agent_base_path}/confirmations/{token}``.
    """
```

`build_webmcp_manifest` passes `cfg.confirmation_endpoint` into `WebMCPManifest`[^py-webmcp].
`AgentPlugin.__init__` applies `_advertise_confirmation_endpoint` in the `MCPConfig` branch before it constructs `MCPCore`.

### 2.4 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Browser agent | `BrowserModelContextTool.execute(args, { signal, requestUserInteraction })` | `executeCandidateTool` |
| `executeCandidateTool` | `resolveConfirmation` | `onConfirm` (now with `signal`, `requestUserInteraction`) or `globalThis.confirm` |
| `executeCandidateTool` | `MCPClient.callTool` | `fetchImpl` -> `POST /mcp` -> `ToolHandlers._enforce_tool_confirmation` -> `ConfirmationGate.request_confirmation` |
| `handleConfirmationChallenge` | `submitConfirmationDecision` | `csrfFetch` or `approveConfirmation` -> `POST .../confirmations/{token}` -> `AgentChatController.decide_confirmation` -> `ConfirmationGate.approve` / `reject` |
| `handleConfirmationChallenge` | `MCPClient.callTool(..., { meta })` | `ConfirmationGate.consume_call_approval` |
| `registerWebMCPTools` | `loadWebMCPManifest` | `manifest.confirmationEndpoint` and the absolute manifest URL |
| `AgentPlugin.__init__` | `_advertise_confirmation_endpoint` | `MCPCore` -> `MCPHttpHandler.webmcp` -> `build_webmcp_manifest` |

### 2.5 Edge-Case & Failure-Mode Matrix

| Case | Behavior |
| --- | --- |
| Option and manifest both set | Option wins; it is explicit for the cross-origin check |
| Manifest value absent, `null`, or empty | Default `/agent/confirmations/{token}` with the existing cross-origin refusal |
| Manifest value relative, manifest fetched from `manifestUrl` | Expand `{token}` first, then resolve against `new URL(manifestUrl, location?.href)`; expanding first keeps `{` and `}` from being percent-encoded |
| Manifest value relative, manifest passed inline | Treated like an explicit option and resolved exactly as today |
| Manifest value absolute | Used as-is after token expansion |
| Default endpoint with a cross-origin MCP endpoint | `MCPClientError` refusal, unchanged |
| User declines a client pre-prompt | `WebMCPConfirmationDeclinedError` without a token; no server call |
| User declines a server challenge | Best-effort reject `POST` (errors swallowed), then `WebMCPConfirmationDeclinedError` with `confirmationToken`; no retry |
| No `onConfirm` and no `globalThis.confirm` | Fails closed with `WebMCPConfirmationDeclinedError` |
| Call aborted while `onConfirm` is open, then `onConfirm` returns `true` | `onConfirm` sees `signal.aborted`; the approve path's `assertNotAborted` throws the abort reason; no decision `POST` |
| Call aborted while `onConfirm` is open, then `onConfirm` returns `false` | The reject path's `assertNotAborted` throws inside the swallowing `try`; the caller gets `WebMCPConfirmationDeclinedError`; no decision `POST` |
| Approve `POST` returns non-2xx | `MCPClientError` with `status`; no retry, unchanged |
| Retry returns `-32003` again | That `MCPClientError` surfaces; no second prompt, unchanged |
| `-32003` without `confirmationToken` (elicitation decline) | Original `MCPClientError` rethrown, unchanged |
| `confirmationMode: "client"` | Server challenges rethrown untouched, unchanged |
| `globalThis.jsdom.window.AbortController` signal with Node `fetch` / `Request` | `isRequestCompatibleSignal` returns `false`; the signal is stripped from the `fetch` init and raced; no `TypeError`. A plain `new AbortController()` under Vitest 5.1.2 jsdom is Node's and does not exercise this branch |
| Cross-origin decision route needing auth | Ticket owner must match; use `headers`, a custom `fetchImpl`, or `approveConfirmation` because default `fetch` credentials are `same-origin`. `csrfFetch` sends `x-csrf-token` only to the page origin or `csrf.trustedOrigins`, so a cross-origin manifest endpoint needs `csrf: { trustedOrigins: [<api origin>] }` |
| Python: `MCPConfig.webmcp` is `None` | No injection; no manifest is served |
| Python: explicit `confirmation_endpoint` | Preserved verbatim |
| Python: `agent_base_path="/assist/"` | `"/assist/confirmations/{token}"` (trailing slash stripped) |
| Python: pre-built `MCPServer` passed | Config untouched; the owner sets `WebMCPConfig.confirmation_endpoint` |

### 2.6 Acceptance Scenarios

1. **Given** an `AgentPlugin` with `agent_base_path="/assist"` and `MCPConfig(webmcp=WebMCPConfig())`, **when** the manifest is projected, **then** it contains `"confirmationEndpoint": "/assist/confirmations/{token}"`.
2. **Given** a fetched manifest advertising `/assist/confirmations/{token}`, **when** a tool call returns `-32003` with token `t1` and `onConfirm` approves, **then** the client posts `{"decision": "approve"}` to `/assist/confirmations/t1` with the CSRF header and retries once with `_meta["vertebra/confirmationToken"] = "t1"`.
3. **Given** `execute(args, { signal, requestUserInteraction })`, **when** `onConfirm` runs for a server challenge, **then** it receives `confirmationToken`, `reason`, `signal`, and the same `requestUserInteraction` function.
4. **Given** a server challenge, **when** `onConfirm` returns `false`, **then** the client posts `{"decision": "reject"}` and `execute` rejects with `WebMCPConfirmationDeclinedError` whose `confirmationToken` is the challenge token, with no retry.
5. **Given** the Vitest jsdom environment with a `vtb_csrf` cookie and a signal from `globalThis.jsdom.window.AbortController` that `isRequestCompatibleSignal` rejects, **when** approve and reject round trips run through `globalThis.fetch` stubs, **then** both complete with the expected bodies and headers and no cross-realm `TypeError`.

### 2.7 Alternatives Considered

- **Decline error type.** A `DOMException` named `AbortError` matches browser cancellation idioms, but callers could not tell a user decline from signal teardown. An `Error` subclass keeps both distinct and keeps the current message.
- **Endpoint discovery.** Options were a manifest field, a separate well-known probe, or an MCP `server/discover` extension. The manifest field costs no extra request, sits next to `mcpEndpoint`, and is already fetched before any tool runs.
- **Manifest emission of unset values.** `omit_defaults=True` would drop `null`, but it would also drop default `protocolVersion` and `mcpEndpoint`. The spec emits `null` and the client treats it as absent.
- **Handler context.** Wrapping `onConfirm` inside `requestUserInteraction` automatically would force user activation on handlers that render in-page dialogs. Passing the function through lets the handler decide.
- **jsdom versus happy-dom.** The issue names jsdom, and Vitest supports it through `// @vitest-environment jsdom` with no config file.

### 2.8 Non-Goals / Out-of-Scope

- Changing `ConfirmationGate`, the decision route, or the `-32003` payload.
- Mounting a confirmation route for MCP-only Starlette, FastAPI, Flask, or Django integrations.
- Merging the duplicated cross-realm helpers in `csrf.ts` and `mcp_protocol.ts`.
- More than one retry, or changes to the elicitation and continuation path.
- Editing the gitignored `src/py/vertebra/server/_js/bundle/`.
- Switching the whole Vitest suite to jsdom.

### 2.9 Failure Modes / Invariants

- The loop retries a challenged call at most once.
- Decision bodies contain only `decision`; the server forbids unknown fields.
- The default endpoint never receives a token for a cross-origin MCP endpoint.
- Confirmation fails closed when no confirmation UI exists.
- `@vertebra/client` keeps zero runtime dependencies and no import-time side effects.
- The Python manifest stays memoized; nothing in this spec runs on a request hot path.

## 3. Documentation & OKF Knowledge Plan

`[0/6 files documented]`

- [ ] `docs/reference/typescript-client.md`: `WebMCPConfirmationRequest` fields, `WebMCPConfirmationDeclinedError`, `WebMCPManifest.confirmationEndpoint`, and endpoint precedence in the confirmation section.
- [ ] `docs/usage/a2a-and-workflows.md`: Browser WebMCP bullet names `WebMCPConfig(confirmation_endpoint=...)` and the `AgentPlugin` default.
- [ ] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: WebMCP row lists the decline error, handler context, and manifest endpoint precedence.
- [ ] `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md`: fail-closed gate throws `WebMCPConfirmationDeclinedError`.
- [ ] `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`: manifest `confirmationEndpoint` and the `AgentPlugin` default.
- [ ] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`: per-file `// @vitest-environment jsdom` convention and the jsdom WebMCP suite.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Test Evidence |
| --- | --- | --- |
| R1 | `webmcp-server-confirmation:t01` | `tests/agent/mcp.test.ts`, `tests/webmcp.jsdom.test.ts` |
| R2 | `webmcp-server-confirmation:t01` | `tests/agent/mcp.test.ts`, `tests/webmcp.jsdom.test.ts` |
| R3 | `webmcp-server-confirmation:t01` | `tests/agent/mcp.test.ts` |
| R4 | `webmcp-server-confirmation:t01` | `tests/agent/mcp.test.ts` |
| R5 | `webmcp-server-confirmation:t03` | `src/py/tests/unit/agent/test_plugin.py` |
| R6 | `webmcp-server-confirmation:t03` | `src/py/tests/unit/agent/test_plugin.py` |
| R7 | `webmcp-server-confirmation:t02` | `tests/webmcp.jsdom.test.ts` |
| R8 | `webmcp-server-confirmation:t04` | `make review-check`, `flow okf validate` |

## 5. Implementation Plan

Tasks `t01` and `t03` edit separate files and can run in parallel. `t02` depends on `t01`. `t04` runs last.

- [ ] webmcp-server-confirmation:t01 — Handler context, typed decline error, and manifest endpoint precedence in WebMCP (tasks/t01-webmcp-confirmation-context.md)
- [ ] webmcp-server-confirmation:t02 — jsdom-environment round-trip suite and jsdom dev dependency (tasks/t02-jsdom-round-trip-suite.md)
- [ ] webmcp-server-confirmation:t03 — Manifest confirmationEndpoint field and AgentPlugin default (tasks/t03-manifest-confirmation-endpoint.md)
- [ ] webmcp-server-confirmation:t04 — Docs and knowledge chapters for the confirmation loop (tasks/t04-docs-and-knowledge.md)

### Chapter / Phase Recovery Checkpoint (Fast Chapter Gate, < 60s)

No Rust changes, so no `make dev`. The gitignored wheel bundle regenerates on `make ts-build`; it is not part of this gate.

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_plugin.py
uv run --no-sync ruff format --check src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_plugin.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/plugin.py
uv run --no-sync pytest src/py/tests/unit/agent/test_plugin.py -q --tb=short
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/agent/mcp.test.ts tests/webmcp.jsdom.test.ts)
make review-check
```

## 6. Current State & Remaining Plan Snapshot

- State: planned; no task has started.
- Next: `webmcp-server-confirmation:t01` and `webmcp-server-confirmation:t03` in parallel, then `t02`, then `t04`.
- Risk: `t02` runs `bun add -d jsdom`, which needs registry access to update `bun.lock`.
- Docs: `[0/6 files documented]`.

[^issue-310]: https://github.com/cofin/vertebra/issues/310
[^ts-webmcp]: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
[^ts-mcp-client]: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
[^ts-mcp-protocol]: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::isRequestCompatibleSignal
[^ts-csrf]: repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch
[^ts-sync-bundle]: repo:src/ts/vertebra-client/scripts/sync-bundle.mjs
[^ts-mcp-tests]: repo:src/ts/vertebra-client/tests/agent/mcp.test.ts
[^py-gate]: repo:src/py/vertebra/agent/confirmation.py::ConfirmationGate
[^py-tool-handlers]: repo:src/py/vertebra/agent/mcp/_core/tools.py::ToolHandlers
[^py-controller]: repo:src/py/vertebra/agent/controller.py::AgentChatController
[^py-decision]: repo:src/py/vertebra/agent/controller.py::ConfirmationDecisionRequest
[^py-webmcp]: repo:src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig
[^py-plugin]: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
[^py-plugin-tests]: repo:src/py/tests/unit/agent/test_plugin.py::test_agent_plugin_mcp_confirmation_uses_runtime_gate
[^kb-subpaths]: repo:.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
[^kb-agent]: repo:.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
