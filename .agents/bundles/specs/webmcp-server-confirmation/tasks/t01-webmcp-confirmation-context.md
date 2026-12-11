---
type: Task
id: webmcp-server-confirmation:t01
chapter_id: null
title: Handler context, typed decline error, and manifest endpoint precedence in WebMCP
description: Pass signal and requestUserInteraction to onConfirm, throw WebMCPConfirmationDeclinedError on every decline, and resolve the confirmation endpoint from option, manifest, or default.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/webmcp-server-confirmation/spec.md
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/index.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
files:
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/index.ts
tests:
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
estimated_loc: 230
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: Browser WebMCP registration and confirmation loop
  - id: ts-index
    resource: repo:src/ts/vertebra-client/src/index.ts
    title: Root barrel re-exporting the ./webmcp surface
  - id: ts-mcp-tests
    resource: repo:src/ts/vertebra-client/tests/agent/mcp.test.ts
    title: MCP client and WebMCP Vitest suite
tags: [webmcp, typescript-client, confirmation, tdd]
---

# t01: Handler context, typed decline error, and manifest endpoint precedence

## Objective & Scope Boundary

Implement spec requirements R1 to R4 in `webmcp.ts`[^ts-webmcp] and export the new error from the root barrel[^ts-index].
Out of scope: the jsdom suite (t02), Python manifest changes (t03), docs (t04), `mcp.ts`, `csrf.ts`, and `mcp_protocol.ts`.

## Bounded Read Manifest

- `spec.md` sections 2.2, 2.5, and 2.9 for contracts, edge cases, and invariants.
- `src/ts/vertebra-client/src/webmcp.ts`: `resolveConfirmation`, `resolveConfirmationUrl`, `submitConfirmationDecision`, `handleConfirmationChallenge`, `executeCandidateTool`, `loadWebMCPManifest`, `buildCandidateTool`, `ExecuteToolContext`.
- `src/ts/vertebra-client/src/index.ts`: the `./webmcp` export block.
- `src/ts/vertebra-client/tests/agent/mcp.test.ts`: the `WebMCP -32003 confirmation loop and cross-realm AbortSignal handling` block and the `requiresConfirmation fail-closed` test[^ts-mcp-tests].

## Symbol & Signature Contracts

Use `WebMCPManifest`, `WebMCPConfirmationRequest`, and `WebMCPConfirmationDeclinedError` exactly as defined in spec section 2.2.

Internal changes:

- `resolveConfirmation` builds the request with `signal: callSignal` and, when `execOptions?.requestUserInteraction` is a function, `requestUserInteraction`. Both the client pre-prompt and the server-challenge prompt pass `callSignal`.
- Both decline sites (`executeCandidateTool` pre-prompt and `handleConfirmationChallenge`) throw `new WebMCPConfirmationDeclinedError(descriptor.name, token?)`. The server-challenge site passes `challenge.token`.
- `loadWebMCPManifest` returns `{ manifest, manifestBase }`. `manifestBase` is the absolute manifest URL (`new URL(url, globalThis.location?.href).href`) when it parses as `http:` or `https:`, and `null` for inline manifests or unparseable URLs.
- `ExecuteToolContext` gains `confirmationEndpoint: { readonly template: string; readonly explicit: boolean; readonly base: string | null }`, computed once in `registerWebMCPTools`:
  - option set: `{ template: option, explicit: true, base: null }`;
  - manifest value is a non-empty string: `{ template: value, explicit: true, base: manifestBase }`;
  - otherwise: `{ template: "/agent/confirmations/{token}", explicit: false, base: null }`.
- `resolveConfirmationUrl` expands `{token}` first. When `base` is non-null and the expansion is not an absolute `http(s)` URL, it returns `new URL(expanded, base).href`. Otherwise it keeps today's logic, using `explicit` in place of `hasExplicitEndpoint`.
- `isWebMCPManifest` stays the inline-manifest discriminator. Read `confirmationEndpoint` only when `typeof value === "string" && value.trim() !== ""`.

## Edge Cases & Error Semantics

| Case | Expected |
| --- | --- |
| Option and manifest both set | Decision `POST` goes to the option URL |
| Manifest `confirmationEndpoint: null` or `""` | Default template; cross-origin MCP endpoint still raises the existing `MCPClientError` |
| Fetched manifest at `https://api.example.com/.well-known/webmcp.json` advertising `/assist/confirmations/{token}`, page origin `https://app.example.com` | `POST https://api.example.com/assist/confirmations/<token>`; no refusal; no `x-csrf-token` unless `csrf.trustedOrigins` includes `https://api.example.com` |
| Inline manifest advertising a relative endpoint | Same resolution as an explicit option today |
| Token with `/` or spaces | Percent-encoded once, as today |
| Client pre-prompt declined | `WebMCPConfirmationDeclinedError`, `confirmationToken` undefined, zero `fetchImpl` calls for the tool |
| Server challenge declined | One reject `POST` with body `{"decision":"reject"}`, then `WebMCPConfirmationDeclinedError` with `confirmationToken` set; no retry |
| Reject `POST` throws | Error swallowed; `WebMCPConfirmationDeclinedError` still thrown |
| No `onConfirm`, no `globalThis.confirm` | `WebMCPConfirmationDeclinedError` (fail closed) |
| Existing message assertions | Still pass, because the message text is unchanged |

## Public-Seam Test Blueprint

Add tests to the existing `WebMCP -32003 confirmation loop ...` block in `tests/agent/mcp.test.ts`, driving `registerWebMCPTools` with a recording `fetchImpl`:

1. `onConfirm receives signal and requestUserInteraction for server challenges`: call `execute(args, { signal, requestUserInteraction })`, then assert the request carries the token, the reason, a non-aborted `signal`, and the identical `requestUserInteraction` function. Repeat for a `requiresConfirmation` pre-prompt.
2. `declines throw WebMCPConfirmationDeclinedError`: cover the client pre-prompt (no token) and the server challenge (token set, reject body posted, exactly one `tools/call`). Assert `instanceof`, `name`, `tool`, and `confirmationToken`.
3. `manifest confirmationEndpoint resolves against the fetched manifest URL`: serve the manifest from an absolute cross-origin `manifestUrl` with page `location` set to a different origin. Assert the decision URL and that no refusal is raised. Assert `x-csrf-token` is absent by default, and present when `csrf: { trustedOrigins: ["https://api.example.com"] }` is set, because `csrfFetch` sends the token only to the page origin or trusted origins.
4. `option confirmationEndpoint overrides the manifest value`, and `null` manifest value falls back to the default with the existing cross-origin refusal.
5. Import `WebMCPConfirmationDeclinedError` from `../../src/index` in at least one test so the root export is exercised.

Do not mock `registerWebMCPTools`, `MCPClient`, or `csrfFetch`. `fetchImpl` is the only substituted boundary.

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check src/webmcp.ts src/index.ts tests/agent/mcp.test.ts
cd src/ts/vertebra-client && bun run typecheck
cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/agent/mcp.test.ts
```

## Acceptance Criteria

- R1 to R4 hold, with the new tests passing alongside every existing test in `tests/agent/mcp.test.ts`.
- `WebMCPConfirmationDeclinedError` is exported from `@vertebra/client/webmcp` and `@vertebra/client`.
- Biome stays within `noExcessiveCognitiveComplexity <= 25`; extract helpers rather than adding suppressions.
- No new runtime dependency and no import-time side effect.

## Notes & Discoveries

None yet.

[^ts-webmcp]: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
[^ts-index]: repo:src/ts/vertebra-client/src/index.ts
[^ts-mcp-tests]: repo:src/ts/vertebra-client/tests/agent/mcp.test.ts
