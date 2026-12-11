---
type: Task
id: webmcp-server-confirmation:t02
chapter_id: null
title: jsdom-environment round-trip suite and jsdom dev dependency
description: Add jsdom as a dev dependency and a per-file jsdom Vitest suite proving the WebMCP approve and reject loops run without cross-realm AbortSignal or Request errors.
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on: [webmcp-server-confirmation:t01]
read_set:
  - .agents/bundles/specs/webmcp-server-confirmation/spec.md
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/csrf.ts
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
files:
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/bun.lock
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/csrf.ts
tests:
  - src/ts/vertebra-client/tests/webmcp.jsdom.test.ts
estimated_loc: 170
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: Browser WebMCP registration and cross-realm fetch bridging
  - id: ts-mcp-protocol
    resource: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::isRequestCompatibleSignal
    title: Request-realm AbortSignal probe
  - id: ts-mcp-client
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
    title: MCPClient Request construction in dispatchPost
  - id: ts-csrf
    resource: repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch
    title: CSRF cookie lookup and foreign-signal stripping
  - id: ts-package
    resource: repo:src/ts/vertebra-client/package.json
    title: Client package manifest and devDependencies
tags: [webmcp, typescript-client, jsdom, cross-realm, testing]
---

# t02: jsdom-environment round-trip suite

## Objective & Scope Boundary

Prove spec requirement R7 under a real jsdom realm.
Add `jsdom` to `devDependencies`[^ts-package] with `cd src/ts/vertebra-client && bun add -d jsdom`, which also updates `bun.lock`.
Add `tests/webmcp.jsdom.test.ts`, whose first line is `// @vitest-environment jsdom`. Every other test file keeps the `node` environment, and no Vitest config file is added.

The source files in `files:` change only when the new suite exposes a defect.
In that case, fix the cross-realm bridge in `webmcp.ts`[^ts-webmcp], `mcp_protocol.ts`[^ts-mcp-protocol], or `csrf.ts`[^ts-csrf] and keep every `tests/agent/mcp.test.ts` assertion green.
Do not change the documented contract that a custom `fetchImpl` receives a signal derived from the call signal (see Open Questions in `planner-notes.md`).

## Bounded Read Manifest

- `spec.md` sections 2.5 and 2.6 (scenario 5).
- `webmcp.ts`: `fetchWithCrossRealmSignal`, `combineCallSignals`, `submitConfirmationDecision`.
- `mcp.ts`: `dispatchPost`, which builds a `Request` and attaches the signal only when `isRequestCompatibleSignal` is true[^ts-mcp-client].
- `csrf.ts`: `getCsrfToken` (cookie `vtb_csrf`, then meta tag, then global) and the foreign-signal branch in the fetch forwarder.

## Contracts & Edge Cases

- Under Vitest 5.1.2 jsdom, `location` and `document.cookie` come from jsdom, but `globalThis.AbortController`, `Request`, `Response`, and `fetch` stay Node's: `populateGlobal` leaves `AbortController` and `AbortSignal` out of its override list. A plain `new AbortController().signal` therefore never reaches the cross-realm branch.
- Build every test signal from `globalThis.jsdom.window.AbortController`, which Vitest exposes as `global.jsdom`. Before each round trip, assert `expect(isRequestCompatibleSignal(signal)).toBe(false)`, importing `isRequestCompatibleSignal` from `../src/agent/mcp_protocol`, so a future Vitest change that removes the realm split fails loudly.
- The default path stubs `globalThis.fetch` with `vi.stubGlobal` before calling `registerWebMCPTools` and omits `fetchImpl`. The stub builds `new Request(new URL(String(input), location.href), init)` so Node's own brand check rejects a foreign signal exactly as real `fetch` would.
- `location.href` is jsdom's default (`http://localhost:3000/`); relative `/mcp` and `/agent/confirmations/{token}` resolve against it and count as same-origin for CSRF.
- Set `document.cookie = "vtb_csrf=jsdom-csrf-placeholder"`; clear it and call `vi.unstubAllGlobals()` in `afterEach`.
- Pass the jsdom-window signal as `execute(args, { signal })` in every case.

## Test Matrix

| Test | Setup | Assertions |
| --- | --- | --- |
| Realm precondition | `new globalThis.jsdom.window.AbortController().signal` | `isRequestCompatibleSignal(signal)` is `false` |
| Approve round trip on default `fetch` | jsdom-window signal, inline manifest, `mcpEndpoint: "/mcp"`, stubbed `fetch` returns `-32003` with token `jsdom-tok-1`, then a result | Result returned; three requests; decision `POST` to `http://localhost:3000/agent/confirmations/jsdom-tok-1` with body `{"decision":"approve"}` and `x-csrf-token: jsdom-csrf-placeholder`; retry body carries `_meta["vertebra/confirmationToken"]`; no `TypeError` |
| Reject round trip on default `fetch` | Same jsdom-window signal, `onConfirm` returns `false` | One reject `POST` with CSRF header; rejects with `WebMCPConfirmationDeclinedError` carrying `jsdom-tok-1`; one `tools/call` only |
| Handler context under jsdom | `execute(args, { signal, requestUserInteraction })` with the jsdom-window signal | `onConfirm` receives a non-aborted signal and the same `requestUserInteraction` function |
| Abort then approve | Abort the jsdom-window controller inside `onConfirm`, which returns `true` | Rejects with the abort reason; no decision `POST` |
| Abort then decline | Abort the jsdom-window controller inside `onConfirm`, which returns `false` | Rejects with `WebMCPConfirmationDeclinedError`; no decision `POST` |
| Custom `fetchImpl` contract | `fetchImpl` records `init.signal` and returns canned responses | Recorded signal is defined and becomes aborted when the jsdom-window controller aborts |

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check tests/webmcp.jsdom.test.ts package.json
cd src/ts/vertebra-client && bun run typecheck
cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/webmcp.jsdom.test.ts tests/agent/mcp.test.ts
```

## Acceptance Criteria

- `jsdom` is listed only in `devDependencies`; `dependencies` stays absent and `bun.lock` is updated.
- The jsdom suite passes, and `tests/agent/mcp.test.ts` still passes under `node`.
- Any source fix keeps library-internal `Request` and `fetch` construction free of cross-realm `TypeError`s without changing the custom `fetchImpl` signal contract.

[^ts-webmcp]: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
[^ts-mcp-protocol]: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::isRequestCompatibleSignal
[^ts-mcp-client]: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
[^ts-csrf]: repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch
[^ts-package]: repo:src/ts/vertebra-client/package.json
