---
type: Task
id: "ch11:t04"
chapter_id: ch11-typescript-client
title: "Fix AgentStreamClient resp.ok/encoding, A2UI // URL guard, and WebMCP inline header trust (#535)"
description: "Check resp.ok and encode path params in AgentStreamClient, reject protocol-relative // URLs in A2UI sanitizeUrl, and enforce trustedOrigins for inline manifests in WebMCP createHeaderTrust."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/agent/stream.ts:39-97"
  - "src/ts/vertebra-client/src/agent/a2ui/render.ts:100-120"
  - "src/ts/vertebra-client/src/internal/url.ts:1-5"
  - "src/ts/vertebra-client/src/webmcp.ts:380-430"
files:
  - src/ts/vertebra-client/src/agent/stream.ts
  - src/ts/vertebra-client/src/agent/a2ui/render.ts
  - src/ts/vertebra-client/src/webmcp.ts
tests:
  - src/ts/vertebra-client/tests/agent/stream.test.ts
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
  - src/ts/vertebra-client/tests/webmcp.jsdom.test.ts
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: agent-stream
    resource: repo:src/ts/vertebra-client/src/agent/stream.ts::AgentStreamClient
    title: "AgentStreamClient request and stream methods"
  - id: a2ui-render
    resource: repo:src/ts/vertebra-client/src/agent/a2ui/render.ts::sanitizeUrl
    title: "A2UI HTML URL sanitizer"
  - id: webmcp-trust
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::createHeaderTrust
    title: "WebMCP manifest header origin trust check"
tags:
  - typescript
  - security
  - agent-stream
  - a2ui
  - webmcp
completed_at: 2026-12-16T02:09:40Z
blocked_reason: null
---

# Task ch11:t04 — Fix AgentStreamClient resp.ok/encoding, A2UI // URL guard, and WebMCP inline header trust (#535)

## Objective & Scope Boundary

Fix the three security and error-handling bugs in GitHub issue `#535`: `AgentStreamClient.requestJson` status checks and URL encoding (`agent/stream.ts`), A2UI protocol-relative URL rejection (`agent/a2ui/render.ts`), and WebMCP inline-manifest `trustedOrigins` enforcement (`webmcp.ts`).

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/stream.ts:39-97` (`requestJson`, `streamChat`, `runTurn`, `approveConfirmation`, `rejectConfirmation`, `getSessionHistory`)
- `src/ts/vertebra-client/src/agent/a2ui/render.ts:100-120` (`sanitizeUrl`)
- `src/ts/vertebra-client/src/internal/url.ts:1-5` (`isSingleSlashRelative`)
- `src/ts/vertebra-client/src/webmcp.ts:380-430` (`createHeaderTrust`, `createMcpClientResolver`)

## Contracts & Edge Cases

- **`AgentStreamClient` (`agent/stream.ts`)**: In `requestJson`, accept optional `signal?: AbortSignal`, pass `signal` in `RequestInit`, and check `if (!resp.ok)` before parsing the body. On error status, read text/JSON safely (extracting `detail`/`message`/`error`) and throw `new Error(...)` with the HTTP status instead of resolving 4xx/5xx or crashing on non-JSON. Encode `token` and `sessionId` with `encodeURIComponent` in `approveConfirmation`, `rejectConfirmation`, and `getSessionHistory`, and accept optional `{ signal?: AbortSignal }` on `runTurn`, `approveConfirmation`, `rejectConfirmation`, and `getSessionHistory`. Validate `content-type` includes `"text/event-stream"` when `streamChat` receives an OK body.
- **A2UI `sanitizeUrl` (`agent/a2ui/render.ts`)**: Import `isSingleSlashRelative` from `../../internal/url` and replace `trimmed.startsWith("/")` with `isSingleSlashRelative(trimmed)` so protocol-relative `"//evil.example"`, `"/\\evil.example"`, and whitespace-obfuscated `" /\t/evil.example"` URLs return `null`, while single-slash paths (`"/img.png"`) and `"#anchor"` fragments continue to pass.
- **WebMCP `createHeaderTrust` (`webmcp.ts`)**: When `manifestBase === null` (inline manifest), seed the `trusted` origin set with `getGlobalLocationOrigin()` (when non-null) plus every valid HTTP/HTTPS origin from `trustedOrigins`, and return `(endpoint) => trusted.has(endpoint.origin)` instead of `() => true`. Thus an inline manifest sends custom `headers` only to same-origin endpoints or explicitly listed `trustedOrigins`, never arbitrary cross-origin tool endpoints.

## Test Matrix

- Extend `src/ts/vertebra-client/tests/agent/stream.test.ts` with tests verifying 4xx/5xx JSON and plain-text rejection in `requestJson`, `AbortSignal` forwarding, and `encodeURIComponent` escaping for `token` and `sessionId` containing `/`, `?`, and `#`.
- Extend `src/ts/vertebra-client/tests/agent/a2ui.test.ts` with tests verifying `sanitizeUrl` (via `renderA2UISurfaceToHtml` `Image` component) rejects `"//evil.example/a.png"`, `"/\\evil.example/a.png"`, and `"/\t/evil.example/a.png"` while keeping `"/assets/logo.png"`.
- Extend `src/ts/vertebra-client/tests/webmcp.jsdom.test.ts` with tests verifying inline manifests do not leak custom `headers` to untrusted cross-origin tool endpoints and do send them when the endpoint matches the page origin or `trustedOrigins`.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/agent/stream.test.ts tests/agent/a2ui.test.ts tests/webmcp.jsdom.test.ts
```

## Acceptance Criteria

- Issue `#535` acceptance criteria pass across `stream.test.ts`, `a2ui.test.ts`, and `webmcp.jsdom.test.ts`.
- `bun run lint` and `bun run typecheck` pass with zero errors.

## Notes & Discoveries

- `src/ts/vertebra-client/tests/agent/mcp.test.ts:2160` (`sends developer headers to a cross-origin endpoint named by an inline manifest`) asserts the pre-`#535` behavior (sending `Authorization` to `https://mcp.example.com/mcp` from an inline manifest without `trustedOrigins`) and fails (`expected [ null ] to deeply equal [ 'Bearer dev' ]`) after `createHeaderTrust` enforces same-origin/`trustedOrigins` for inline manifests. Because `tests/agent/mcp.test.ts` is outside `ch11:t04`'s declared `tests:`, it was left unmodified for coordinator/verifier follow-up.
- `make lint` completed `biome check --write --unsafe .` and `tsc --noEmit && tsc -p tsconfig.test.json` cleanly, then exited `2` at `_lint-fix` Python Ruff because `~/.cache/uv` is read-only inside the execution sandbox (`make lint-ts` exited `0`).
