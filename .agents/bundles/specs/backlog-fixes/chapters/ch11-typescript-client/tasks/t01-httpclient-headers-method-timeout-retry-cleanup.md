---
type: Task
id: "ch11:t01"
chapter_id: ch11-typescript-client
title: "Fix HttpClient headers, method case, timeout: 0, Retry-After cap, and lifecycle cleanup (#532)"
description: "Preserve caller content-type/accept, decode problem+json RFC 9457 fields, normalize GET/HEAD in buildUrl, honor timeout: 0, cap Retry-After, align router placeholders, fix relative WS derivation, forward wsOptions, and add close()/dispose()."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/client/client.ts:43-66"
  - "src/ts/vertebra-client/src/client/client.ts:100-170"
  - "src/ts/vertebra-client/src/client/client.ts:260-285"
  - "src/ts/vertebra-client/src/client/client.ts:350-403"
  - "src/ts/vertebra-client/src/client/client.ts:448-471"
  - "src/ts/vertebra-client/src/client/client.ts:518-590"
  - "src/ts/vertebra-client/src/client/errors.ts:45-68"
  - "src/ts/vertebra-client/src/client/types.ts:1-54"
  - "src/ts/vertebra-client/src/router.ts:191-224"
files:
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/client/errors.ts
  - src/ts/vertebra-client/src/client/types.ts
tests:
  - src/ts/vertebra-client/tests/client.test.ts
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: http-client
    resource: repo:src/ts/vertebra-client/src/client/client.ts::HttpClient
    title: "HttpClient request preparation, URL builder, and WebSocket subscription"
  - id: client-errors
    resource: repo:src/ts/vertebra-client/src/client/errors.ts::throwParsedError
    title: "HTTP error body parser"
tags:
  - typescript
  - http-client
  - retry
  - rfc9457
completed_at: 2026-12-16T01:59:39Z
blocked_reason: null
---

# Task ch11:t01 — Fix HttpClient headers, method case, timeout: 0, Retry-After cap, and lifecycle cleanup (#532)

## Objective & Scope Boundary

Fix all core `HttpClient` and `throwParsedError` defects tracked in GitHub issue `#532` across `client/client.ts`, `client/errors.ts`, and `client/types.ts`, with Vitest coverage in `tests/client.test.ts`. Do not edit `router.ts` or `websocket.ts`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/client/client.ts:43-66` (constructor `timeout` and `wsURL` initialization)
- `src/ts/vertebra-client/src/client/client.ts:100-170` (`callWithResponse` timeout and `subscribe`)
- `src/ts/vertebra-client/src/client/client.ts:260-285` (`buildBasePreparedRequest` body serialization)
- `src/ts/vertebra-client/src/client/client.ts:350-403` (`buildUrl`, `decodeResponseBody`)
- `src/ts/vertebra-client/src/client/client.ts:448-471` (`buildNormalizedHeaders`, `mergeNormalizedHeaders`)
- `src/ts/vertebra-client/src/client/client.ts:518-590` (`interpolatePathAndQuery`, `parseRetryDelay`)
- `src/ts/vertebra-client/src/client/errors.ts:45-68` (`throwParsedError`)
- `src/ts/vertebra-client/src/client/types.ts:1-54` (`ClientConfig`, `ClientCallOptions`)
- `src/ts/vertebra-client/src/router.ts:191-224` (`interpolateRoutePath` placeholder rules)

## Contracts & Edge Cases

- **Headers & non-JSON codecs**: In `buildNormalizedHeaders` and `mergeNormalizedHeaders`, set `content-type: "application/json"` and `accept: "application/json"` only when not already set by `config.headers` or `options.headers` (case-insensitively). In `buildBasePreparedRequest`, pass `FormData`, `Blob`, `ArrayBuffer`, `ArrayBufferView`, `URLSearchParams`, `ReadableStream`, and `string` bodies through directly without `JSON.stringify` (dropping default `application/json` `content-type` for `FormData` so `fetch` sets the multipart boundary). In `decodeResponseBody`, parse JSON for `application/json`, `application/problem+json`, and `+json` media types.
- **RFC 7807/9457 error decoding**: In `throwParsedError` (`client/errors.ts`), extract `data.detail || data.title || data.message || data.error || message` when parsing JSON or `application/problem+json` error payloads.
- **Method normalization & router placeholders**: Uppercase `method` at the start of `buildUrl` so lowercase `"get"` and `"head"` serialize query params instead of JSON bodies. Update the `buildUrl` fast-path check at `src/ts/vertebra-client/src/client/client.ts:361` from `if (path.indexOf("{") === -1)` to `if (path.indexOf("{") === -1 && path.indexOf(":") === -1)` so `:param` routes without braces enter `interpolatePathAndQuery`. Align `interpolatePathAndQuery` with `router.ts` (`{*wildcard}`, `{key:type}`, `{key}`, `:param` placeholders and path-traversal validation, tracking consumed keys).
- **`timeout: 0` & `Retry-After` bounds**: Replace `||` with `??` for `config.timeout` (validate `>= 0` and finite) and `options.timeout ?? this.config.timeout`; when the resolved timeout is `0`, skip setting `setTimeout` abort timers. In `parseRetryDelay`, clamp numeric `Retry-After` delays to `[0, maxRetryAfterMs]` (capping at `30_000` ms matching `computeBackoffDelay`, or `0` for negative values).
- **Relative WS derivation, `wsOptions`, & cleanup**: Add `wsOptions?: WebSocketClientOptions` to `ClientConfig` (`client/types.ts`). Derive default `wsURL` using `new URL(baseURL, globalThis.location?.href ?? "http://localhost")` when `baseURL` is relative, mapping `http:` -> `ws:` and `https:` -> `wss:`. Pass `this.config.wsOptions` into `new WebSocketClient(this.config.wsURL, this.config.wsOptions)` in `subscribe()`, cancel stale subscriptions on `close()`/`dispose()`, and expose `close()` and `dispose()` on `HttpClient` to close `this.ws`, clear `this.wsPromise`, and reset `this.authRefreshes`.

## Test Matrix

- Extend `src/ts/vertebra-client/tests/client.test.ts` with unit tests verifying:
  - Caller `content-type` and `accept` preservation on `ClientConfig` and `ClientCallOptions`, `FormData`/`string` bodies, and `application/problem+json` response and RFC 9457 `title`/`detail` error decoding.
  - Lowercase `"get"` and `"head"` methods serialize parameters as query strings and reject traversal segments on `{*wildcard}`, `{id:int}`, and `:id` placeholders.
  - `timeout: 0` disables request timeout abort while positive timeouts still trigger `TimeoutError`.
  - Numeric `Retry-After` is clamped to `>= 0` and capped at `30_000` ms.
  - Relative `baseURL` (e.g. `"/api"`) derives an absolute `ws://`/`wss://` URL, `wsOptions` forwards to `WebSocketClient`, and `HttpClient.close()`/`dispose()` closes the lazy WebSocket and prevents late subscription attachment.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/client.test.ts
```

## Acceptance Criteria

- Issue `#532` acceptance criteria pass with all new and existing tests green in `tests/client.test.ts`.
- `bun run lint` (`biome check .`) and `bun run typecheck` pass with zero errors.
