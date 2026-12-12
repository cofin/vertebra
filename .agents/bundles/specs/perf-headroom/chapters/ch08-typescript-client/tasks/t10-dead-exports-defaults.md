---
type: Task
id: "perf-headroom:ch08:t10"
chapter_id: ch08-typescript-client
title: Dead exports and repeated defaults
description: Remove the unused computeBackoffDelay re-export, the MCP_SESSION_VERSIONS re-export, BoundedKeySet.clear, and the toError export; type resolved retry settings as required so their defaults live in one place; share one loopback host check.
status: stable
state: pending
priority: P3
verification_strategy: refactor_existing_tests
worksheet_format: compact
depends_on: ["perf-headroom:ch08:t09"]
read_set:
  - src/ts/vertebra-client/src/client/types.ts
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/internal/url.ts
  - src/ts/vertebra-client/src/internal/lru_set.ts
  - src/ts/vertebra-client/src/internal/async_runner.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/index.ts
  - src/ts/vertebra-client/src/agent/index.ts
  - src/ts/vertebra-client/package.json
files:
  - src/ts/vertebra-client/src/client/types.ts
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/internal/url.ts
  - src/ts/vertebra-client/src/internal/lru_set.ts
  - src/ts/vertebra-client/src/internal/async_runner.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
tests:
  - src/ts/vertebra-client/tests/client.test.ts
  - src/ts/vertebra-client/tests/realtime.test.ts
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
estimated_loc: 45
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: types
    resource: repo:src/ts/vertebra-client/src/client/types.ts
    title: "Type module with a value re-export"
  - id: client
    resource: repo:src/ts/vertebra-client/src/client/client.ts::HttpClient
    title: "Resolved config and repeated retry defaults"
  - id: lru
    resource: repo:src/ts/vertebra-client/src/internal/lru_set.ts::BoundedKeySet
    title: "Bounded key set"
  - id: runner
    resource: repo:src/ts/vertebra-client/src/internal/async_runner.ts::toError
    title: "Module-internal error coercion"
  - id: mcp
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts
    title: "MCP client re-exports"
tags: [cleanup, dead-code]
---

# ch08:t10 — Dead Exports and Repeated Defaults

## Objective & Scope Boundary

Remove client code that nothing reaches, and state each default once (R8.9). No exported name or type of any `package.json` entry changes.

The six items in the Contracts table are independent edits that land as one commit. The commit body lists every item with its outcome: done, or blocked by a search hit that it names.

## Bounded Read Manifest

- `src/client/types.ts`: the value re-export `export { computeBackoffDelay } from "./retry";`.[^types]
- `src/client/client.ts`: `ResolvedConfig`, the `HttpClient` constructor's `retry` block, `buildBasePreparedRequest`, and `base()`.[^client]
- `src/websocket.ts`: `validateAuthTarget`.
- `src/internal/url.ts`, `src/internal/lru_set.ts`,[^lru] and `src/internal/async_runner.ts`.[^runner]
- `src/agent/mcp.ts`: the `export { ... } from "./mcp_protocol"` block.[^mcp]

## Contracts & Edge Cases

| Item | Change | Why it is safe |
| --- | --- | --- |
| `computeBackoffDelay` re-export in `types.ts` | Delete the line | Every import of `client/types` is `import type`; the root exports `computeBackoffDelay` from `./client/retry` |
| `MCP_SESSION_VERSIONS` in `mcp.ts`'s re-export block | Drop it from the block; keep the import that `mcp.ts` uses | `agent/index.ts` and `src/index.ts` do not re-export it from `./mcp` |
| `BoundedKeySet.clear()` | Delete | No caller in `src/` or `tests/`; `has` and `size` stay for `tests/realtime.test.ts` |
| `toError` | Drop `export` | Only `async_runner.ts` calls it |
| Retry defaults | Type `ResolvedConfig.retry` as `Required<RetryConfig>`; drop `?? 3`, `?? 1000`, and the status-list fallback from `buildBasePreparedRequest` | The constructor already resolves all three with the same values |
| Loopback hosts | Add `isLoopbackHost(hostname: string): boolean` to `src/internal/url.ts` over `["localhost", "127.0.0.1", "[::1]"]`; call it from `HttpClient.base()` and `validateAuthTarget` | Same list, same comparison |

`ResolvedConfig` derives `retry` through `Required<Omit<ClientConfig, ...>>`, which leaves `RetryConfig`'s fields optional. Intersect or override that one field rather than restating the whole type.

Search before each deletion, from the repository root. A hit outside the listed definition blocks the deletion; record it in the commit body instead.

```bash
rg -n "computeBackoffDelay" src/ts/vertebra-client docs
rg -n "client/types" src/ts/vertebra-client
rg -n "MCP_SESSION_VERSIONS" src/ts docs src/py
rg -n "\bclear\(\)" src/ts/vertebra-client/src src/ts/vertebra-client/tests
rg -n "\btoError\b" src/ts docs
```

Allowed results: `computeBackoffDelay` imports name `./retry` or `../client/retry` only; every `client/types` import is `import type`; `MCP_SESSION_VERSIONS` appears only in `mcp_protocol.ts` and `mcp.ts`; no `clear()` call targets a `BoundedKeySet` (`seenIdempotencyKeys`); `toError` appears only in `async_runner.ts`.

## Test Matrix

No new test. These pass unchanged:

| File | Covers |
| --- | --- |
| `tests/client.test.ts` | Retry counts and statuses ("retries on retryable status codes", "does not retry non-retryable status codes"), loopback rules ("requires HTTPS for managed bearer and permits HTTP only on explicitly enabled loopback"), `computeBackoffDelay` |
| `tests/realtime.test.ts` | `BoundedKeySet`, authenticated WebSocket loopback rules |
| `tests/agent/mcp.test.ts` | MCP session versions |

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/client.test.ts tests/realtime.test.ts tests/agent/mcp.test.ts tests/react.test.ts tests/svelte.test.ts tests/angular.test.ts)
make ts-build
(cd src/ts/vertebra-client && node $SCRATCH/exports.mjs > $SCRATCH/t10-exports-<phase>.json)
(cd src/ts/vertebra-client/dist && find . -name '*.d.ts' -exec sha256sum {} + | sort -k2) > $SCRATCH/t10-dts-<phase>.txt
diff $SCRATCH/t10-exports-before.json $SCRATCH/t10-exports-after.json
diff $SCRATCH/t10-dts-before.txt $SCRATCH/t10-dts-after.txt
```

`tsc --noEmit` inside `make lint-ts` proves no remaining importer of a removed name. Run `make ts-build`, the chapter's built-entry export check (`exports.mjs`), and the declaration hash command (the one t05 uses) before the first removal with `<phase>` set to `before`, and after the last with `after`. Both `diff` commands print nothing: every built entry exports the same names, kinds, and `.name` values, and every built `.d.ts` file is byte-identical, so every exported type stays.

## Acceptance Criteria

- Each search gives only its allowed result, and every removal in the table is done.
- The listed tests and `make lint-ts` pass.
- The built-entry export reports before and after are identical, and the declaration hash lists before and after are identical.
- One commit holds all six items, and its body lists each item and its outcome.

[^types]: repo:src/ts/vertebra-client/src/client/types.ts
[^client]: repo:src/ts/vertebra-client/src/client/client.ts::HttpClient
[^lru]: repo:src/ts/vertebra-client/src/internal/lru_set.ts::BoundedKeySet
[^runner]: repo:src/ts/vertebra-client/src/internal/async_runner.ts::toError
[^mcp]: repo:src/ts/vertebra-client/src/agent/mcp.ts
