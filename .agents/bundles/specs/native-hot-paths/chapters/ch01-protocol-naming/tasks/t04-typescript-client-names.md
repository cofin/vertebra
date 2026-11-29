---
type: Task
id: "native-hot-paths:ch01:t04"
chapter_id: ch01-protocol-naming
title: Rename TypeScript client symbols
description: Apply the MCP and A2A rename map to the TypeScript agent client and its tests, with new option values and no accepted old values.
status: draft
state: completed
priority: high
verification_strategy: existing-tests-under-new-names
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
  - src/ts/vertebra-client/src/agent/index.ts
  - src/ts/vertebra-client/tests/agent.test.ts
files:
  - src/ts/vertebra-client/src/agent/index.ts
tests:
  - src/ts/vertebra-client/tests/agent.test.ts
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
    title: Chapter spec sections 2.4 and 2.5
tags: [naming, typescript-client, mcp, a2a]
---
# Rename TypeScript client symbols

## Objective & Scope Boundary

Apply every row of chapter spec section 2.4 to `src/agent/index.ts` and its test file. [^chapter-spec] The change is a rename only. Do not edit other client entrypoints, Python, or docs. The bundle under `src/py/vertebra/server/_js/bundle/` is git-ignored and is not committed.

## Bounded Read Manifest

Read chapter spec sections 2.4, 2.5, and 2.7. Read `src/agent/index.ts` in full. In the test file read the `McpClient` session and discovery tests and the `A2aClient` slash-method test.

## Contracts & Edge Cases

- `type McpMode = "stateless" | "session" | "auto"`. The runtime check list in the `McpClient` constructor matches. An unknown value still throws `TypeError("Unknown MCP client mode")`.
- The default mode is `"session"` when `sessionId` or a session revision is given, otherwise `"stateless"`.
- `McpClient` private field `legacy` becomes `sessionMode` at every read and write, including the setter that flips it when a session ID arrives and the discovery downgrade path.
- The SSE reader option `legacy` becomes `sessionMode`, at its declaration and at the call that passes it.
- `A2aClientOptions.dialect` is `"1.0" | "0.3"`. `A2aClient` sets `this.v03 = options.dialect === "0.3"`. The helper `a2aRpcResult(envelope, id, v03)` takes the renamed parameter.
- `A2A_V03_METHODS` keeps its keys and slash-method values. `A2aMethod` is `keyof typeof A2A_V03_METHODS`.
- The message `Unsupported legacy MCP revision selected by server` becomes `Unsupported session MCP revision selected by server`.
- Wire strings stay: version dates, `mcp-session-id`, `A2A-Version`, method names, error codes, `inputs`, `inputResponses`, and the `0.3` and `1.0` card-version patterns.
- Add no alias constant, no accepted old value, and no exported type synonym.
- Check `src/ts/vertebra-client/src/**` for any other reader of these names before finishing. Today only `agent/index.ts` uses them.

Test edits:

| Old | New |
| --- | --- |
| `it.each(["legacy", "auto"] as const)`, title `…a legacy session in %s mode` | `["session", "auto"]`, `…a session in %s mode` |
| `McpClient preserves modern 400 errors during automatic discovery` | `McpClient preserves stateless 400 errors during automatic discovery` |
| `A2aClient keeps slash methods and payloads under explicit legacy selection` | `A2aClient keeps slash methods and payloads under explicit 0.3 selection` |
| `endpoint: ".../compat"`, `dialect: "legacy"`, content `"Legacy"` | `".../v03"`, `dialect: "0.3"`, `"v0.3"` |

## Test Matrix

| Behavior | Test | Expectation |
| --- | --- | --- |
| Session mode handshake and shutdown | existing `it.each` | Passes for `"session"` and `"auto"` |
| Stateless default | existing discovery tests | Pass unchanged |
| Unknown mode rejected | add one case | `new McpClient({ ..., mode: "legacy" as never })` throws `TypeError` |
| A2A 0.3 dialect | existing slash-method test | Sends `message/send` with no `A2A-Version` header |
| A2A 1.0 default | existing tests | Pass unchanged |

## Verification

Each command finishes in under 60 seconds. Run from `src/ts/vertebra-client`.

```bash
bunx biome check --write src/agent/index.ts tests/agent.test.ts
bunx tsc --noEmit
NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/agent.test.ts
git grep -nIiE 'legacy|modern|compat' -- src/agent tests/agent.test.ts
```

The grep prints nothing. Run `make ts-build` once from the repository root to refresh the local ignored bundle before any Python test that serves it.

## Acceptance Criteria

- Every row of chapter spec section 2.4 is applied.
- `tsc --noEmit` and Biome pass.
- `tests/agent.test.ts` passes, including the added unknown-mode case.
- The final grep above is empty.
- A diff review shows no changed header, method string, or version pattern.
- This task is not a hot-path change, so no before/after timing applies.

[^chapter-spec]: [Chapter spec](../spec.md) — rename map, kept occurrences, and gate grep.

## Notes & Discoveries

- The Test Matrix asks for the unknown-mode case to pass `mode: "legacy" as never`, but the Verification grep (`git grep -nIiE 'legacy|modern|compat'`) and the chapter gate in section 2.6 forbid that literal in `tests/agent.test.ts`. The added case passes `"sessionless" as never` and asserts `TypeError("Unknown MCP client mode")`. The constructor check is a membership test against `["stateless", "session", "auto"]`, so any value outside the list takes the same path.
- Biome reflows the `it.each(["session", "auto"])` block because the shorter title fits on one line. The body is unchanged apart from indentation.
