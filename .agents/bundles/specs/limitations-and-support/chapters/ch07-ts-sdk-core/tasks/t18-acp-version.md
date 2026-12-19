---
type: Task
id: "t18"
chapter_id: ch07-ts-sdk-core
title: "Enforce negotiated ACP capabilities"
description: "Enforce negotiated ACP capabilities through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/acp/client.ts:254-340","src/ts/vertebra-client/src/acp/client.ts:376-432","src/ts/vertebra-client/tests/acp.test.ts:163-183"]
files: ["src/ts/vertebra-client/src/acp/client.ts"]
tests: ["src/ts/vertebra-client/tests/acp.test.ts"]
estimated_loc: 155
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/acp/client.ts::ACPClient"
    title: "ACPClient"
tags: [typescript, client]
---
# Enforce negotiated ACP capabilities

## Objective & Scope Boundary

Enforce negotiated ACP capabilities. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/acp/client.ts:254-340`
- `src/ts/vertebra-client/src/acp/client.ts:376-432`
- `src/ts/vertebra-client/tests/acp.test.ts:163-183`

## Contracts & Edge Cases

Preserve connect(signal) and awaited cancel. Validate protocolVersion against ACP_PROTOCOL_VERSION before caching initialize results. Report ACPClientError with ACP_UNSUPPORTED_PROTOCOL_VERSION on mismatch. For initialized clients require loadSession true for load and non-null sessionCapabilities.list or resume for those optional methods. Reject unsupported calls locally with JSONRPC_METHOD_NOT_FOUND. Clear cached capabilities on new connection. Preserve base new session path.

Check `fork` and `close` capabilities alongside `loadSession`, `list`, `resume`.

## Test Matrix

Check mismatched then valid initialize, absent and advertised features, null capability, reconnect and canceled connect. Unsupported calls send nothing.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/acp.test.ts
bunx biome check src/acp/client.ts tests/acp.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Check mismatched then valid initialize, absent and advertised features, null capability, reconnect and canceled connect. Unsupported calls send nothing.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
