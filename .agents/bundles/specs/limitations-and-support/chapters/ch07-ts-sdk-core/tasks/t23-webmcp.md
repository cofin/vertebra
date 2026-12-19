---
type: Task
id: "t23"
chapter_id: ch07-ts-sdk-core
title: "Validate browser tools before registration"
description: "Validate browser tools before registration through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t03", "t14"]
read_set: ["src/ts/vertebra-client/src/webmcp.ts:15-33","src/ts/vertebra-client/src/webmcp.ts:356-433","src/ts/vertebra-client/src/webmcp.ts:591-629","src/ts/vertebra-client/src/webmcp.ts:697-801","src/ts/vertebra-client/tests/webmcp.jsdom.test.ts:80-100"]
files: ["src/ts/vertebra-client/src/webmcp.ts"]
tests: ["src/ts/vertebra-client/tests/webmcp.jsdom.test.ts"]
estimated_loc: 225
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools"
    title: "registerWebMCPTools"
tags: [typescript, client]
---
# Validate browser tools before registration

## Objective & Scope Boundary

Validate browser tools before registration. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/webmcp.ts:15-33`
- `src/ts/vertebra-client/src/webmcp.ts:356-433`
- `src/ts/vertebra-client/src/webmcp.ts:591-629`
- `src/ts/vertebra-client/src/webmcp.ts:697-801`
- `src/ts/vertebra-client/tests/webmcp.jsdom.test.ts:80-100`

## Contracts & Edge Cases

Validate fetched and supplied manifests before registration. Require nonblank protocolVersion, mcpEndpoint, unique nonblank names, string descriptions and object input schemas. Check optional fields against WebMCPToolDescriptor. Resolve relative endpoints against manifest base and apply existing origin rules before forwarding headers. Add mode, tokenProvider and credentials using MCPClientOptions field types. Apply CSRF on trusted unsafe tool and confirmation requests. On disposal abort outstanding callbacks, unregister only owned tools, catch async failures into handle errors and close only internally created clients. Preserve synchronous disposer.

Gate `tokenProvider` (not only `headers`) on `sendsHeaders(resolvedUrl)`.

## Test Matrix

Check duplicate names, invalid schema, relative endpoint and foreign target, no context, asynchronous unregister failure, replacement ownership and repeated disposal. Verify mode and trusted headers on captured requests.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/webmcp.jsdom.test.ts
bunx biome check src/webmcp.ts tests/webmcp.jsdom.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Check duplicate names, invalid schema, relative endpoint and foreign target, no context, asynchronous unregister failure, replacement ownership and repeated disposal. Verify mode and trusted headers on captured requests.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
