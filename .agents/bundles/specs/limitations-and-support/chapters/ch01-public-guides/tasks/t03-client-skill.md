---
type: Task
id: "t03"
chapter_id: ch01-public-guides
title: "Align client guidance with exports and event identity"
description: "Align client guidance with exports and event identity against the current implementation."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/skills/typescript-client/SKILL.md:29-42"
  - ".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:152-164"
  - ".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:173-186"
  - "src/ts/vertebra-client/tsup.config.ts:5-24"
  - "src/ts/vertebra-client/src/internal/lru_set.ts:5-29"
  - "src/ts/vertebra-client/src/internal/reconnect.ts:1-53"
  - "src/ts/vertebra-client/src/sse.ts:171-198"
  - "src/ts/vertebra-client/src/sse.ts::SseClient"
files:
  - ".agents/skills/typescript-client/SKILL.md"
tests: []
estimated_loc: 20
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: client-record
    resource: "repo:src/ts/vertebra-client/src/sse.ts::SseClient"
    title: "Align client guidance with exports and event identity"
tags: [documentation, compatibility]
---
# Align client guidance with exports and event identity

## Objective & Scope Boundary

Align client guidance with exports and event identity. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `.agents/skills/typescript-client/SKILL.md:29-42`
- `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:152-164`
- `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:173-186`
- `src/ts/vertebra-client/tsup.config.ts:5-24`
- `src/ts/vertebra-client/src/internal/lru_set.ts:5-29`
- `src/ts/vertebra-client/src/internal/reconnect.ts:1-53`
- `src/ts/vertebra-client/src/sse.ts:171-198`
- `src/ts/vertebra-client/src/sse.ts::SseClient`

## Contracts & Edge Cases

Add the csrf and acp entries to the skill subpath checklist. Keep scheduler reset tied to a stable connection. Correct the SSE gap in both the summary and detail: `lastEventId` is a resume cursor. Only explicit string `idempotencyKey` values identify duplicates. Describe FIFO eviction without promising LRU. Retain browser header restrictions and missing framework features. [^client-record]

Edit only `.agents/skills/typescript-client/SKILL.md` here (adding `src/csrf.ts` and `src/acp.ts`); `typescript-client-limitations.md` is reconciled once in `ch09-limitation-records-and-release`.

## Test Matrix

Trace two distinct messages with an inherited ID and no explicit key to two deliveries. A repeated explicit key suppresses the duplicate. A lookup does not promote the oldest key. Compare the skill list with build entries.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
(cd src/ts/vertebra-client && bun run test --run tests/realtime.test.ts)
git diff --check -- .agents/skills/typescript-client/SKILL.md .agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
```

## Acceptance Criteria

- [x] The text matches each case above. Each changed knowledge claim cites its implementation.
- [x] The focused checks pass. Report skipped cases separately from verified behavior.
