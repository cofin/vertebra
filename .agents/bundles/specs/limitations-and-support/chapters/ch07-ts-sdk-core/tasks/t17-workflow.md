---
type: Task
id: "t17"
chapter_id: ch07-ts-sdk-core
title: "Bind workflow subscriptions to their room"
description: "Bind workflow subscriptions to their room through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t11"]
read_set: ["src/ts/vertebra-client/src/agent/workflow.ts:99-174","src/ts/vertebra-client/tests/agent/workflow.test.ts:6-26"]
files: ["src/ts/vertebra-client/src/agent/workflow.ts"]
tests: ["src/ts/vertebra-client/tests/agent/workflow.test.ts"]
estimated_loc: 120
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/agent/workflow.ts::WorkflowLiveSubscriber"
    title: "WorkflowLiveSubscriber"
tags: [typescript, client]
---
# Bind workflow subscriptions to their room

## Objective & Scope Boundary

Bind workflow subscriptions to their room. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/workflow.ts:99-174`
- `src/ts/vertebra-client/tests/agent/workflow.test.ts:6-26`

## Contracts & Edge Cases

Keep WorkflowLiveState schema name. Reject blank roomName. Add connectTransport(options: Omit<LiveStateTransportOptions, "topic">): () => void. Supply roomName as topic. Track only detach returned by this attachment. Reject duplicate attachment or use after disposal. Dispose idempotently, remove subscriber and listeners and never close a previously connected injected client. Retain field normalization.

Wrap `options.codec.decode` in `WorkflowLiveSubscriber.connectTransport` with `normalizeWorkflowDelta` so server `snake_case` frames pass `t11` field validation.

## Test Matrix

Observe distinct topics for two rooms. Dispose twice, detach then reattach and invoke stale detach. Verify unrelated existing transport survives.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/workflow.test.ts
bunx biome check src/agent/workflow.ts tests/agent/workflow.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Observe distinct topics for two rooms. Dispose twice, detach then reattach and invoke stale detach. Verify unrelated existing transport survives.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
