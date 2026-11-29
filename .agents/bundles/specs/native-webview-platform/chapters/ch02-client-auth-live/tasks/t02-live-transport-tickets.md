---
type: Task
id: native-webview-platform:ch02-client-auth-live:t02
chapter_id: ch02-client-auth-live
title: Implement WebSocket and LiveState auth refresh
description: Implement WebSocket and LiveState auth refresh.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/ts/vertebra-client/src/websocket.ts, src/ts/vertebra-client/src/live/index.ts]
files: [src/ts/vertebra-client/src/websocket.ts, src/ts/vertebra-client/src/live/index.ts]
tests: [src/ts/vertebra-client/tests/realtime.test.ts, src/ts/vertebra-client/tests/live.test.ts]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: a94c6539
last_verified_commit: a94c6539
last_verified_at: "2026-11-29T01:41:05.793788+00:00"
verification_evidence: "44 TypeScript client, LiveState, and realtime tests; tsc and Biome; includes HTTP safety seam"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/168
    title: Vertebra issue 168
tags: [native-webview, platform]
---
# Implement WebSocket and LiveState auth refresh

## Objective & Scope Boundary

Acquire fresh per-attempt short-lived tickets. Add typed injection for native connector authorization. Preserve browser cookies, reconnection deadlines and abort behavior.

## Bounded Read Manifest

Read the chapter, linked upstream contract and the paths in the worksheet.

## Contracts & Edge Cases

Use the chapter's acceptance matrix and preserve existing entrypoints outside the configured feature.

The authenticated ticket POST uses a JSON body with `topic` and returns `{ticket: string}`. Offer the one-use ticket in the reserved WebSocket subprotocol `vertebra.ticket.<base64url>` with no URL query parameter. The server never selects the ticket subprotocol. Preserve configured application subprotocols.

## Test Matrix

Test the configured capability, regressions in default behavior and malformed input through the relevant public entrypoint.

## Verification

Run the declared regression cases and the affected protocol checks from the chapter.

## Acceptance Criteria

The operation fulfills its tracked issue contract and passes the worksheet verification.

[^upstream-issue]: [Vertebra #168](https://github.com/cofin/vertebra/issues/168).
