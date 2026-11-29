---
type: Task
id: native-webview-platform:ch02-client-auth-live:t01
chapter_id: ch02-client-auth-live
title: Implement dynamic HTTP bearer auth and refresh
description: Implement dynamic HTTP bearer auth and refresh.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/ts/vertebra-client/src/client/client.ts, src/ts/vertebra-client/src/client/types.ts]
files: [src/ts/vertebra-client/src/index.ts, src/ts/vertebra-client/src/client/client.ts, src/ts/vertebra-client/src/client/types.ts]
tests: [src/ts/vertebra-client/tests/unit/client.test.ts]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 0de05874
last_verified_commit: 0de05874
last_verified_at: "2026-11-29T00:16:02.596745+00:00"
verification_evidence: "34 client, realtime and LiveState unit tests passed; Biome and tsc"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/168
    title: Vertebra issue 168
tags: [native-webview, platform]
---
# Implement dynamic HTTP bearer auth and refresh

## Objective & Scope Boundary

Add getAccessToken, onUnauthorized and credentials; single-flight refresh, one safe retry and no credential forwarding to different origins.

## Bounded Read Manifest

Read the chapter, linked upstream contract and the paths in the worksheet.

## Contracts & Edge Cases

Use the chapter's acceptance matrix and preserve existing entrypoints outside the configured feature.

## Test Matrix

Test the configured capability, regressions in default behavior and malformed input through the relevant public entrypoint.

## Verification

Run the declared regression cases and the affected protocol checks from the chapter.

## Acceptance Criteria

The operation fulfills its tracked issue contract and passes the worksheet verification.

[^upstream-issue]: [Vertebra #168](https://github.com/cofin/vertebra/issues/168).
