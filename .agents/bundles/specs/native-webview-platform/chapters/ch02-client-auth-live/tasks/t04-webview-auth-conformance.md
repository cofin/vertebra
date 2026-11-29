---
type: Task
id: native-webview-platform:ch02-client-auth-live:t04
chapter_id: ch02-client-auth-live
title: Verify native client auth and LiveState
description: Verify native client auth and LiveState.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [native-webview-platform:ch02-client-auth-live:t01, native-webview-platform:ch02-client-auth-live:t02, native-webview-platform:ch02-client-auth-live:t03]
read_set: []
files: [docs/usage/native-webview.md]
tests: []
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/168
    title: Vertebra issue 168
tags: [native-webview, platform]
---
# Verify native client auth and LiveState

## Objective & Scope Boundary

Run cookie, peer origin, concurrent refresh and end-to-end authenticated socket cases.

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
