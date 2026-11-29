---
type: Task
id: native-webview-platform:ch02-client-auth-live:t03
chapter_id: ch02-client-auth-live
title: Validate LiveState tickets before upgrade and expose exact webview CORS origins
description: Validate LiveState tickets before upgrade and expose exact webview CORS origins.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/framework/live.py, src/py/vertebra/framework/security.py]
files: [src/py/vertebra/framework/realtime_auth.py, src/py/vertebra/framework/live.py, src/py/vertebra/framework/security.py]
tests: [src/py/tests/unit/framework/test_realtime_auth.py]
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
# Validate LiveState tickets before upgrade and expose exact webview CORS origins

## Objective & Scope Boundary

Use one-use ticket consumption with a pluggable atomic store. Scope ticket to verified identity, tenant, caller origin, mount and topic. Supply an exact origin preset and test denial before upgrade.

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
