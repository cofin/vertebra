---
type: Task
id: native-webview-platform:ch03-static-tauri:t01
chapter_id: ch03-static-tauri
title: Export a static SPA with independent asset and API bases
description: Export a static SPA with independent asset and API bases.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/cli/js.py, src/py/vertebra/build/_config.py]
files: [src/py/vertebra/build/_orchestrator.py, src/py/vertebra/cli/js.py, src/py/vertebra/build/_config.py, src/py/vertebra/build/spa.py]
tests: [src/py/tests/unit/build/test_spa_export.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 164849b9
last_verified_commit: 164849b9
last_verified_at: "2026-11-29T00:26:43.946629+00:00"
verification_evidence: 55 scoped build tests and headless Firefox on both asset bases
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/169
    title: Vertebra issue 169
tags: [native-webview, platform]
---
# Export a static SPA with independent asset and API bases

## Objective & Scope Boundary

Implement --target static using the existing build graph, relative asset base, configurable API base, safe generated config, CSS/WASM assets and lazy chunks.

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

[^upstream-issue]: [Vertebra #169](https://github.com/cofin/vertebra/issues/169).
