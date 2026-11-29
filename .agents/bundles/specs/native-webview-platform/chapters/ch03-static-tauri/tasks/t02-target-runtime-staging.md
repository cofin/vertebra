---
type: Task
id: native-webview-platform:ch03-static-tauri:t02
chapter_id: ch03-static-tauri
title: Stage an offline runtime for the target Python ABI
description: Stage an offline runtime for the target Python ABI.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/build/packaging/standalone.py, src/py/vertebra/build/packaging/targets.py]
files: [src/py/vertebra/build/packaging/standalone.py, src/py/vertebra/build/packaging/targets.py]
tests: [src/py/tests/unit/build/test_sidecar_runtime.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: a35a5ecb
last_verified_commit: a35a5ecb
last_verified_at: "2026-11-29T00:45:01.354376+00:00"
verification_evidence: "100 staging and legacy packaging tests; Apple arm64 native runtime and server with PATH empty, Ruff, mypy"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/169
    title: Vertebra issue 169
tags: [native-webview, platform]
---
# Stage an offline runtime for the target Python ABI

## Objective & Scope Boundary

Use explicit target runtime and wheel inputs. Verify manifest, Python ABI, files and target server compatibility. Stage into an atomic build directory.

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
