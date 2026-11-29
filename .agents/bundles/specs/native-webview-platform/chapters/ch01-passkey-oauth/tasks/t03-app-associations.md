---
type: Task
id: native-webview-platform:ch01-passkey-oauth:t03
chapter_id: ch01-passkey-oauth
title: Serve Apple and Android native app associations
description: Serve Apple and Android native app associations.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: []
files: [src/py/vertebra/framework/auth/associations.py, src/py/vertebra/framework/auth/__init__.py]
tests: [src/py/tests/unit/framework/test_app_associations.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: ea28c9e8
last_verified_commit: ea28c9e8
last_verified_at: "2026-11-29T00:21:58.632345+00:00"
verification_evidence: 2 native route tests plus Ruff and mypy
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/167
    title: Vertebra issue 167
tags: [native-webview, platform]
---
# Serve Apple and Android native app associations

## Objective & Scope Boundary

Serve configured AASA and Android Digital Asset Links as application/json. Validate identifiers and SHA-256 certificate fingerprints. Test mounted routes.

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

[^upstream-issue]: [Vertebra #167](https://github.com/cofin/vertebra/issues/167).
