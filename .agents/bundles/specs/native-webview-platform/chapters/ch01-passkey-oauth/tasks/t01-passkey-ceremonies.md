---
type: Task
id: native-webview-platform:ch01-passkey-oauth:t01
chapter_id: ch01-passkey-oauth
title: Implement WebAuthn ceremonies and credential persistence
description: Implement WebAuthn ceremonies and credential persistence.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: []
files: [pyproject.toml, uv.lock, src/py/vertebra/framework/auth/passkeys.py]
tests: [src/py/tests/unit/framework/test_passkeys.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 525dfac9
last_verified_commit: 525dfac9
last_verified_at: "2026-11-29T00:45:01.354376+00:00"
verification_evidence: "22 focused passkey, associations and security tests; Ruff, mypy, Pyright"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/167
    title: Vertebra issue 167
tags: [native-webview, platform]
---
# Implement WebAuthn ceremonies and credential persistence

## Objective & Scope Boundary

Integrate a verified WebAuthn library and application-owned atomic challenge and credential stores. Bind ceremony, credential, RP ID and origin. Verify single-use challenges, counter policy and discovery DTOs.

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
