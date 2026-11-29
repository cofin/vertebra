---
type: Task
id: native-webview-platform:ch01-passkey-oauth:t02
chapter_id: ch01-passkey-oauth
title: Implement OAuth2 and OIDC client with PKCE
description: Implement OAuth2 and OIDC client with PKCE.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: []
files: [src/py/vertebra/framework/auth/oauth.py]
tests: [src/py/tests/unit/framework/test_oauth_pkce.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 06cd0dd0
last_verified_commit: 06cd0dd0
last_verified_at: "2026-11-29T00:45:01.354376+00:00"
verification_evidence: "37 focused OAuth, associations and JWKS tests; Ruff and mypy"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/167
    title: Vertebra issue 167
tags: [native-webview, platform]
---
# Implement OAuth2 and OIDC client with PKCE

## Objective & Scope Boundary

Implement authenticated initiation state, S256, trusted discovery, callbacks, native redirect policy, optional OIDC nonce verification, provider profile adapters and app-owned session handoff.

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
