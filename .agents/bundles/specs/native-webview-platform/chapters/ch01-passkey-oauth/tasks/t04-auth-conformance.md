---
type: Task
id: native-webview-platform:ch01-passkey-oauth:t04
chapter_id: ch01-passkey-oauth
title: Verify and publish native identity workflows
description: Verify and publish native identity workflows.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [native-webview-platform:ch01-passkey-oauth:t01, native-webview-platform:ch01-passkey-oauth:t02, native-webview-platform:ch01-passkey-oauth:t03]
read_set: []
files: [docs/usage/native-webview-identity.md, src/py/vertebra/framework/auth/passkeys.py, src/py/vertebra/build/codegen/_extractor.py, src/py/vertebra/build/codegen/_ir.py, src/py/vertebra/build/codegen/_emitter.py, src/py/vertebra/build/codegen/_typescript.py, src/py/vertebra/build/codegen/valibot.py, docs/usage/index.md, zensical.toml]
tests: [src/py/tests/integration/framework/test_passkey_browser.py, src/py/tests/unit/codegen/test_codegen_zod.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: ea87ceab
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/167
    title: Vertebra issue 167
tags: [native-webview, platform]
last_verified_commit: ea87ceab
last_verified_at: "2026-11-29T02:53:38.051053+00:00"
verification_evidence: "Chrome for Testing completes a real discoverable credential registration and assertion. Generated TypeScript/Zod compiles and unit tests cover PKCE, app associations and account binding."
---
# Verify and publish native identity workflows

## Objective & Scope Boundary

Verify browser and native callback fixtures and reproduce public claims in the new usage guide.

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
