---
type: Task
id: native-webview-platform:ch03-static-tauri:t04
chapter_id: ch03-static-tauri
title: Verify offline native executable and SPA packaging
description: Verify offline native executable and SPA packaging.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [native-webview-platform:ch03-static-tauri:t01, native-webview-platform:ch03-static-tauri:t03]
read_set: []
files: [docs/usage/native-webview.md]
tests: []
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 20f04e21
last_verified_commit: 20f04e21
last_verified_at: "2026-11-29T02:03:35.969802+00:00"
verification_evidence: "112 tests with Firefox, 1 tool skip; real Tauri WKWebView on Apple arm64 cold launch and offline restart; verified wheel contents"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/169
    title: Vertebra issue 169
tags: [native-webview, platform]
---
# Verify offline native executable and SPA packaging

## Objective & Scope Boundary

Prove Tauri externalBin and frontendDist wiring. Verify current host without Python on PATH, and advertise only targets with native smoke evidence.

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
