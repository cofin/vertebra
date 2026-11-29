---
type: Task
id: native-webview-platform:ch04-wasm-isolation:t04
chapter_id: ch04-wasm-isolation
title: Verify cross-origin isolation and a threaded worker
description: Verify cross-origin isolation and a threaded worker.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [native-webview-platform:ch04-wasm-isolation:t01, native-webview-platform:ch04-wasm-isolation:t02, native-webview-platform:ch04-wasm-isolation:t03]
read_set: []
files: [docs/usage/frontend-and-ssr.md]
tests: []
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 4a66a64f
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/170
    title: Vertebra issue 170
tags: [native-webview, platform]
last_verified_commit: 4a66a64f
last_verified_at: "2026-11-29T02:53:38.051053+00:00"
verification_evidence: "Chrome verifies both isolation modes through vtb dev and vtb run, shared-memory worker WASM, failure paths for blocked subresources, and WebGPU compute."
---
# Verify cross-origin isolation and a threaded worker

## Objective & Scope Boundary

Verify isolation headers through real serving paths and exercise crossOriginIsolated, SharedArrayBuffer and WebAssembly. Document Tauri response headers and the independent WebGPU capability check.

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

[^upstream-issue]: [Vertebra #170](https://github.com/cofin/vertebra/issues/170).
