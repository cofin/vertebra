---
type: Task
id: native-webview-platform:ch04-wasm-isolation:t02
chapter_id: ch04-wasm-isolation
title: Preserve WASM asset delivery through development and static builds
description: Preserve WASM asset delivery through development and static builds.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [native-webview-platform:ch04-wasm-isolation:t01]
read_set: [src/py/vertebra/cli/dev.py, src/py/vertebra/build/_assets.py]
files: [src/py/vertebra/cli/dev.py, src/py/vertebra/build/_assets.py, src/py/vertebra/build/_orchestrator.py, src/py/vertebra/build/spa.py, src/py/vertebra/framework/dev.py, src/py/vertebra/framework/_app.py, src/py/vertebra/build/_fallback.py, src/rs/vertebra-http/src/config.rs, src/rs/vertebra-http/src/server.rs, src/rs/vertebra-http/src/response.rs, src/rs/vertebra-http/src/assets.rs, src/rs/vertebra-http/src/dev_proxy.rs, src/rs/vertebra-http/src/lib.rs]
tests: [src/py/tests/unit/framework/test_wasm_static_assets.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 3e0f9ec3
last_verified_commit: 3e0f9ec3
last_verified_at: "2026-11-29T01:55:34.739191+00:00"
verification_evidence: "111 Python plus 25 final focused; 4 Rust; actual vtb dev Vite and native WASM/HMR smoke"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/170
    title: Vertebra issue 170
tags: [native-webview, platform]
---
# Preserve WASM asset delivery through development and static builds

## Objective & Scope Boundary

Wire app isolation into development/HMR, preserve .wasm MIME and compressed variants, and verify manifest asset delivery.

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
