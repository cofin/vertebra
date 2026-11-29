---
type: Task
id: native-webview-platform:ch04-wasm-isolation:t01
chapter_id: ch04-wasm-isolation
title: Apply scoped COOP, COEP and CORP for threaded WASM
description: Apply scoped COOP, COEP and CORP for threaded WASM.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/framework/_app.py, src/py/vertebra/cli/run.py, src/rs/vertebra-http/src/assets.rs, src/rs/vertebra-http/src/response.rs, src/rs/vertebra-http/src/main.rs]
files: [src/py/vertebra/__init__.py, src/py/vertebra/framework/__init__.py, src/py/vertebra/cli/plugin_registry.py, src/rs/vertebra-http/src/config.rs, src/rs/vertebra-http/src/server.rs, src/py/vertebra/framework/_app.py, src/py/vertebra/cli/run.py, src/rs/vertebra-http/src/assets.rs, src/rs/vertebra-http/src/response.rs, src/rs/vertebra-http/src/main.rs]
tests: [src/py/tests/unit/framework/test_cross_origin_isolation.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 0333f76a
last_verified_commit: 0333f76a
last_verified_at: "2026-11-29T00:24:14.217253+00:00"
verification_evidence: 38 scoped Python tests and 19 native Rust tests
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/170
    title: Vertebra issue 170
tags: [native-webview, platform]
---
# Apply scoped COOP, COEP and CORP for threaded WASM

## Objective & Scope Boundary

Implement off, require-corp and credentialless policy. Scope to known frontend documents, workers and private assets. Preserve unrelated route behavior and conditional replies.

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
