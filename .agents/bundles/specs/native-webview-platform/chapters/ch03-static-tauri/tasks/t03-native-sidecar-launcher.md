---
type: Task
id: native-webview-platform:ch03-static-tauri:t03
chapter_id: ch03-static-tauri
title: Emit a native target-triple executable for Tauri
description: Emit a native target-triple executable for Tauri.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [native-webview-platform:ch03-static-tauri:t02]
read_set: [src/py/vertebra/cli/build.py, src/py/vertebra/build/packaging/onefile.py, src/py/vertebra/build/packaging/_onefile_extract.py]
files: [src/py/vertebra/cli/build.py, src/py/vertebra/build/packaging/onefile.py, src/py/vertebra/build/packaging/standalone.py, src/py/vertebra/build/packaging/_tauri_launcher/Cargo.toml, src/py/vertebra/build/packaging/_tauri_launcher/Cargo.lock, src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs]
tests: [src/py/tests/unit/build/test_tauri_sidecar.py]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: dd5e0ab3
last_verified_commit: dd5e0ab3
last_verified_at: "2026-11-29T01:41:05.793788+00:00"
verification_evidence: "8 native sidecar/staging tests, 17 legacy tests, isolated Clippy, ad-hoc signed Mach-O smoke; Maturin sdist includes launcher sources"
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/169
    title: Vertebra issue 169
tags: [native-webview, platform]
---
# Emit a native target-triple executable for Tauri

## Objective & Scope Boundary

Implement --tauri-sidecar for standalone onefile. Embed the payload in a native launcher with atomic private extraction and correct exit/termination. Preserve the established launcher mode.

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
