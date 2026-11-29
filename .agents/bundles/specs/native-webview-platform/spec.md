---
type: Spec
flow_id: native-webview-platform
title: Vertebra native webview platform
description: Issue-backed native webview features on the active feature branch.
status: stable
state: completed
planning_quality: standard
plan_revision: 1
plan_commit: f0075cc4
planning_status: complete
has_chapters: true
chapters: [ch01-passkey-oauth, ch02-client-auth-live, ch03-static-tauri, ch04-wasm-isolation]
current_chapter: null
current_task: null
generated: {by: flow/0.35.0, at: "2026-11-29T00:07:20.489060+00:00"}
sources:
  - id: research
    resource: .agents/bundles/research/native-webview-platform_20261128.md
    title: Verified native webview platform plan
tags: [native-webview, platform]
last_reviewed_commit: 4a66a64f
last_reviewed_chapter: ch04-wasm-isolation
---
# Vertebra native webview platform

<!-- truth: start -->
The same feature branch delivers the four tracked native webview features through shared Vertebra build, identity, realtime and asset APIs.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the verified release baseline and requirements from the existing research brief. [^research]

## 2. Requirements, Concrete Contracts & Architecture

The same feature branch delivers the four tracked native webview features through shared Vertebra build, identity, realtime and asset APIs.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The native webview and browser guides, framework knowledge and frontend knowledge describe verified platform behavior.

## 4. Requirement-to-Task Traceability Matrix

- ch01-passkey-oauth implements issue #167.
- ch02-client-auth-live implements issue #168.
- ch03-static-tauri implements issue #169.
- ch04-wasm-isolation implements issue #170.

## 5. Implementation Plan

- [x] [4a66a64f] ch01-passkey-oauth — Passkeys, OAuth2 and native app associations (chapters/ch01-passkey-oauth/spec.md)
- [x] [4a66a64f] ch02-client-auth-live — Bearer auth for the client SDK and LiveState (chapters/ch02-client-auth-live/spec.md)
- [x] [4a66a64f] ch03-static-tauri — Static SPA export and Tauri desktop sidecars (chapters/ch03-static-tauri/spec.md)
- [x] [4a66a64f] ch04-wasm-isolation — WASM delivery and scoped cross-origin isolation (chapters/ch04-wasm-isolation/spec.md)

### Chapter Recovery Checkpoint

Run the affected entrypoint tests and lint in the fast gate. Record native platform and browser evidence before closeout.

## 6. Current State & Remaining Plan Snapshot

Use the worksheet state and its declared verification to track the active work.

[^research]: [Native webview platform research](../../research/native-webview-platform_20261128.md).
