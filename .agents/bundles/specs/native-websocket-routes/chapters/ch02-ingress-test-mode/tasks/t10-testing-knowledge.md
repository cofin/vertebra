---
type: Task
id: "native-websocket-routes:ch02:t10"
chapter_id: ch02-ingress-test-mode
title: Testing and LiveState knowledge
description: Update the polyglot test matrix and LiveState knowledge chapters for native WebSocket dispatch in tests, ingress test mode, the extracted Rust admit_upgrade, and the shared vectors.
status: draft
state: completed
priority: P3
verification_strategy: docs
worksheet_format: compact
depends_on: ["native-websocket-routes:ch02:t05", "native-websocket-routes:ch02:t09"]
read_set:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
files:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
tests: []
estimated_loc: 40
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 2081c51f75883b9a7134e8ad0ec1828086b5a598
last_verified_at: 2026-12-11T16:38:51Z
last_verified_commit: 2081c51f75883b9a7134e8ad0ec1828086b5a598
verification_evidence: "flow okf validate .agents/bundles: 0 errors, 0 warnings"
sources:
  - id: test-matrix
    resource: repo:.agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Polyglot test matrix"
  - id: live-state
    resource: repo:.agents/bundles/knowledge/domains/framework/live-state.md
    title: "LiveState knowledge chapter"
tags: [knowledge, okf, testing]
---

## Objective & Scope Boundary

Record the new test surfaces [^test-matrix] [^live-state] in present tense with sources.

## Bounded Read Manifest

- Both chapters, their truth blocks, and their `sources`.

## Contracts & Edge Cases

- `polyglot-test-matrix.md`, section 6: native WebSocket routes in the test client, `realtime_transport="ingress"`, and `realtime::tests::admission_vectors` with the shared vector file.
- `live-state.md`, "In-process tests": the ingress mode, the sink seam, and the extracted `admit_upgrade`.
- Truth blocks stay at 40 lines or fewer.

## Test Matrix

| Check | Asserts |
| --- | --- |
| OKF validation | No errors |

## Verification

```bash
flow okf validate .agents/bundles
```

## Acceptance Criteria

- Validation passes, and new claims cite their source files.

## Notes & Discoveries

Section 6 of the test matrix also lists native WebSocket routes as the first `websocket_connect` target, replacing the statement that Vertebra has no native WebSocket route type.

[^test-matrix]: repo:.agents/bundles/knowledge/testing/polyglot-test-matrix.md
[^live-state]: repo:.agents/bundles/knowledge/domains/framework/live-state.md
