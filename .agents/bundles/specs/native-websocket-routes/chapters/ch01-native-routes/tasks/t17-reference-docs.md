---
type: Task
id: "native-websocket-routes:ch01:t17"
chapter_id: ch01-native-routes
title: Reference docs
description: Add mkdocstrings entries for WebSocket, WebSocketRouteOptions, and the module-level websocket decorator, and confirm every target imports.
status: draft
state: completed
priority: P3
verification_strategy: docs
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t15"]
read_set:
  - docs/reference/vertebra.md
files:
  - docs/reference/vertebra.md
tests: []
estimated_loc: 25
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 5f60d582c
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "reference targets import; scan_public_docstrings --check-leaks passed"
sources:
  - id: reference
    resource: repo:docs/reference/vertebra.md
    title: "Core reference page with ::: targets"
tags: [docs, reference]
---

## Objective & Scope Boundary

Add reference entries next to `Route` [^reference].

## Bounded Read Manifest

- `docs/reference/vertebra.md`: the `::: vertebra.framework._router.Route` block and its options.

## Contracts & Edge Cases

- Add `::: vertebra.framework._websocket.WebSocket`, `::: vertebra.framework._router.WebSocketRouteOptions`, and `::: vertebra.framework._router.websocket` with the same options as `Route`.
- `Vertebra.websocket` appears through the existing `Vertebra` entry.

## Test Matrix

| Check | Asserts |
| --- | --- |
| Import check | Each `:::` target resolves |
| Leak scan | No internal labels in docstrings |

## Verification

```bash
uv run --no-sync python -c "from vertebra.framework._websocket import WebSocket; from vertebra.framework._router import WebSocketRouteOptions, websocket"
uv run --no-sync python -m tools.docs.scan_public_docstrings --check-leaks
```

## Acceptance Criteria

- Both commands succeed.

[^reference]: repo:docs/reference/vertebra.md
