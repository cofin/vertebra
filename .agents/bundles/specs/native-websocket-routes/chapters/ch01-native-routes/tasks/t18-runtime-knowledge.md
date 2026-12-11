---
type: Task
id: "native-websocket-routes:ch01:t18"
chapter_id: ch01-native-routes
title: Runtime knowledge chapters
description: Update the routing, worker-runner, and worker-protocol knowledge chapters for native WebSocket routes, request seeds, router precedence, and startup errors.
status: draft
state: completed
priority: P3
verification_strategy: docs
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t12", "native-websocket-routes:ch01:t16"]
read_set:
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
files:
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
tests: []
estimated_loc: 60
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: ff02dbd79
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "flow okf validate: 0 errors, 0 warnings"
sources:
  - id: routing-knowledge
    resource: repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md
    title: "Routing and app knowledge chapter"
  - id: runners-knowledge
    resource: repo:.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
    title: "ASGI and WSGI runners knowledge chapter"
  - id: protocols-knowledge
    resource: repo:.agents/bundles/knowledge/domains/server/worker-and-protocols.md
    title: "Worker and protocols knowledge chapter"
tags: [knowledge, okf, websocket]
---

## Objective & Scope Boundary

Keep the OKF chapters current, in present tense, with sources for every new claim.

## Bounded Read Manifest

- The three chapters, their truth blocks, and their `sources`.

## Contracts & Edge Cases

- `routing-and-app.md` [^routing-knowledge]: WebSocket routes live in `websocket_routes`; legacy `WS` normalizes; servable means async with a parameter annotated with Vertebra's `WebSocket`; seed types with app-registry providers and `TypeDependency` for providers; `receive_route` gives `SecurityPlugin` its plan.
- `asgi-and-wsgi-runners.md` [^runners-knowledge]: replace "Native routes are never WebSocket targets, and a path whose longest covering mount is WSGI is rejected with `404` instead of reaching a shorter mount." with "Native WebSocket routes match first; otherwise the longest covering mount serves, and a path whose longest covering mount is WSGI is rejected with `404` instead of reaching a shorter mount."
- `worker-and-protocols.md` [^protocols-knowledge]: add `NativeWebSocketRouter` and `NativeWebSocketApp` to the adapter table; startup compilation and `WorkerStartupError`; primary-loop sessions; one-request batches for reserved IDs and the defensive filter.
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

- Validation passes, and each chapter cites the source files it describes.

[^routing-knowledge]: repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md
[^runners-knowledge]: repo:.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
[^protocols-knowledge]: repo:.agents/bundles/knowledge/domains/server/worker-and-protocols.md
