---
type: Task
id: "native-websocket-routes:ch02:t09"
chapter_id: ch02-ingress-test-mode
title: Usage docs for ingress mode
description: Document realtime_transport="ingress" and recheck_realtime_sockets in the testing guide, including its fidelity limits, and link to it from the realtime guide.
status: draft
state: completed
priority: P3
verification_strategy: docs
worksheet_format: compact
depends_on: ["native-websocket-routes:ch02:t08"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - docs/usage/testing.md
  - docs/usage/queues-and-realtime.md
files:
  - docs/usage/testing.md
  - docs/usage/queues-and-realtime.md
tests: []
estimated_loc: 90
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 8165d410ccbb0637ce190c0ebc21f5ee5cf5d5f6
last_verified_at: 2026-12-11T17:01:16Z
last_verified_commit: d0fec075a9b6a3cffbde476dc00efd64426740dc
verification_evidence: "new testing.md snippet run with uv run python -: passed; scan_public_docstrings --check-leaks: passed; test_client_realtime_ingress.py: 10 passed"
sources:
  - id: testing-guide
    resource: repo:docs/usage/testing.md
    title: "Testing guide"
  - id: realtime-guide
    resource: repo:docs/usage/queues-and-realtime.md
    title: "Queues and realtime guide"
tags: [docs, testing, live-state]
---

## Objective & Scope Boundary

Add a "Testing LiveState through the ingress path" subsection [^testing-guide] and a link from "Other ASGI servers" [^realtime-guide]. Public docs name no internal labels or private paths.

## Bounded Read Manifest

- The two target pages and their snippet style.
- Chapter section 2.4 for behaviour and limits.

## Contracts & Edge Cases

- Cover enabling the mode, what runs for real (grants, admission, worker operations, close codes, fan-out), `recheck_realtime_sockets()`, and the backpressure that ends in the `1013` lag close.
- Limits: tests use the app's injected clock; `extensions={}` raises `ValueError` with `raise_server_exceptions=True` and otherwise closes `1011`; publications from code that calls `pubsub_publish` directly are not delivered; root-prefixed LiveState mounts keep the ASGI path.

## Test Matrix

| Check | Asserts |
| --- | --- |
| Snippet run | The new snippet runs with `SyncTestClient(app, realtime_transport="ingress")` |
| Leak scan | `tools.docs.scan_public_docstrings --check-leaks` passes |

## Verification

```bash
uv run --no-sync python -m tools.docs.scan_public_docstrings --check-leaks
uv run --no-sync pytest src/py/tests/unit/testing/test_client_realtime_ingress.py -q --tb=short
```

Run the new snippet once by piping it to `uv run --no-sync python -`.

## Acceptance Criteria

- Numbers match chapter section 2.4.

[^testing-guide]: repo:docs/usage/testing.md
[^realtime-guide]: repo:docs/usage/queues-and-realtime.md
