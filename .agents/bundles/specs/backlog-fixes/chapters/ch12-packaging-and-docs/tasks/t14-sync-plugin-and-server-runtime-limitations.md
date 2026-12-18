---
type: Task
id: "ch12:t14"
chapter_id: ch12-packaging-and-docs
title: "Sync plugin and server runtime limitation chapters (#529)"
description: "Update plugin-limitations.md and server-runtime-limitations.md against live source after ch08, ch09, and ch10 fixes."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/framework/plugin-limitations.md:99-130"
  - ".agents/bundles/knowledge/domains/server/server-runtime-limitations.md:158-180"
files:
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
tests: []
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: plugin-limits
    resource: "repo:.agents/bundles/knowledge/domains/framework/plugin-limitations.md"
    title: "Built-in framework plugin limitations"
  - id: server-runtime-limits
    resource: "repo:.agents/bundles/knowledge/domains/server/server-runtime-limitations.md"
    title: "Server runtime, streaming, SHM pub/sub, and profiling limitations"
tags:
  - okf-docs
  - limitations
  - plugins
  - server-runtime
  - issue-529
---

## Objective & Scope Boundary

Sync `plugin-limitations.md` and `server-runtime-limitations.md` against live source after `ch08`, `ch09`, and `ch10` land, removing resolved defect statements and retaining verified operational boundaries.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` and `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/framework/plugin-limitations.md:99-130` — rate-limit buckets, CSRF expiry/session binding, `TelemetryPlugin` `before_send` coverage, multi-app plugin/store refcounting, `KVSessionStore`/`SQLSpecSessionStore` atomic index writes, `AsgiWebSocketRegistry` session rechecks, and `StaticFilesPlugin` `Range` support[^plugin-limits]
- `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md:158-180` — `SharedQueueBackend` capacity/spill, SHM `pubsub_publish` payloads above 256 bytes, `/debug/pprof/heap`, and streamed middleware behavior[^server-runtime-limits]

## Contracts & Edge Cases

1. **`domains/framework/plugin-limitations.md`**:
   - Remove resolved `ch09` and `ch10` defect claims. Cover shared default rate-limit buckets, CSRF expiry/session binding, `before_send`/telemetry span coverage on streaming/tuple/Arrow/storage responses, multi-app `InertiaPlugin`/`QueuePlugin`/`StoresPlugin` sharing/close handling, atomic session index writes, WebSocket session rechecks, and `StaticFilesPlugin`/`SPAPlugin` Python `Range` support.
   - Retain verified boundaries (for example optional `cryptography`/`brotli` extras, `PasskeyConfig` attestation defaults, and root-mount protected name shadowing).
2. **`domains/server/server-runtime-limitations.md`**:
   - Remove resolved `ch08` and `ch10` defect claims (`SharedQueueBackend` fixed capacity without spill, SHM `pubsub_publish` rejecting payloads above `256` bytes, `/debug/pprof/heap` unconditional `404`, and middleware streaming limitations fixed in `ch10`).
   - Retain verified boundaries (progressive streaming header flush, Windows `NotImplementedError` for SHM, RSGI 1.6 WebSocket subprotocol limit, and HTTP/1.1 `TE: trailers` rule).

## Test Matrix

- Every updated bullet matches post-`ch10` live code with verified `sources:` `repo:` URIs.
- `bb okf validate --strict --json` reports zero errors on both files.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Resolved `ch08`, `ch09`, and `ch10` defects are removed from `plugin-limitations.md` and `server-runtime-limitations.md`.
- `bb okf validate --strict --json` and `make review-check` pass with zero findings.
