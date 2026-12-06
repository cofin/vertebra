---
type: Task
id: "ch01-server-runtime:t05"
chapter_id: ch01-server-runtime
title: "Narrow telemetry suppress(Exception) blocks"
description: "Review the 13 suppress(Exception) blocks in telemetry/plugin.py and remove the ones that wrap Vertebra-owned code, keeping those around third-party OpenTelemetry calls and shutdown cleanup."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/telemetry/plugin.py::_evict_entries"
  - "src/py/vertebra/telemetry/plugin.py::_on_request_exception"
  - "src/py/vertebra/telemetry/plugin.py::_open_request_span"
  - "src/py/vertebra/telemetry/plugin.py::_make_before_send_hook"
  - "src/py/vertebra/telemetry/otel.py"
files:
  - src/py/vertebra/telemetry/plugin.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
tests:
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
estimated_loc: 60
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 16"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R2 swallowed-error rule"
tags:
  - telemetry
  - errors
---

# Narrow telemetry `suppress(Exception)` blocks

## Objective & Scope Boundary

`telemetry/plugin.py` wraps 13 calls in `suppress(Exception)` on the per-request finalize hook [^scout]. Apply R2: keep a block only when it is cancellation-safe cleanup or wraps a third-party OpenTelemetry SDK call [^root-spec]. Remove the rest. Class: `behavior_change`, internal; an error in Vertebra's own bridge now surfaces instead of vanishing.

## Bounded Read Manifest

- `src/py/vertebra/telemetry/plugin.py`: `_remove_log_handler`, `_evict_entries`, `_flush_open_spans`, `_on_request_exception`, `_open_request_span`, `_provide_trace_context`, `_make_before_send_hook`, and the shutdown path.
- `src/py/vertebra/telemetry/otel.py` for which calls reach the OpenTelemetry SDK.

## Contracts & Edge Cases

- For each block, write one row in the table below before editing: the call inside, whether it reaches OpenTelemetry SDK code (`span.end`, `span.set_status`, `span.record_exception`, exporter, `context.detach`), and the decision.
- Keep blocks around `context.detach` tokens and `span.end()` during eviction and shutdown; these run in cleanup.
- Remove blocks around Vertebra-owned helpers that cannot raise for valid inputs, such as attribute dict builders and `TraceContext` construction.
- Narrow `suppress(Exception)` to the specific exception type when the SDK documents one.
- A removed block must not let an exception escape from the before-send hook into the response path without a test that shows the intended outcome.

| Line context | Inner call | Decision |
| --- | --- | --- |
| Fill in during execution | | |

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Normal request span | Request through `TelemetryPlugin` | Span opened and ended |
| Request exception | Handler raises | Span records the exception and ends |
| Eviction of stale spans | Entries past the TTL | Spans ended, no error |
| Kept SDK failure | Patched `span.end` raising | Request still completes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/telemetry/test_telemetry_and_platform.py -q --tb=short
```

## Acceptance Criteria

- Each remaining `suppress` in `telemetry/plugin.py` wraps cleanup or a third-party SDK call, as recorded in the table.
- The telemetry suite passes.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 16.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R2 swallowed-error rule.
