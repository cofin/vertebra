---
type: Task
id: "testing-and-route-codegen:t03"
flow_id: testing-and-route-codegen
title: "Bind Request.url_for in vertebra-py with GC tracking and Worker batch binding (#281)"
description: "Add OnceLock<Py<PyAny>> app binding with GC traverse/track, Request.from_parts(..., app=None), RequestBatch._bind_app, Request.url_for(name, **path_params), Worker batch binding, and _vertebra.pyi stub updates."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/request.rs"
  - "src/rs/vertebra-py/src/wsgi/environ.rs"
  - "src/rs/vertebra-py/src/asgi/scope.rs"
  - "src/py/vertebra/_vertebra.pyi"
  - "src/py/vertebra/server/worker.py"
files:
  - "src/rs/vertebra-py/src/request.rs"
  - "src/rs/vertebra-py/src/wsgi/environ.rs"
  - "src/rs/vertebra-py/src/asgi/scope.rs"
  - "src/py/vertebra/_vertebra.pyi"
  - "src/py/vertebra/server/worker.py"
tests:
  - "src/py/tests/unit/ffi/test_request_url_for.py"
estimated_loc: 220
plan_revision: 1
plan_commit: 85e8cb98
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T15:12:00Z"
last_verified_commit: a4adc64f
last_reviewed_commit: a4adc64f
verification_evidence: "cargo fmt/clippy -D warnings + 66 vertebra-py tests + stubtest + 9 test_request_url_for passed"
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T15:12:00Z"
commit: null
sources:
  - id: primary
    resource: src/rs/vertebra-py/src/request.rs
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Bind Request.url_for in vertebra-py with GC tracking and Worker batch binding (#281)

## Objective & Scope Boundary

Add OnceLock<Py<PyAny>> app binding with GC traverse/track, Request.from_parts(..., app=None), RequestBatch._bind_app, Request.url_for(name, **path_params), Worker batch binding, and _vertebra.pyi stub updates. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `src/rs/vertebra-py/src/request.rs` — Primary implementation target.
