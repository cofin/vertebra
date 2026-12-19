---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch04-agent-and-apex
title: "Validate provider streams, workflows, A2UI, and APEX"
description: "Limit provider requests, validate tool inputs before dispatch, and isolate APEX mutations and pooled sessions."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T02:22:29Z
tags: [agents, apex, compatibility]
sources:
  - id: transport
    resource: "repo:src/py/vertebra/agent/providers/_http.py::ProviderTransport"
    title: "Native client ownership"
  - id: hops
    resource: "repo:src/py/vertebra/agent/providers/_http.py::stream_batches"
    title: "Continuation and replay"
  - id: ui
    resource: "repo:src/py/vertebra/agent/ui/a2ui.py::is_reserved_a2ui_tool"
    title: "A2UI tool classification"
  - id: plan
    resource: "repo:src/py/vertebra/agent/workflow/plan.py::WorkflowPlan"
    title: "Workflow validation"
  - id: gateway
    resource: "repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway"
    title: "Page tool registration"
  - id: session
    resource: "repo:src/py/vertebra/extensions/apex/session.py::OracleSessionManager"
    title: "Pooled session lifecycle"
  - id: ords
    resource: "repo:src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator"
    title: "ORDS catalog generation"
---
# Validate provider streams, workflows, A2UI, and APEX

## 1. Specification, Context & Provenance

<!-- truth: start -->
R4 prevents invalid tool calls from reaching providers or changing application data. The transport opens native streams and the iterator combines continuation results.[^transport][^hops] Workflow validation and page registration can reject invalid inputs before dispatch.[^plan][^gateway]
<!-- truth: end -->

## 2. Requirements, Concrete Contracts & Architecture

- R4.1: Set keyword-only defaults of `max_frame_bytes=16_777_216`, `max_buffered_bytes=1_048_576`, `timeout_s=None`, and `max_hops=16`. Count the initial request. Release each stream once and emit tool calls only on terminal success.[^hops]
- R4.2: Reject blank or missing tool result IDs before I/O. Keep local chat keyless. Preserve each provider's rules for headers, instructions, history, cache points, and safety settings.[^transport]
- R4.3: Match reserved tools by exact name. Normalize typed metadata before resolving every resource URI. Treat explicit template defaults as overrides.[^ui]
- R4.4: Validate literals at planning time and resolved arguments before dispatch. Choose the step timeout, tool timeout, then 60 seconds in that order. Respect the outer deadline.[^plan]
- R4.5: Require complete bindings or an explicit unbound dry run. Check confirmation, finite nonnegative amounts, and tracked ETags before writing.[^gateway]
- R4.6: Check configured handoff claims and clear session metadata even after partial attachment.[^session]
- R4.7: Encode individual ORDS path values. Pass trace context outside payloads. Resolve local references before publishing any endpoint. Close only owned transports.[^ords]

### Alternatives Considered

Depth and locality score from 1 to 5, with 5 best. Counts cover the six provider modules in t03 through t08.

| Interface | Depth | Locality | Adapters | Decision |
| --- | --- | --- | --- | --- |
| Shared transport options and iterator budget [^transport][^hops] | 5 | 5 | 6 existing | Choose. One iterator controls cleanup and usage totals while each module owns its wire format. |
| Separate continuation loop per provider [^hops] | 2 | 1 | 6 existing | Reject. Each cancellation or accounting change requires six fixes. |

### Non-Goals

Keep the watchdog limited to checkpoint lifetime defaults. Exclude additional bots, remote sandboxes, and external schema fetching.

### Failure Modes

Raise `ValueError` before exceeding the hop limit. Missing usage makes the total unknown, not zero. Preserve cancellation and report sanitized workflow outcome codes. Record stale writes as conflicts. Reject cyclic references without publishing a partial catalog.

## 3. Documentation & OKF Knowledge Plan

Pass the focused test results to chapter 7 for `agent/providers-ui-and-workflow-limitations.md` and `extensions/codegen-grpc-apex-broker-limitations.md` under `.agents/bundles/knowledge/domains/`. Distinguish offline coverage from live provider and database checks.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks | Observable result |
| --- | --- | --- |
| R4.1 | t01, t02 | No excess request, duplicate close, or invented usage total. |
| R4.2 | t03, t04, t05, t06, t07, t08 | Captured requests preserve provider payloads. Invalid IDs send nothing. |
| R4.3 | t09, t10, t11, t12 | Custom names stay visible and invalid links fail registration. |
| R4.4 | t13, t14 | Invalid steps never run. Private errors stay out of checkpoints. |
| R4.5 | t15, t16, t17 | Dry runs, denied actions, and stale updates produce no writes. |
| R4.6 | t18, t19 | Invalid claims fail and the next borrower sees no prior identity. |
| R4.7 | t20, t21, t22 | Paths preserve segment boundaries and borrowed clients remain usable. |

## 5. Implementation Plan

After chapter 3 passes review, start t01, t09, t13, and t15 independently. Follow worksheet dependencies for shared tests. Run each worksheet's focused checks, then verify the chapter offline.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent src/py/tests/unit/extensions/apex
uv run --no-sync ruff check src/py/vertebra/agent src/py/vertebra/extensions/apex src/py/tests/unit/agent src/py/tests/unit/extensions/apex
```

## 6. Current State & Remaining Plan Snapshot

All tasks await chapter 3. Complete the checks and review before chapter 5.

- [x] [20626e04] [t01: Limit native provider requests](tasks/t01-transport.md)
- [x] [20626e04] [t02: Stop continuations and account for every hop](tasks/t02-continuations.md)
- [x] [20626e04] [t03: Keep local chat endpoints keyless](tasks/t03-chat.md)
- [x] [20626e04] [t04: Correlate named Ollama results](tasks/t04-ollama.md)
- [x] [20626e04] [t05: Protect Anthropic request headers](tasks/t05-anthropic.md)
- [x] [20626e04] [t06: Separate Responses instructions from input](tasks/t06-responses.md)
- [x] [20626e04] [t07: Encode Bedrock errors and cache points](tasks/t07-bedrock.md)
- [x] [20626e04] [t08: Bound Google continuations and isolate history](tasks/t08-google.md)
- [x] [20626e04] [t09: Normalize typed A2UI payloads and exact names](tasks/t09-ui-inputs.md)
- [x] [20626e04] [t10: Apply exact tool visibility through MCP](tasks/t10-ui-routing.md)
- [x] [20626e04] [t11: Validate every A2UI resource target](tasks/t11-ui-links.md)
- [x] [20626e04] [t12: Reset inherited surface settings](tasks/t12-templates.md)
- [x] [20626e04] [t13: Validate static and bound workflow arguments](tasks/t13-step-schema.md)
- [x] [20626e04] [t14: Apply step deadlines and sanitize workflow failures](tasks/t14-deadlines.md)
- [x] [5fdab9df] [t15: Require executable APEX page bindings](tasks/t15-bindings.md)
- [x] [5fdab9df] [t16: Enforce nonnegative limits and mutation approval](tasks/t16-policy.md)
- [x] [5fdab9df] [t17: Reject stale offline updates before writes](tasks/t17-etags.md)
- [x] [5fdab9df] [t18: Verify scoped APEX handoff claims](tasks/t18-claims.md)
- [x] [5fdab9df] [t19: Remove session metadata before pool return](tasks/t19-pool-cleanup.md)
- [x] [5fdab9df] [t20: Encode ORDS paths and propagate trace context](tasks/t20-ords-paths.md)
- [x] [5fdab9df] [t21: Resolve local ORDS request schemas](tasks/t21-ords-schemas.md)
- [x] [5fdab9df] [t22: Close only owned ORDS clients](tasks/t22-ords-ownership.md)
