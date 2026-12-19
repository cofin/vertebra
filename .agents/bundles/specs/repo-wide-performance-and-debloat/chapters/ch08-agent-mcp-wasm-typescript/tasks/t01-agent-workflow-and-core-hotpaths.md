---
type: Task
id: "ch08:t01"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "Agent workflow DAG indexing, live-room isolation, and core hot paths"
description: "Index workflow frames by node with structural sharing, isolate concurrent live_room runs and cancellation cleanup, cache guard/tool/identity reflection and keys, fix SseFrame double encode, and bound/pipeline SSE hub Redis flushes."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/workflow/_topology.py
  - src/py/vertebra/agent/workflow/graph.py
  - src/py/vertebra/agent/workflow/scheduler.py
  - src/py/vertebra/agent/workflow/_runner.py
  - src/py/vertebra/agent/workflow/engine.py
  - src/py/vertebra/agent/core/guards.py
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/agent/core/identity.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/sse_hub.py
files:
  - src/py/vertebra/agent/workflow/_topology.py
  - src/py/vertebra/agent/workflow/graph.py
  - src/py/vertebra/agent/workflow/scheduler.py
  - src/py/vertebra/agent/workflow/_runner.py
  - src/py/vertebra/agent/workflow/engine.py
  - src/py/vertebra/agent/core/guards.py
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/agent/core/identity.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/sse_hub.py
tests:
  - src/py/tests/unit/agent/workflow/test_workflow.py
  - src/py/tests/unit/agent/workflow/test_dynamic.py
  - src/py/tests/unit/agent/workflow/test_graph.py
  - src/py/tests/unit/agent/workflow/test_scheduler.py
  - src/py/tests/unit/agent/core/test_guards.py
  - src/py/tests/unit/agent/core/test_schema.py
  - src/py/tests/unit/agent/core/test_identity.py
  - src/py/tests/unit/agent/core/test_sse.py
  - src/py/tests/unit/agent/core/test_sse_hub.py
estimated_loc: 340
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: wf-topology
    resource: repo:src/py/vertebra/agent/workflow/_topology.py
    title: "Workflow frame-key JSON decoding and local context copy"
  - id: wf-graph
    resource: repo:src/py/vertebra/agent/workflow/graph.py::WorkflowContext
    title: "WorkflowContext frame store and local execution state"
  - id: wf-scheduler
    resource: repo:src/py/vertebra/agent/workflow/scheduler.py
    title: "Workflow scheduler frame mutations and find_latest_node_frame calls"
  - id: wf-runner
    resource: repo:src/py/vertebra/agent/workflow/_runner.py
    title: "Workflow runner local context construction and prefix clearing"
  - id: wf-engine
    resource: repo:src/py/vertebra/agent/workflow/engine.py
    title: "Workflow engine live_room publishing and cancellation cleanup"
  - id: core-guards
    resource: repo:src/py/vertebra/agent/core/guards.py
    title: "GuardChain per-call inspect.signature and allocation"
  - id: core-schema
    resource: repo:src/py/vertebra/agent/core/schema.py
    title: "Tool reflection walk and confirmation predicate inspection"
  - id: core-identity
    resource: repo:src/py/vertebra/agent/core/identity.py
    title: "MtlsIdentitySource CIDR and IapIdentitySource JWK parsing"
  - id: core-sse
    resource: repo:src/py/vertebra/agent/core/sse.py
    title: "SseFrame.encode double UTF-8 and double id emission"
  - id: core-sse-hub
    resource: repo:src/py/vertebra/agent/core/sse_hub.py
    title: "HubStreamBroker unbounded _outbox and serial Redis flush"
tags:
  - agent
  - workflow
  - sse
  - performance
  - concurrency
---

# ch08:t01: Agent workflow DAG indexing, live-room isolation, and core hot paths

## Objective & Scope Boundary

Eliminate quadratic workflow frame decoding, per-call reflection across `agent/core`, `SseFrame` double encoding, and unbounded SSE hub outboxes to fulfill R8.1[^ch08-spec]. Scope covers only `workflow/{_topology,graph,scheduler,_runner,engine}.py` and `core/{guards,schema,identity,sse,sse_hub}.py`. Do not modify sessions, ACP, MCP, or bot modules owned by `ch08:t02`–`ch08:t05`.

## Bounded Read Manifest

- `src/py/vertebra/agent/workflow/_topology.py` — `find_latest_node_frame`, `clear_frames_for_prefix`, `build_local_context`[^wf-topology].
- `src/py/vertebra/agent/workflow/graph.py` — `WorkflowContext` (`frames` storage, initialization, and snapshot boundaries)[^wf-graph].
- `src/py/vertebra/agent/workflow/scheduler.py` — frame write/setdefault/pop mutations and `find_latest_node_frame` call sites[^wf-scheduler].
- `src/py/vertebra/agent/workflow/_runner.py` — `RunSession`, `node_worker`, `build_local_context`, and `clear_frames_for_prefix` call sites[^wf-runner].
- `src/py/vertebra/agent/workflow/engine.py` — `_publish_live_state`, `_execute_driven_run`, `_active_root_nodes`[^wf-engine].
- `src/py/vertebra/agent/core/guards.py` — `GuardChain`, `authorize`[^core-guards].
- `src/py/vertebra/agent/core/schema.py` — `Tool.__init__`, `Tool.call`, `_invoke_confirmation_predicate`[^core-schema].
- `src/py/vertebra/agent/core/identity.py` — `MtlsIdentitySource`, `IapIdentitySource`[^core-identity].
- `src/py/vertebra/agent/core/sse.py` — `SseFrame.encode`[^core-sse].
- `src/py/vertebra/agent/core/sse_hub.py` — `HubStreamBroker._outbox`, `_write_chain`[^core-sse-hub].

## Contracts & Edge Cases

- **Workflow frame index (`src/py/vertebra/agent/workflow/graph.py::WorkflowContext`, `_topology.py`, `scheduler.py`, `_runner.py`, `engine.py`)**: Maintain `latest_by_node` and parsed frame-key prefixes on `WorkflowContext` (kept in sync across every frame write, update, pop, and clear in `graph.py`, `scheduler.py`, `_runner.py`, `_topology.py`, and `engine.py`) so `find_latest_node_frame`, `clear_frames_for_prefix`, and `_active_root_nodes` never call `decode_json(key)` in a scan loop[^wf-topology][^wf-graph][^wf-scheduler][^wf-runner][^wf-engine]. Rebuild the index cleanly when `WorkflowContext` is constructed from deserialized snapshots without index fields.
- **Structural sharing (`_topology.py`)**: Replace ten per-node dict/set deep copies in `build_local_context` with copy-on-write views so read-only nodes share parent mappings while mutations never bleed across sibling branches[^wf-topology].
- **Concurrent `live_room` & cancellation (`engine.py`)**: Namespace or lock `live_room.state` updates by `run_id` when multiple runs share a `WorkflowEngine`[^wf-engine]. In `_execute_driven_run`, catch CAS `ValueError` and store errors inside `except asyncio.CancelledError:` and `TimeoutError` `shield_cleanup(_commit_tick(...))` so `CancelledError` propagates unmasked[^wf-engine].
- **Guard, Tool & Identity caches (`guards.py`, `schema.py`, `identity.py`)**:
  - Precompute `(target, takes_conn_pair)` in `GuardChain.__init__` and cache `GuardChain` instances by immutable guard tuple in `authorize()`[^core-guards].
  - Precompile parameter dispatch metadata and confirmation predicate arity in `Tool.__init__`; eliminate redundant `deepcopy` on schema/argument paths[^core-schema].
  - Cache parsed `ipaddress.ip_network` objects on `MtlsIdentitySource` and parsed `PyJWK` signing keys in `IapIdentitySource._index_jwks`; fast-path `LoweredHeaders` lookup without `.lower()` scanning[^core-identity].
- **SSE framing & hub bounds (`sse.py`, `sse_hub.py`)**:
  - Emit `id: <event_id>\n` once and encode `event_id` to UTF-8 once in `SseFrame.encode`, including when `event != "message"` or `retry_ms is not None`[^core-sse].
  - Bound `HubStreamBroker._outbox` with a configurable max length (dropping oldest or rejecting with `self.dropped += 1` accounting) and batch/pipeline Redis `append_capped` flushes per `_write_chain` turn[^core-sse-hub].

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| O(1) frame lookup & branch isolation | `test_workflow.py`, `test_dynamic.py` | 100-node DAG completes with zero frame-key JSON decodes; sibling branches see isolated writes; resumed snapshots rebuild `latest_by_node`. |
| Concurrent `live_room` & cancel CAS | `test_workflow.py`, `test_scheduler.py` | Two concurrent runs sharing `live_room` preserve per-run state; forced CAS `ValueError` during `CancelledError` re-raises `CancelledError`. |
| Cached reflection & keys | `test_guards.py`, `test_schema.py`, `test_identity.py` | Hot calls invoke `inspect.signature`, `ip_network`, and `PyJWK.from_dict` once at init/refresh, not per request. |
| Single `id:` line & bounded Redis flush | `test_sse.py`, `test_sse_hub.py` | `SseFrame(event="custom", event_id="1", retry_ms=500).encode()` emits exactly one `id: 1\n`; `_outbox` overflow increments `dropped`; burst writes flush via pipelined batch. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/workflow/_topology.py src/py/vertebra/agent/workflow/graph.py src/py/vertebra/agent/workflow/scheduler.py src/py/vertebra/agent/workflow/_runner.py src/py/vertebra/agent/workflow/engine.py src/py/vertebra/agent/core/guards.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/core/identity.py src/py/vertebra/agent/core/sse.py src/py/vertebra/agent/core/sse_hub.py
uv run --no-sync mypy src/py/vertebra/agent/workflow/_topology.py src/py/vertebra/agent/workflow/graph.py src/py/vertebra/agent/workflow/scheduler.py src/py/vertebra/agent/workflow/_runner.py src/py/vertebra/agent/workflow/engine.py src/py/vertebra/agent/core/guards.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/core/identity.py src/py/vertebra/agent/core/sse.py src/py/vertebra/agent/core/sse_hub.py
uv run --no-sync pytest src/py/tests/unit/agent/workflow src/py/tests/unit/agent/core/test_guards.py src/py/tests/unit/agent/core/test_schema.py src/py/tests/unit/agent/core/test_identity.py src/py/tests/unit/agent/core/test_sse.py src/py/tests/unit/agent/core/test_sse_hub.py -q --tb=short
```

## Acceptance Criteria

- Workflow DAG execution achieves +30–60% speedup on multi-node benchmarks without breaking snapshot serialization.
- Concurrent `live_room` runs never clobber sibling run state, and CAS conflict during cancellation always re-raises `CancelledError`.
- `SseFrame.encode` emits one `id:` line per frame; `HubStreamBroker._outbox` stays bounded and pipelines Redis flushes.
- All ruff, mypy, and targeted pytest suites pass with zero regressions.

[^ch08-spec]: `../spec.md`
[^wf-topology]: `src/py/vertebra/agent/workflow/_topology.py`
[^wf-graph]: `src/py/vertebra/agent/workflow/graph.py::WorkflowContext`
[^wf-scheduler]: `src/py/vertebra/agent/workflow/scheduler.py`
[^wf-runner]: `src/py/vertebra/agent/workflow/_runner.py`
[^wf-engine]: `src/py/vertebra/agent/workflow/engine.py`
[^core-guards]: `src/py/vertebra/agent/core/guards.py`
[^core-schema]: `src/py/vertebra/agent/core/schema.py`
[^core-identity]: `src/py/vertebra/agent/core/identity.py`
[^core-sse]: `src/py/vertebra/agent/core/sse.py`
[^core-sse-hub]: `src/py/vertebra/agent/core/sse_hub.py`
