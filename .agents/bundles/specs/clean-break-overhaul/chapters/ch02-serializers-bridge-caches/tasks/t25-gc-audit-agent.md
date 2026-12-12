---
type: Task
id: "ch02:t25"
chapter_id: ch02-serializers-bridge-caches
title: "Audit explicit gc=False structs & is_struct checks across vertebra.agent"
description: "Remove gc=False from all 45 remaining cyclic-capable explicit class headers (including a2a/wire.py::_Wire covering its 12 cyclic subclasses, ListenRegistration, and MCPContinuationRecord) and dynamic tool schema defstruct across vertebra.agent, and adopt msgspec.inspect.is_struct/is_struct_type in MCP helpers."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/agent/core/cursor.py:22-38"
  - "src/py/vertebra/agent/core/schema.py:482-498"
  - "src/py/vertebra/agent/a2a/tasks.py:40-52"
  - "src/py/vertebra/agent/a2a/tasks.py:486-500"
  - "src/py/vertebra/agent/a2a/wire.py:77-116"
  - "src/py/vertebra/agent/controller.py:64-122"
  - "src/py/vertebra/agent/controller.py:528-536"
  - "src/py/vertebra/agent/mcp/_core/subscriptions.py:304-316"
  - "src/py/vertebra/agent/mcp/auth.py:408-420"
  - "src/py/vertebra/agent/mcp/auth.py:482-492"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py:36-48"
  - "src/py/vertebra/agent/mcp/extensions.py:84-122"
  - "src/py/vertebra/agent/mcp/extensions.py:222-235"
  - "src/py/vertebra/agent/mcp/mrtr.py:148-160"
  - "src/py/vertebra/agent/mcp/mrtr.py:330-340"
  - "src/py/vertebra/agent/mcp/mrtr.py:888-896"
  - "src/py/vertebra/agent/mcp/_core/tools.py:1158-1168"
  - "src/py/vertebra/agent/mcp/tasks.py:802-816"
  - "src/py/vertebra/agent/runtime.py:60-76"
  - "src/py/vertebra/agent/runtime.py:118-135"
  - "src/py/vertebra/agent/runtime.py:188-240"
files:
  - src/py/vertebra/agent/a2a/grpc_routes.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/a2a/wire.py
  - src/py/vertebra/agent/acp/models.py
  - src/py/vertebra/agent/acp/sessions.py
  - src/py/vertebra/agent/agents.py
  - src/py/vertebra/agent/controller.py
  - src/py/vertebra/agent/core/cursor.py
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/agent/mcp/_core/subscriptions.py
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/auth.py
  - src/py/vertebra/agent/mcp/events.py
  - src/py/vertebra/agent/mcp/experimental/files.py
  - src/py/vertebra/agent/mcp/experimental/interceptors.py
  - src/py/vertebra/agent/mcp/experimental/tool_annotations.py
  - src/py/vertebra/agent/mcp/experimental/variants.py
  - src/py/vertebra/agent/mcp/extensions.py
  - src/py/vertebra/agent/mcp/mrtr.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/webmcp.py
  - src/py/vertebra/agent/planning.py
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/telemetry.py
  - src/py/vertebra/agent/ui/builder.py
  - src/py/vertebra/agent/workflow_store.py
tests:
  - src/py/tests/unit/agent/test_telemetry.py
estimated_loc: 100
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: agent-schema
    resource: "repo:src/py/vertebra/agent/core/schema.py::SchemaBuilder"
    title: "Agent callable parameter defstruct schema builder"
  - id: agent-telemetry
    resource: "repo:src/py/vertebra/agent/telemetry.py::AgentAuditEvent"
    title: "Agent telemetry audit event struct"
tags:
  - gc-safety
  - msgspec
  - agent
  - mcp
completed_at: 2026-12-12T21:04:44Z
blocked_reason: null
---

## Objective & Scope Boundary

Remove explicit `gc=False` from all remaining cyclic-capable `msgspec.Struct` definitions (including transitive container structs and `msgspec.defstruct(..., gc=False)` in `src/py/vertebra/agent/core/schema.py:489`) across `src/py/vertebra/agent/` (`#344`), while keeping strictly acyclic primitive/flat-tuple structs (such as `SseFrame`, `MarkedFrame`, `MCPTaskConfig`, `OAuthServerMetadata`) `gc=False`, and adopt `msgspec.inspect.is_struct` / `is_struct_type` in `agent/mcp/mrtr.py` and `agent/mcp/_core/tools.py` (`#345`)[^agent-schema][^agent-telemetry].

Out of scope: `agent/core/jsonrpc.py` (`ch02:t06`), `agent/a2a/{models,service,push}.py` (`ch02:t16`), `agent/acp/{client,service,proxy}.py` (`ch02:t17`), and `agent/{confirmation,workflow,live/gemini}.py` (`ch02:t18`).

## Bounded Read Manifest

Read only the targeted class headers, `defstruct`, and `isinstance`/`issubclass` lines listed in `read_set` plus the single class-definition lines of the remaining listed files.

## Contracts & Edge Cases

1. **Remove `gc=False` from all 45 audited cyclic-capable class headers and `defstruct` (`#344`)**:
   - `src/py/vertebra/agent/a2a/grpc_routes.py:41` (`CallMetadata`), `src/py/vertebra/agent/a2a/sdk.py:61` (`A2ABindingsConfig`), `src/py/vertebra/agent/a2a/sdk.py:78` (`A2ACall`), `src/py/vertebra/agent/a2a/tasks.py:43` (`TaskReservation`), `src/py/vertebra/agent/a2a/tasks.py:489` (`_TaskRecord`), `src/py/vertebra/agent/a2a/wire.py:84` (`_Wire` base class — removing `gc=False` flips all 12 cyclic subclasses `PartJson`, `MessageJson`, `TaskStatusJson`, `ArtifactJson`, `TaskJson`, `StatusUpdateJson`, `ArtifactUpdateJson`, `StreamResponseJson`, `SendMessageResponseJson`, `SendMessageParams`, `CancelTaskParams`, and `ListTasksResponseJson` to `gc=True`).
   - `src/py/vertebra/agent/acp/models.py:240` (`ACPMCPServerConfig`), `src/py/vertebra/agent/acp/sessions.py:31` (`ACPSessionMetadata`), `src/py/vertebra/agent/acp/sessions.py:56` (`ACPSessionPage`).
   - `src/py/vertebra/agent/agents.py:22` (`ProviderReplay`), `src/py/vertebra/agent/agents.py:30` (`AgentMessage`), `src/py/vertebra/agent/agents.py:57` (`Agent`), `src/py/vertebra/agent/controller.py:66` (`ChatRequest`), `src/py/vertebra/agent/controller.py:83` (`TurnResult`), `src/py/vertebra/agent/controller.py:112` (`SessionHistory`), `src/py/vertebra/agent/controller.py:531` (`_QueuedTurn`).
   - `src/py/vertebra/agent/core/cursor.py:26` (`CursorPage[T]` — unconstrained generic `T`), `src/py/vertebra/agent/core/schema.py:489` (`msgspec.defstruct(struct_name, fields, kw_only=True)` without `gc=False`).
   - `src/py/vertebra/agent/mcp/_core/subscriptions.py:306` (`ListenRegistration` — holds `context: AgentContext`), `src/py/vertebra/agent/mcp/auth.py:411` (`OAuthClientRegistration`), `src/py/vertebra/agent/mcp/auth.py:485` (`EnterpriseIdentity`), `src/py/vertebra/agent/mcp/events.py:48` (`EventType`), `src/py/vertebra/agent/mcp/events.py:57` (`EventOccurrence`), `src/py/vertebra/agent/mcp/events.py:65` (`EventPoll`), `src/py/vertebra/agent/mcp/experimental/files.py:107` (`UploadRecord`), `src/py/vertebra/agent/mcp/experimental/interceptors.py:39` (`Interceptor`), `src/py/vertebra/agent/mcp/experimental/tool_annotations.py:53` (`ActionMetadata`), `src/py/vertebra/agent/mcp/experimental/variants.py:28` (`ServerVariant`), `src/py/vertebra/agent/mcp/extensions.py:86` (`ExtensionToolStep`), `src/py/vertebra/agent/mcp/extensions.py:95` (`ExtensionCatalogScope`), `src/py/vertebra/agent/mcp/extensions.py:102` (`ExtensionBinding`), `src/py/vertebra/agent/mcp/extensions.py:224` (`MCPExtensionRegistry`), `src/py/vertebra/agent/mcp/mrtr.py:150` (`MCPContinuationRecord` — holds `input_required: MCPInputRequired`), `src/py/vertebra/agent/mcp/routes.py:71` (`MCPBindingsConfig`), `src/py/vertebra/agent/mcp/tasks.py:806` (`_StoredTask`), `src/py/vertebra/agent/mcp/webmcp.py:39` (`WebMCPToolDescriptor`), `src/py/vertebra/agent/mcp/webmcp.py:70` (`WebMCPManifest`).
   - `src/py/vertebra/agent/planning.py:44` (`PlanNode`), `src/py/vertebra/agent/planning.py:311` (`_PlanTreeCheckpoint`), `src/py/vertebra/agent/runtime.py:63` (`ModelDelta`), `src/py/vertebra/agent/runtime.py:122` (`AgentStreamFrame`), `src/py/vertebra/agent/runtime.py:191` (`TurnRequest`), `src/py/vertebra/agent/runtime.py:228` (`TurnResponse`), `src/py/vertebra/agent/telemetry.py:80` (`AgentAuditEvent`), `src/py/vertebra/agent/ui/builder.py:196` (`FormField`), `src/py/vertebra/agent/workflow_store.py:67` (`StoredCheckpoint`).
2. **Adopt `is_struct` / `is_struct_type` (`#345`)**:
   - `src/py/vertebra/agent/mcp/mrtr.py:333` and `src/py/vertebra/agent/mcp/mrtr.py:891`: replace `isinstance(inner, type) and issubclass(inner, msgspec.Struct)` with `is_struct_type(inner)`.
   - `src/py/vertebra/agent/mcp/_core/tools.py:1162`: replace `isinstance(raw_result, msgspec.Struct)` with `is_struct(raw_result)`.

## Test Matrix

- `test_telemetry.py`:
  - `AgentAuditEvent`, `CursorPage`, `PlanNode`, `TurnRequest`, `ExtensionBinding`, `Interceptor`, `PartJson`, `MessageJson`, `ListenRegistration`, and `MCPContinuationRecord` report `__struct_config__.gc is True`, and cyclic `AgentAuditEvent(attributes=...)` collects under `gc.collect()`.
  - `SseFrame` (acyclic primitives) remains `gc=False`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/wire.py src/py/vertebra/agent/core/cursor.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/mcp/_core/subscriptions.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/telemetry.py src/py/tests/unit/agent/test_telemetry.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/wire.py src/py/vertebra/agent/core/cursor.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/mcp/_core/subscriptions.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/telemetry.py
uv run --no-sync pytest src/py/tests/unit/agent/test_telemetry.py src/py/tests/unit/agent/core/test_schema.py src/py/tests/unit/agent/a2a/test_tasks.py -q --tb=short
```

## Acceptance Criteria

- All 45 audited explicit cyclic-capable class headers (including `_Wire` and its 12 cyclic subclasses, `ListenRegistration`, and `MCPContinuationRecord`) and `defstruct` in `vertebra.agent` run with `gc=True` while acyclic structs like `SseFrame` keep `gc=False`.
- `agent/mcp/mrtr.py` and `agent/mcp/_core/tools.py` use `msgspec.inspect.is_struct` / `is_struct_type`.
- All ruff, mypy, and pytest checks exit `0`.
