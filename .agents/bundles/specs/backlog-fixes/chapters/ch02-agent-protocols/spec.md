---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch02-agent-protocols
title: "Agent Protocols (ACP, MCP, A2A, Providers, A2UI, Workflows)"
description: "Resolve 11 open agent-protocol issues (#442-#449, #543-#545) across ACP, MCP, A2A, model providers, A2UI, and workflow durability in one stacked PR."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: e6d18d3b0
created_at: "2026-12-15T22:25:00Z"
tags:
  - agent
  - acp
  - mcp
  - a2a
  - providers
  - a2ui
  - workflow
sources:
  - id: acp-service
    resource: repo:src/py/vertebra/agent/acp/service.py::ACPService
    title: "ACP session lifecycle and MCP server attachment"
  - id: acp-routes
    resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
    title: "ACP WebSocket and Streamable HTTP ASGI mount"
  - id: oauth-proxy
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthProxy
    title: "OAuth 2.1 proxy client, code, and token lifecycle"
  - id: mcp-mrtr
    resource: repo:src/py/vertebra/agent/mcp/mrtr.py::CacheMRTRStore
    title: "MCP MRTR continuation store and manager"
  - id: sse-cache
    resource: repo:src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker
    title: "Cache-backed SSE stream broker and replay log"
  - id: cache-object
    resource: repo:src/py/vertebra/cache/backends.py::_SyncObjectBackend
    title: "Object-store cache backend conditional creation"
  - id: a2a-config
    resource: repo:src/py/vertebra/agent/a2a/config.py::A2AConfig
    title: "A2A configuration and REST binding toggle"
  - id: agent-runtime
    resource: repo:src/py/vertebra/agent/runtime.py::AgentRuntime
    title: "Agent turn runner and provider lifecycle"
  - id: ui-a2ui
    resource: repo:src/py/vertebra/agent/ui/a2ui.py::a2ui_artifact
    title: "A2UI catalog constants, capabilities, and artifacts"
  - id: ui-fallback
    resource: repo:src/py/vertebra/agent/ui/html_fallback.py::_resolve_pointer_raw
    title: "SEP-1865 static HTML fallback renderer"
  - id: workflow-engine
    resource: repo:src/py/vertebra/agent/workflow.py::WorkflowEngine
    title: "Imperative DAG and durable plan workflow engine"
  - id: workflow-store
    resource: repo:src/py/vertebra/agent/workflow_store.py::SQLiteWorkflowCheckpointStore
    title: "SQLite workflow checkpoint store"
---

# Chapter 2: Agent Protocols (ACP, MCP, A2A, Providers, A2UI, Workflows)

<!-- truth: start -->
- Resolves 11 open backlog issues (`#442`–`#449`, `#543`–`#545`) across 16 worksheets (`ch02:t01`–`ch02:t16`) scoped strictly to `src/py/vertebra/agent/` and `src/py/tests/unit/agent/`.
- Issues `#543` and `#545` split into cohesive per-module tasks (`t09`–`t12` and `t14`–`t16`) so each task edits at most 3 source files within ~250 LOC and concurrently ready tasks never edit the same file.
- Issue `#448` (atomic sequence claims on object-store backends) is already implemented via `if_not_exists=True` in `_SyncObjectBackend._create` and `CacheSseStreamBroker._claim`, so `ch02:t07` adds targeted concurrent conflict coverage in `test_sse_cache.py` and notes closing `#448`.
- Cross-chapter files (`cache/`, `extensions/`, `storage/`, and `.agents/bundles/knowledge/` limitation chapters) remain untouched here; `ch12-packaging-and-docs` updates limitation chapters once `ch02` lands.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

This chapter covers all 11 open `vertebra.agent` backlog issues from the `backlog-fixes` suite (`#442`–`#449`, `#543`–`#545`). Live source inspection confirmed:

- `ACPService._attach_mcp_servers` rejects `stdio` MCP descriptors even when `policy.allow_stdio` is `True` (`#442`)[^acp-service].
- `ACPMount` holds Streamable HTTP sessions in process-local `_http_sessions` and `SseStreamBroker` (`#443`)[^acp-routes].
- `OAuthProxy` holds dynamic clients, transactions, codes, and tokens in process-local dicts (`#444`) and omits `grant_type=client_credentials` (`#445`)[^oauth-proxy].
- `CacheMRTRStore` rejects layered L1+L2 `AsyncCacheStore` instances and `MCPCore._get_continuation_manager` ignores `MCPConfig.cache_url` (`#446`)[^mcp-mrtr].
- `CacheSseStreamBroker` serves resume across workers but leaves live fan-out local on ASGI mounts and non-Redis stores (`#447`)[^sse-cache], whereas conditional object-store `add` (`if_not_exists=True`) is already present (`#448`)[^cache-object].
- `A2AConfig` lacks an `enable_rest` toggle (`#449`)[^a2a-config].
- `AgentRuntime`/`AgentPlugin` omit `provider.aclose()` shutdown hooks, `GoogleGenAIProvider` and `BedrockProvider` carry `thinking`/auth/`replay_key` bugs, and provider adapters lack per-request generation controls (`#543`)[^agent-runtime].
- `a2ui.py` and `html_fallback.py` mix catalog IDs, drop `DataPart` metadata and capability overrides, mis-resolve `"/"` pointers, and omit HTML attributes (`#544`)[^ui-a2ui][^ui-fallback].
- `WorkflowEngine`, `ConfirmationGate`, `SQLiteWorkflowCheckpointStore`, and `AgentChatController` leave timeouts, concurrency bounds, `cancel_plan`, CAS retry caps, durable confirmations, schema-lock safety, and `queue_service` unimplemented (`#545`)[^workflow-engine][^workflow-store].

### 1.2 Chapter Dependencies

`ch02-agent-protocols` has `depends_on_chapters: []` and shares no source or test files with any other chapter. Within `ch02`, dependent task pairs serialize shared files (`t02` after `t01`, `t04` after `t03`, `t06` after `t07`, `t10`–`t12` after `t09`, and `t15` after `t14`).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **`R2.1` (`#442`, `ch02:t01`)**: Wire `StdioServerConfig` and `StdioMCPTransport` inside `ACPService._attach_mcp_servers` when `policy.allow_stdio` is `True`, closing child processes on session close or partial failure[^acp-service].
- **`R2.2` (`#443`, `ch02:t02`)**: Add `cache_url` to `ACPConfig` and back `ACPMount` HTTP session metadata and `CacheSseStreamBroker` streams in shared cache stores when configured.
- **`R2.3` (`#444`, `ch02:t03`)**: Add optional `cache_url` and injected `cache_store` support to `OAuthProxyConfig`/`OAuthProxy` for clients, transactions, single-use codes, opaque tokens, and revocation[^oauth-proxy].
- **`R2.4` (`#445`, `ch02:t04`)**: Add `grant_type=client_credentials` support for confidential clients in `OAuthProxy` with scope validation and metadata advertisement.
- **`R2.5` (`#446`, `ch02:t05`)**: Support layered L1+L2 `AsyncCacheStore` in `CacheMRTRStore` via atomic `add` single-use claims and auto-wire shared continuations from `MCPConfig.cache_url` and optional `MCPConfig.continuation_signing_key`[^mcp-mrtr].
- **`R2.6` (`#447`, `ch02:t06`)**: Add shared-store adaptive polling notification relay to `CacheSseStreamBroker` and `resolve_stream_broker` so live SSE fan-out works on ASGI-host mounts, `AgentChatController`, and non-Redis shared stores[^sse-cache].
- **`R2.7` (`#448`, `ch02:t07`)**: Add concurrent multi-writer conflict tests on `CacheSseStreamBroker` over an object-store test double verifying unique ordered sequence claims and record close guidance for `#448`[^cache-object].
- **`R2.8` (`#449`, `ch02:t08`)**: Add `enable_rest: bool = True` to `A2AConfig` and omit `HTTP+JSON` routes and Agent Card interfaces in `A2AHttpHandler` and `agent_to_a2a` when `False`[^a2a-config].
- **`R2.9` (`#543`, `ch02:t09`–`ch02:t12`)**: Add `AgentRuntime.aclose()` and `AgentPlugin` provider shutdown hooks, fix `GoogleGenAIProvider` (`thinking`, `base_url` in `replay_key`, 401 retry, `next_hop` auth refresh) and `BedrockProvider` (`self.region` in `replay_key`), and support per-request generation controls across all six provider families[^agent-runtime].
- **`R2.10` (`#544`, `ch02:t13`)**: Unify A2UI catalog IDs and `validate_a2ui_peer_settings`, preserve `with_a2ui_capabilities` overrides and `DataPart` metadata while pinning `mimeType`, and fix RFC 6901 `"/"` resolution and HTML attributes in `html_fallback.py`[^ui-a2ui][^ui-fallback].
- **`R2.11` (`#545`, `ch02:t14`–`ch02:t16`)**: Guard `_schema_ready` under lock, add retention/list/delete on `SQLiteWorkflowCheckpointStore`, and add durable `ConfirmationGate` backing using atomic `add` claims. Enforce `run_timeout_seconds`, `max_concurrent_steps`, bounded CAS retries, `cancel_plan`, and recovery-safe approval consumption in `WorkflowEngine`, and wire `queue_service` with shared owner checks in `AgentChatController.turns_async`[^workflow-engine][^workflow-store].

### Non-Goals

- Do not modify `src/py/vertebra/cache/`, `src/py/vertebra/extensions/`, `src/py/vertebra/storage/`, or `.agents/bundles/knowledge/domains/agent/*limitations.md` in this chapter.
- Do not add standalone `test_*remediation*.py` files; extend canonical files under `src/py/tests/unit/agent/`.
- Do not introduce inline `#` comments or `from __future__ import annotations` in Python code.

### Failure Modes & Invariants

- **Layered cache double-consumption (`#446`)**: Reading MRTR continuation tokens from a process-local L1 cache allows two workers to consume one single-use token; `CacheMRTRStore` must claim single-use consumption atomically via `SyncCacheStore.add` / `AsyncCacheStore.add` (which writes L2 first) and delete the record key.
- **Orphaned stdio children (`#442`)**: Partial attachment failures across multiple `mcpServers` entries must close already-opened stdio clients in `finally` / `except BaseException`.
- **Approval consumption crash window (`#545`)**: Recording the approved ticket token on the `"running"` reservation during CAS commit and consuming the ticket idempotently after commit prevents both orphaned `"running"` reservations and burned tickets on CAS loss or crash.
- **Unreachable live cloud endpoints (`#543`)**: All Google GenAI and Bedrock tests must run against `WireServer` or injected `AsyncHttpClient` doubles without live credentials.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Live SSE fan-out on ASGI mounts & non-Redis stores (`#447`) | Adaptive shared-head polling loop inside `CacheSseStreamBroker` (`agent/core/sse_cache.py`) activated only when local subscribers/followers attach | (B) Duplicate fan-out logic inside `extensions/{fastapi,starlette}/mcp.py`; (C) Require Redis/Valkey in `AsgiMCPApp` | **Depth:** high (`1` broker implementation serves MCP, A2A, ACP, and chat); **Locality:** isolated to `agent/core/` with `0` edits in `extensions/` (`ch09`); **Adapters:** `0` host-specific relays. |
| Per-request generation controls (`#543`) | Typed `GenerationOptions` struct on `TurnRequest` passed via `AgentContext` metadata plus optional provider `request_options` | (B) Breaking signature change on `ModelProvider.stream_chat` protocol; (C) Separate provider subclass per option set | **Depth:** high (preserves existing `ModelProvider` and `BatchedModelProvider` contracts); **Locality:** localized to `runtime.py` and the six `providers/*.py` files; **Adapters:** `0` breaking protocol shims. |
| Issue `#543` and `#545` task boundaries | Split `#543` into 4 module-scoped tasks (`t09`–`t12`) and `#545` into 3 tasks (`t14`–`t16`) | (B) One monolithic task per issue touching 4–8 files; (C) One task per file (12+ tiny tasks) | **Depth:** balanced per-subsystem cohesion; **Locality:** at most 3 source files and `<= 250` LOC per task with zero write conflicts across ready tasks; **Adapters:** `0`. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 deferred to ch12]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/agent/{mcp-limitations,providers-ui-and-workflow-limitations}.md` | Sync resolved `#442`–`#449` and `#543`–`#545` entries once `ch02` merges | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `R2.1` ACP stdio MCP servers | `#442` | `ch02:t01` | `agent/acp/service.py` | `uv run --no-sync pytest src/py/tests/unit/agent/acp/test_service.py -q --tb=short` |
| `R2.2` ACP shared HTTP sessions | `#443` | `ch02:t02` | `agent/acp/{models,routes,service}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/acp/test_mount_ws.py -q --tb=short` |
| `R2.3` `OAuthProxy` shared store | `#444` | `ch02:t03` | `agent/mcp/oauth_proxy/{models,proxy,oidc}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short` |
| `R2.4` `OAuthProxy` `client_credentials` | `#445` | `ch02:t04` | `agent/mcp/oauth_proxy/{models,proxy}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short` |
| `R2.5` Shared/layered MRTR store | `#446` | `ch02:t05` | `agent/mcp/{mrtr,models,service,_core/base,_core/tools}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_mrtr.py -q --tb=short` |
| `R2.6` ASGI & non-Redis SSE fan-out | `#447` | `ch02:t06` | `agent/core/{sse_cache,sse_hub}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/core/test_sse_cache.py src/py/tests/unit/agent/core/test_sse_hub.py -q --tb=short` |
| `R2.7` Object-store atomic claims | `#448` | `ch02:t07` | `tests/unit/agent/core/test_sse_cache.py` | `uv run --no-sync pytest src/py/tests/unit/agent/core/test_sse_cache.py -q --tb=short` |
| `R2.8` A2A `enable_rest` toggle | `#449` | `ch02:t08` | `agent/a2a/{config,routes}.py`, `agent/bridges/a2a.py` | `uv run --no-sync pytest src/py/tests/unit/agent/a2a/test_routes.py src/py/tests/unit/agent/test_agent_bridges.py -q --tb=short` |
| `R2.9` Provider close & runtime options | `#543` | `ch02:t09` | `agent/{runtime,plugin}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/test_runtime.py src/py/tests/unit/agent/test_plugin.py -q --tb=short` |
| `R2.9` GoogleGenAI & Bedrock fixes | `#543` | `ch02:t10` | `agent/providers/{google,bedrock}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/providers/test_google.py src/py/tests/unit/agent/providers/test_bedrock.py -q --tb=short` |
| `R2.9` Anthropic & Responses controls | `#543` | `ch02:t11` | `agent/providers/{anthropic,responses}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/providers/test_responses.py -q --tb=short` |
| `R2.9` Chat & Ollama controls | `#543` | `ch02:t12` | `agent/providers/{chat,ollama}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/providers/test_chat.py -q --tb=short` |
| `R2.10` A2UI catalogs, metadata, HTML | `#544` | `ch02:t13` | `agent/ui/{a2ui,builder,html_fallback}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/ui/ -q --tb=short` |
| `R2.11` Checkpoint store & confirmation store | `#545` | `ch02:t14` | `agent/{workflow_store,confirmation}.py` | `uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_confirmation.py -q --tb=short` |
| `R2.11` `WorkflowEngine` timeouts & `cancel_plan` | `#545` | `ch02:t15` | `agent/workflow.py` | `uv run --no-sync pytest src/py/tests/unit/agent/test_workflow.py -q --tb=short` |
| `R2.11` `AgentChatController` `queue_service` | `#545` | `ch02:t16` | `agent/controller.py` | `uv run --no-sync pytest src/py/tests/unit/agent/test_controller.py -q --tb=short` |

## 5. Implementation Plan

- [x] [15243f6] `ch02:t01` — Attach stdio MCP servers to ACP sessions (`#442`, `tasks/t01-acp-stdio-mcp.md`)
- [x] [15243f6] `ch02:t02` — Share ACP Streamable HTTP sessions across workers (`#443`, `tasks/t02-acp-shared-http-sessions.md`)
- [x] [15243f6] `ch02:t03` — Persist `OAuthProxy` clients, codes, and tokens in shared cache (`#444`, `tasks/t03-oauth-proxy-shared-store.md`)
- [x] [15243f6] `ch02:t04` — Add `client_credentials` grant to `OAuthProxy` (`#445`, `tasks/t04-oauth-proxy-client-credentials.md`)
- [x] [15243f6] `ch02:t05` — Wire shared MRTR continuation by default and support L1+L2 cache (`#446`, `tasks/t05-mcp-shared-layered-mrtr.md`)
- [x] [15243f6] `ch02:t07` — Verify atomic object-store sequence claims and document `#448` closure (`#448`, `tasks/t07-object-store-atomic-claims-verify.md`)
- [x] [15243f6] `ch02:t06` — Enable SSE live fan-out on ASGI-host mounts and non-Redis stores (`#447`, `tasks/t06-mcp-sse-fanout-non-redis.md`)
- [x] [15243f6] `ch02:t08` — Add `enable_rest` toggle to A2A HTTP+JSON binding (`#449`, `tasks/t08-a2a-enable-rest-toggle.md`)
- [x] [15243f6] `ch02:t09` — Close provider clients on shutdown and add `TurnRequest` generation controls (`#543`, `tasks/t09-provider-lifecycle-and-turn-controls.md`)
- [x] [15243f6] `ch02:t10` — Fix `GoogleGenAIProvider` and `BedrockProvider` auth, replay keys, and controls (`#543`, `tasks/t10-google-bedrock-auth-replay-controls.md`)
- [x] [15243f6] `ch02:t11` — Add per-request generation controls to Anthropic and Responses providers (`#543`, `tasks/t11-anthropic-responses-generation-controls.md`)
- [x] [15243f6] `ch02:t12` — Add per-request generation controls to Chat and Ollama providers (`#543`, `tasks/t12-chat-ollama-generation-controls.md`)
- [x] [15243f6] `ch02:t13` — Unify A2UI catalog IDs, preserve metadata, and fix `html_fallback` (`#544`, `tasks/t13-a2ui-catalogs-and-html-fallback.md`)
- [x] [15243f6] `ch02:t14` — Fix `SQLiteWorkflowCheckpointStore` lock/retention and add durable confirmation store (`#545`, `tasks/t14-workflow-store-and-durable-confirmations.md`)
- [x] [15243f6] `ch02:t15` — Enforce `WorkflowEngine` timeouts, concurrency, CAS cap, and `cancel_plan` (`#545`, `tasks/t15-workflow-engine-timeouts-and-cancel.md`)
- [x] [15243f6] `ch02:t16` — Wire `queue_service` in `AgentChatController.turns_async` (`#545`, `tasks/t16-controller-queue-service.md`)

### Chapter Verification Command

```bash
uv run --no-sync ruff check src/py/vertebra/agent src/py/tests/unit/agent && uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent && uv run --no-sync pytest src/py/tests/unit/agent/ -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter `ch02-agent-protocols` is fully specified (`planning_status: complete`, 16 tasks `ch02:t01`–`ch02:t16`, `state: planned`). Execution starts with ready tasks (`t01`, `t03`, `t05`, `t07`, `t08`, `t09`, `t13`, `t14`, `t16`) followed by dependent tasks (`t02`, `t04`, `t06`, `t10`–`t12`, `t15`).
