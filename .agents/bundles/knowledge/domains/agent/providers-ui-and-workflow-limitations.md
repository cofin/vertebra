---
type: Concept
title: "Agent Providers, A2UI Surfaces, and Workflow Durability Limitations"
description: "Verified support boundaries, intentional design choices, and external constraints across vertebra.agent model providers, A2UI surface helpers, workflow execution, and checkpoint stores."
status: stable
tags:
  - agent
  - providers
  - a2ui
  - workflow
  - limitations
generated:
  by: agent:bb-executor
  at: "2026-12-17T01:45:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-23T01:38:00Z"
    commit: "ff41021a5"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T17:35:03Z"
    commit: "309c17a5"
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-executor
    at: "2026-12-18T04:20:00Z"
    commit: 59bad1dcc
  - by: agent:bb-executor
    at: "2026-12-17T01:45:00Z"
    commit: 5adf4c459
  - by: agent:executor
    at: "2026-12-15T14:50:00Z"
    commit: 0e7787446
sources:
  - id: agent-messages
    resource: repo:src/py/vertebra/agent/agents.py::AgentMessage
    title: Multimodal AgentMessage content model
  - id: agent-runtime
    resource: repo:src/py/vertebra/agent/runtime/core.py::AgentRuntime
    title: AgentRuntime retry rules, GenerationOptions, progress tracking, and aclose lifecycle
  - id: agent-plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: AgentPlugin shutdown hook registration for AgentRuntime
  - id: provider-http
    resource: repo:src/py/vertebra/agent/providers/_http.py::ProviderTransport
    title: Provider HTTP streaming transport, per-adapter limits, tool call ID checks, and continuation accounting
  - id: provider-history
    resource: repo:src/py/vertebra/agent/providers/_history.py::WireHistoryMemo
    title: Bounded wire history memoization cache
  - id: provider-stream
    resource: repo:src/py/vertebra/agent/providers/_stream.py::BatchStreamMixin
    title: BatchStreamMixin stream flattening adapter
  - id: provider-anthropic
    resource: repo:src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider
    title: Anthropic Messages streaming provider adapter
  - id: provider-bedrock
    resource: repo:src/py/vertebra/agent/providers/bedrock.py::BedrockProvider
    title: AWS Bedrock ConverseStream provider adapter
  - id: provider-chat
    resource: repo:src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider
    title: OpenAI-compatible and OpenRouter provider adapters
  - id: provider-google
    resource: repo:src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider
    title: Google GenAI Developer and Vertex AI provider adapter
  - id: provider-ollama
    resource: repo:src/py/vertebra/agent/providers/ollama.py::OllamaProvider
    title: Ollama native /api/chat NDJSON provider adapter
  - id: provider-responses
    resource: repo:src/py/vertebra/agent/providers/responses.py::OpenAIProvider
    title: OpenAI and Azure OpenAI Responses API adapters
  - id: rs-http-client
    resource: repo:src/rs/vertebra-py/src/http_client.rs::provider_stream
    title: Native provider_stream signature and framing defaults
  - id: rs-py-errors
    resource: repo:src/rs/vertebra-py/src/errors.rs::ProviderHttpError
    title: Redacted ProviderHttpError and ProviderStreamError Python types
  - id: rs-outbound-client
    resource: repo:src/rs/vertebra-core/src/outbound/client.rs::OutboundClientConfig
    title: Outbound HTTP client timeout and response size defaults
  - id: rs-stream-drive
    resource: repo:src/rs/vertebra-core/src/outbound/provider/stream.rs::drive
    title: Rust provider stream driver and error status remapping
  - id: rs-anthropic
    resource: repo:src/rs/vertebra-core/src/outbound/provider/anthropic.rs
    title: Rust Anthropic SSE wire decoder
  - id: rs-bedrock
    resource: repo:src/rs/vertebra-core/src/outbound/provider/bedrock.rs
    title: Rust Bedrock EventStream wire decoder
  - id: rs-openai-chat
    resource: repo:src/rs/vertebra-core/src/outbound/provider/openai_chat.rs
    title: Rust OpenAI chat completions SSE wire decoder
  - id: rs-gemini
    resource: repo:src/rs/vertebra-core/src/outbound/provider/gemini.rs
    title: Rust Gemini GenerateContent and Interactions wire decoders
  - id: rs-ollama
    resource: repo:src/rs/vertebra-core/src/outbound/provider/ollama.rs
    title: Rust Ollama NDJSON wire decoder
  - id: rs-responses
    resource: repo:src/rs/vertebra-core/src/outbound/provider/responses.rs
    title: Rust OpenAI Responses SSE wire decoder
  - id: core-schema
    resource: repo:src/py/vertebra/agent/core/schema.py::extract_a2ui_resource_uris
    title: Multi-URI A2UI resource extraction and syntax validation
  - id: ui-a2ui
    resource: repo:src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings
    title: A2UI capability validation, catalog constants, reserved tool checks, and A2A helpers
  - id: ui-builder
    resource: repo:src/py/vertebra/agent/ui/builder.py::UIComponent
    title: Closed nine-component A2UI Surface builder
  - id: ui-html-fallback
    resource: repo:src/py/vertebra/agent/ui/html_fallback.py::render_sep1865_html
    title: Static SEP-1865 HTML fallback renderer and URL sanitizer
  - id: mcp-models
    resource: repo:src/py/vertebra/agent/mcp/models.py::A2UI_DEFAULT_CATALOG_ID
    title: Shared A2UI default catalog identifier constant
  - id: mcp-server
    resource: repo:src/py/vertebra/agent/mcp/server.py::MCPServer
    title: MCP server static A2UI and SEP-1865 resource registration
  - id: mcp-service
    resource: repo:src/py/vertebra/agent/mcp/service.py
    title: MCP exact reserved A2UI tool gating
  - id: mcp-catalog
    resource: repo:src/py/vertebra/agent/mcp/registry/catalog.py::validate_ui_links_for
    title: MCP catalog A2UI link validation
  - id: mcp-validator
    resource: repo:src/py/vertebra/agent/mcp/validator.py::validate_mcp_readiness
    title: MCP readiness checks for A2UI UI resource links
  - id: provider-types
    resource: repo:src/py/vertebra/agent/providers/types.py::ModelCapabilities
    title: Model provider capabilities, ServiceTier, and multimodal ContentPart types
  - id: provider-fallback
    resource: repo:src/py/vertebra/agent/providers/fallback.py::FallbackModelProvider
    title: Pre-delta failover model provider wrapper
  - id: workflow-engine
    resource: repo:src/py/vertebra/agent/workflow/engine.py::WorkflowEngine
    title: Event-driven graph WorkflowEngine with durable checkpoints, run deadlines, and HITL resume
  - id: workflow-graph
    resource: repo:src/py/vertebra/agent/workflow/graph.py::Workflow
    title: Clean-break edges-first Workflow graph definition and RequestInput interrupts
  - id: workflow-plan
    resource: repo:src/py/vertebra/agent/workflow/plan.py::WorkflowPlan
    title: Model-authored WorkflowPlan validation, step timeouts, execution, and reservation lease tracking
  - id: workflow-schema
    resource: repo:src/py/vertebra/agent/workflow/_schema.py::validate_json_schema
    title: JSON Schema validator for workflow plan literal and resolved arguments
  - id: workflow-store
    resource: repo:src/py/vertebra/agent/workflow_store.py::CacheWorkflowCheckpointStore
    title: Multi-host CacheWorkflowCheckpointStore and single-host SQLiteWorkflowCheckpointStore
  - id: confirmation-gate
    resource: repo:src/py/vertebra/agent/confirmation.py::AsyncConfirmationGate
    title: Tool confirmation gates with memory default and CacheConfirmationStore
  - id: agent-sessions
    resource: repo:src/py/vertebra/agent/sessions/protocol.py::AgentSessionStore
    title: Agent session stores and process-local locking
  - id: agent-sessions-sql
    resource: repo:src/py/vertebra/agent/sessions/sql.py::SQLSpecSessionStore
    title: SQL session stores with owner validation and compare-and-swap persistence
  - id: agent-controller
    resource: repo:src/py/vertebra/agent/controller.py::AgentChatController
    title: Chat controller queued turns with optional queue_service and shared owner checks
  - id: agent-planning
    resource: repo:src/py/vertebra/agent/planning.py::WorkflowPlanner
    title: PlanTree conversion and raw JSON workflow planner
  - id: agent-environments
    resource: repo:src/py/vertebra/agent/environments.py::LocalEnvironment
    title: Workspace-confined LocalEnvironment sandbox implementation
  - id: bots-router
    resource: repo:src/py/vertebra/agent/bots/router.py::BotRouter
    title: Native chat bot router for Slack, Discord, and Google Chat adapters
  - id: a2a-v03-compat
    resource: repo:src/py/vertebra/agent/a2a/_v03_compat.py::V03CompatDispatcher
    title: A2A 0.3 compatibility dispatcher without ListTasks
  - id: a2a-routes
    resource: repo:src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler
    title: Native A2A route handler reserving /v1 for A2A 0.3 REST
  - id: a2a-sdk
    resource: repo:src/py/vertebra/agent/a2a/sdk.py::A2ABindingsConfig
    title: A2ABindingsConfig with opt-in OpenTelemetryPlugin toggle
  - id: a2a-client
    resource: repo:src/py/vertebra/agent/bridges/a2a.py::A2AClient
    title: Outbound A2A client requiring AsyncHttpClient.stream for SSE
---

# Agent Providers, A2UI Surfaces, and Workflow Durability Limitations

<!-- truth: start -->
- Model providers under `src/py/vertebra/agent/providers/` support streaming POST calls with multimodal `AgentMessage.content`, `output_schema`, `tool_choice`, `prompt_cache_key`, `ServiceTier`, HTTP `529` retry/failover (`FallbackModelProvider`), local `tool_call_id` validation (`require_tool_call_id`), per-adapter stream limits (`max_frame_bytes`, `max_buffered_bytes`, `timeout_s`), and bounded continuation hops (`max_hops=16`) with cumulative `cost_usd`; live cloud suites remain opt-in and skipped offline by default [^agent-messages] [^provider-types] [^provider-http] [^provider-fallback] [^agent-runtime] [^agent-plugin].
- Provider-specific omissions remain: `BedrockProvider` omits `guardrailConfig`, `additionalModelRequestFields`, and media blocks inside `toolResult`; `GoogleGenAIProvider` omits server tools and a `v1` endpoint toggle; `OllamaProvider` targets `/api/chat` NDJSON only; `OpenAIProvider`/`AzureOpenAIProvider` ignore `top_k` and `stop_sequences` and omit `metadata`, `truncation`, and built-in server tools [^provider-bedrock] [^provider-google] [^provider-ollama] [^provider-responses].
- A2UI remains `v1.0` only (no `v0.8` or `v0.9` dialects). A2UI helpers restrict reserved tool gating (`is_reserved_a2ui_tool`) to the four exact `A2UI_RESERVED_TOOLS` names, extract and validate multiple A2UI URIs across `Mapping` and `msgspec.Struct` payloads, and support `Form.action_context` and `Surface.template` overrides; `to_a2ui_messages` remains snapshot-only, `MCPServer` pre-renders static surface resources once at registration, and `html_fallback.py` emits static zero-JS HTML with plain-string `FormField.options` and `px`/`rem`/`em`/`%` `gap` values only [^ui-a2ui] [^core-schema] [^ui-builder] [^ui-html-fallback] [^mcp-server] [^mcp-service].
- A2A `0.3.0` compatibility omits `ListTasks` in both REST and JSON-RPC, reserves `/v1` on HTTP+JSON prefixes (preventing `1.0` tenant slugs named `"v1"`), requires `opentelemetry-api` when `enable_otel_plugin=True`, and requires an `AsyncHttpClient` implementing `stream()` for `A2AClient.stream_message` [^a2a-v03-compat] [^a2a-routes] [^a2a-sdk] [^a2a-client].
- `WorkflowEngine` enforces `run_timeout_seconds`, `store_ttl_seconds` (best-effort checkpoint expiry pruning), `max_concurrent_steps`, per-step `WorkflowPlanStep.timeout_seconds`, and JSON Schema validation of literal and resolved plan arguments (`validate_json_schema`), while `WorkflowPlanStep` omits conditional `condition` branching and `_ACTIVE_DISPATCHES` stays process-local without lease heartbeat renewal [^workflow-engine] [^workflow-graph] [^workflow-plan] [^workflow-schema].
- `CacheWorkflowCheckpointStore` provides multi-host checkpointing via `claim_revision` leases (rejecting L1-cached stores and omitting `delete_run`/`list_runs`/`prune_expired`), `SQLiteWorkflowCheckpointStore` is single-host only (`wal_mode=True`, `synchronous="NORMAL"`, no `FOREIGN KEY` constraints, optional `vertebra-core[sqlite]`), and confirmation gates default to in-memory tickets unless a `ConfirmationTicketStore` is supplied [^workflow-store] [^confirmation-gate].
- `AgentSessionStore` locking (`LockManager`) is process-local across backends alongside optimistic `expected_revision` checks (`SQLSpecSessionStore` and `AlchemySessionStore` enforce non-empty, non-`__scope__:` owners and CAS updates without dialect-specific `ON CONFLICT`), and `AgentChatController.turns_async` falls back to process-local tasks when `queue_service` is `None` [^agent-sessions] [^agent-sessions-sql] [^agent-controller].
- Remote sandbox `AgentEnvironment` adapters (`E2B`, `Daytona`, `OpenSandbox`, `k8s-agent-sandbox`) and optional `TeamsRunner` / `LiveKitRunner` adapters remain unshipped beyond `LocalEnvironment` and built-in Slack, Discord, and Google Chat adapters [^agent-environments] [^bots-router].
<!-- truth: end -->

This chapter documents verified remaining capability boundaries, intentional design choices, and external constraints across `vertebra.agent` providers, A2UI surface helpers, workflow execution, and checkpoint stores. Related protocol boundaries live in [MCP Implementation Limitations](mcp-limitations.md), [Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols](mcp-and-a2a-protocol-harness.md), and [A2UI, AI Studio, and Gemini Live](a2ui-aistudio-and-gemini-live.md).

## Remaining Support Boundaries and Gaps

### Model Providers

Cross-provider boundaries across `src/py/vertebra/agent/providers/`:

- **Per-adapter transport controls and continuation accounting**: `ProviderTransport` and all six provider families accept `max_frame_bytes` (default `16_777_216`), `max_buffered_bytes` (default `1_048_576`), `timeout_s` (default `None`), and `max_hops` (default `16`). `stream_batches` stops with `ValueError` before exceeding `max_hops`, sums `usage` and `cost_usd` across hops, returns `None` for `usage` (or `cache_write_input_tokens`) if any hop omits it, returns `None` for `cost_usd` if any hop omits cost, keeps `response_model` and `finish_reason` from the terminal hop, and withholds tool calls until the final hop completes [^provider-http] [^rs-http-client].
- **Stream error retry and HTTP 401 scope**: `ProviderStreamError` subclasses `(HttpClientError, ValueError)` without a `status_code`, and `stream_batches` raises `ValueError` on incomplete summaries. `AgentRuntime._is_retryable` retries `(ConnectionError, TimeoutError)` and HTTP statuses `408`, `429`, `500`–`599` (neither stream errors nor HTTP 401; only `GoogleGenAIProvider` performs a single pre-yield 401 retry after invalidating `_token_cache`) [^rs-py-errors] [^provider-http] [^agent-runtime] [^provider-google].
- **Wire history cache behavior**: `WireHistoryMemo` defaults to `capacity=256`, raises `ValueError` below 1, and holds strong references to `AgentMessage` objects keyed by `(id(message), variant)` until eviction. It releases its lock while building, so concurrent misses compute the same history more than once [^provider-history].

Adapter-specific boundaries (`GenerationOptions` covers `temperature`, `max_tokens`, `top_p`, `top_k`, `stop_sequences`, `output_schema`, `prompt_cache_key`, `service_tier`, and `tool_choice` across providers with wire-specific omissions below; live cloud tests in `src/py/tests/integration/agent/test_providers_live.py`, `src/py/tests/integration/agent/test_decisions_live.py`, and preview Google Cloud endpoints stay skipped offline unless credentials and `VERTEBRA_LIVE_*` variables are set):

- **Anthropic (`anthropic.py`)**: Defaults `max_tokens=4096` and `anthropic_version="2023-06-01"`. Supports `tool_choice`, `output_config.format`, system `cache_control`, `service_tier` (`standard`, `priority`), `anthropic_beta` headers, and validated `extra_headers` (rejecting reserved header overrides, duplicates, and control characters), and validates missing `api_key` locally when targeting the default endpoint without an injected `client` [^provider-anthropic].
- **Bedrock (`bedrock.py`)**: Supports `toolChoice`, `BinaryPart`, `s3://` `FileUriPart`, prompt caching (`cache_system=True` and `TextPart(cache_control="ephemeral")` emitting `{"cachePoint": {"type": "default"}}`), and structured `toolResult` blocks (`status: "error"` with text for errors, `[{"text": ...}]` for string outputs, `[{"json": ...}]` for non-string outputs). Omits `guardrailConfig`, `additionalModelRequestFields`, and media blocks inside `toolResult` [^provider-bedrock].
- **OpenAI-compatible and OpenRouter (`chat.py`)**: Accepts seven fixed profiles (`openai`, `groq`, `deepseek`, `mistral`, `xai`, `vllm`, `openrouter`), validates `api_key` locally for hosted origins before sending (keeping local `vllm` and custom origins keyless), and rejects missing or blank `tool_call_id` on `role == "tool"` messages via `require_tool_call_id`. `stream_options: {"include_usage": True}` defaults on for `openai`, `deepseek`, and `vllm` only [^provider-chat] [^provider-http].
- **Google GenAI (`google.py`)**: Supports `WireHistoryMemo`, validated `safety_settings` (rejected with `ValueError` in `api_mode="interactions"`), `output_schema`, `prompt_cache_key` (`cachedContent`), `tool_choice` (`functionCallingConfig`), `service_tier` (`deferred` polling bounded by `max_hops` and `deferred_poll_timeout_s` in `interactions` mode), and multimodal parts. Omits server tools and a `v1` endpoint toggle [^provider-google].
- **Ollama (`ollama.py`)**: Targets `/api/chat` NDJSON only (forwarding `temperature`, `max_tokens` as `num_predict`, `top_p`, `top_k`, `stop_sequences` as `stop`, `output_schema` as `format`, and `image/*` `BinaryPart`). Omits `/api/generate`, embeddings, `FileUriPart`, and `keep_alive` [^provider-ollama].
- **OpenAI and Azure Responses (`responses.py`)**: Lifts inline `role == "system"` messages into `instructions` (rejecting non-text parts in system messages), supports `previous_response_id` (via constructor/call or `context.metadata["previous_response_id"]`), `tool_choice`, `text.format`, `prompt_cache_key`, `service_tier`, and multimodal parts. Ignores `GenerationOptions.top_k` and `stop_sequences`, and omits `metadata`, `truncation`, and built-in server tools [^provider-responses].

### A2UI Surface Helpers

- **Catalog identifiers and peer membership (`a2ui.py`, `mcp/models.py`)**: `A2UI_DEFAULT_CATALOG_ID` is `"https://a2ui.org/catalogs/standard/v1.0"`, while `A2UI_BASIC_CATALOG_ID` is `"https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json"`. `validate_a2ui_peer_settings` validates catalog URI syntax (`_is_valid_catalog_id`) and `acceptInlineCatalogs` boolean typing without restricting custom catalogs to `A2UI_STANDARD_CATALOG_IDS` [^ui-a2ui] [^mcp-models].
- **Reserved tool gating and multi-URI validation (`a2ui.py`, `core/schema.py`, `mcp/service.py`, `mcp/registry/catalog.py`, `mcp/validator.py`)**: `is_reserved_a2ui_tool` and `MCPCore._prepare_a2ui_tool_call` check exact membership in `A2UI_RESERVED_TOOLS` (`a2ui_action`, `a2ui_error`, `a2ui_call_function`, `a2ui_function_response`), so custom `a2ui_*` tools do not require `org.a2ui/ui`. `extract_a2ui_resource_uris`, `extract_renderer_data_model`, and `extract_a2a_a2ui_metadata` accept `Mapping` and `msgspec.Struct` payloads, validating all extracted `a2ui://` URIs through `validate_ui_links_for` and `validate_mcp_readiness` [^ui-a2ui] [^core-schema] [^mcp-service] [^mcp-catalog] [^mcp-validator].
- **Snapshot-only builder and static MCP resources (`builder.py`, `mcp/server.py`)**: `to_a2ui_messages` always emits a full `createSurface`, flattened `updateComponents`, and optional `updateDataModel` snapshot with no incremental component patch helper. `Form.action_context` serializes into `action.context` in A2UI JSON messages (omitted in static HTML fallback), and `Surface.template` allows overriding `catalog_id` and `send_data_model` on wrapped `Surface` instances. `MCPServer._register_surface_resources` pre-renders `a2ui_json` and `sep_html` once at registration; `_read_a2ui` and `_read_sep` ignore URI template parameters [^ui-builder] [^mcp-server].
- **HTML fallback rendering limits (`html_fallback.py`)**: `_render_flex` ignores `gap` values outside `px`, `rem`, `em`, or `%`. `_render_form_field` supports plain-string `FormField.options` only (no separate value/label pairs), and `_render_form` does not serialize `Form.action_context` [^ui-html-fallback].

### Workflow Engine and Checkpoint Store

- **Run deadlines and checkpoint TTL pruning (`workflow/engine.py`, `workflow/plan.py`)**: `WorkflowEngine` enforces `run_timeout_seconds` via `fail_after` across graph (`run`, `resume`, `resume_run`) and plan (`run_plan`, `resume_plan`) executions, passes `store_ttl_seconds` (defaulting to `max(86_400, ceil(run_timeout_seconds or 0) + 3600)`) to `compare_and_swap`, and runs best-effort expired checkpoint pruning via `prune_expired` when supported by the store. There is no separate background watchdog loop. When `live_room` is configured, `WorkflowEngine` serializes `room.state` updates and `broadcast_pending()` per event loop. Sequential event loops can reuse the same engine, while concurrent event loops sharing one `live_room` are not supported [^workflow-engine] [^workflow-plan].
- **In-memory default approvals and process-local dispatch tracking (`workflow/plan.py`, `confirmation.py`)**: `SyncConfirmationGate` and `AsyncConfirmationGate` default to a process-local `dict[str, ConfirmationTicket]` (`ttl_seconds=600.0`, `max_tickets=10_000`) unless callers inject a `ConfirmationTicketStore` (such as `CacheConfirmationStore`, which uses multi-host `SyncCacheStore.add` single-use claims). `_ACTIVE_DISPATCHES` in `workflow/plan.py` is a module-level `set[str]` invisible to peer processes; peers rely on caller-supplied `worker_stopped=True` and a one-shot wall-clock lease (`time.time() + timeout + 30.0`) with no heartbeat or renewal [^workflow-plan] [^confirmation-gate].
- **Plan validation, step limits, and live broadcasts (`workflow/plan.py`, `workflow/_schema.py`)**: `WorkflowPlan.validate` validates literal arguments against compiled JSON Schema (`validate_json_schema`, covering types, enums, formats, nested objects/arrays, `$ref`/`$defs`, `anyOf`/`oneOf`, bounds, and patterns), and `_prepare` validates full resolved arguments before dispatch. `WorkflowPlanStep` supports per-step `timeout_seconds` (precedence: step timeout, `action.tool.timeout_seconds`, then `60.0` s) but omits conditional `condition` branching. `_dispatch` records sanitized outcome codes (`"dispatch:timeout:<outcome>"`, `"dispatch:tool_failed:<outcome>"`), and `reconcile_plan` sets `"Workflow action failed during dispatch"` on failed reservations. `WorkflowPlanCheckpoint.from_stored` decodes `stored.state` and `stored.plan` via JSON, rejects duplicate keys across them, and validates with strict `msgspec.convert`. `_notify` publishes `failed_nodes`, `skipped_nodes`, and `node_errors` to `WorkflowLiveState` and logs/swallows publish errors after a `2.0` s timeout [^workflow-plan] [^workflow-schema].
- **Checkpoint store topology and schema limits (`workflow_store.py`)**: `CacheWorkflowCheckpointStore` supports multi-host checkpointing across `vertebra.cache` schemes (`memory://`, `redis://`, `valkey://`, and SQL cache URLs) via time-limited `claim_revision` leases (non-transactional CAS; rejects L1-cached stores and unsupported schemes), and omits `delete_run`, `list_runs`, and `prune_expired`. `MemoryWorkflowCheckpointStore` stays in-memory, and `SQLiteWorkflowCheckpointStore` stays single-file/single-host only. The `WorkflowCheckpointStore` protocol defines only `load` and `compare_and_swap` (`delete_run`, `list_runs`, and `prune_expired` are concrete methods invoked best-effort via `getattr`). The `workflow_runs`, `workflow_plans`, and `workflow_step_outputs` tables in `SQLiteWorkflowCheckpointStore` define no SQLite `FOREIGN KEY` constraints [^workflow-store].

### Coupled Agent Modules

- **Process-local session locking and SQL CAS writes (`sessions/`)**: All `AgentSessionStore` backends (`Memory`, `KV`, `SQLSpec`, `Alchemy`, `ObjectStore`, and `BufferedSessionStore`) use a process-local `LockManager` with no distributed lock; multi-host coordination relies on `expected_revision` optimistic checks (`SessionRevisionConflictError`) and atomic SQL compare-and-swap predicates. `SQLSpecSessionStore` and `AlchemySessionStore` reject empty owners and internal `__scope__:` prefixes on all public entry points, and use CAS `UPDATE` + `INSERT` retry loops instead of dialect-specific `ON CONFLICT` upserts (`SQLSpecSessionStore._write_sql_session` narrows insert conflict handling to SQL integrity errors, while scope-state merge and `AlchemySessionStore` insert retries catch `Exception` before verifying concurrent rows). `MemorySessionStore` defaults to `max_sessions=1024`, `ttl_seconds=3600.0`, and rejects `distributed=True`. The `AND messages = :expected_messages` CAS predicate in `sessions/sql.py` requires a `messages` column type that supports `=`, such as `TEXT`, `VARCHAR`, or `JSONB` (not PostgreSQL `JSON` or Oracle `CLOB`) [^agent-sessions] [^agent-sessions-sql].
- **Process-local queued turn fallback (`controller.py`)**: When `queue_service` is `None` (the default), `AgentChatController.turns_async` runs via process-local `asyncio.create_task` stored in `self._queued_turns` (lost on restart and invisible to peer workers), whereas passing a `QueueService` dispatches `execute_queued_turn` with optional `CacheStore` turn-owner tracking [^agent-controller].
- **Stub executors (`planning.py`)**: `PlanTree.to_workflow` emits placeholder callables returning `"Executed {tid}"` when `executors` is omitted, while `WorkflowPlanner._generate` requests `GenerationOptions(output_schema=WORKFLOW_PLAN_OUTPUT_SCHEMA)` and strips exact JSON fences before `decode_json` [^agent-planning].

## Intentional Design Choices

- **Streaming-only provider transport**: All adapters call streaming POST endpoints with `Content-Type: application/json` (or `interactions` deferred polling in `GoogleGenAIProvider`), while `BatchStreamMixin.stream_chat` flattens `stream_chat_batches` and `AgentMessage.content` carries `str | Sequence[ContentPart]`. Non-streaming `generate_content` endpoints remain outside the provider interface [^agent-messages] [^provider-types] [^provider-http] [^provider-stream].
- **Redacted HTTP errors and progress-gated retries**: Native `provider_stream` `ProviderHttpError` exceptions keep only `status_code` and drop response bodies and headers (including `Retry-After` and provider messages) so raw upstream payloads cannot leak through stream exceptions (while `ProviderTransport.request_json` attaches parsed error `body`/`detail` for JSON control endpoints). Rust dialects read up to `ERROR_BODY_LIMIT` only to remap status codes before discarding the body. In `AgentRuntime`, emitting any `text`, `usage`, `provider_metadata`, or `cost_usd` sets `attempt.progress = True` and turns off retries to prevent duplicate output [^rs-py-errors] [^rs-stream-drive] [^provider-http] [^agent-runtime].
- **Fail-closed replay scoping and key checks**: All five provider families append `secrets.token_hex(8)` to `replay_key` whenever `client is not None` and `replay_scope is None` to avoid cross-test or cross-client replay collisions unless callers supply a stable `replay_scope`. `AnthropicProvider`, `OpenAICompatibleProvider`, and `OpenAIProvider` read environment API keys only when targeting their default endpoint URL, and `AzureOpenAIProvider` checks that `AZURE_OPENAI_API_KEY` matches HTTPS `.openai.azure.com` or `.services.ai.azure.com` endpoints matching `AZURE_OPENAI_ENDPOINT`. `OpenRouterProvider` defaults `provider` to `{"allow_fallbacks": False, "require_parameters": True}` and hashes seven routing fields into `replay_key`. `request_options` in `chat.py` blocks overriding `model`, `messages`, `stream`, `n`, `tools`, `functions`, `function_call`, and `provider` [^provider-anthropic] [^provider-chat] [^provider-responses].
- **Stateless server-storage defaults**: `GoogleGenAIProvider` `interactions` mode and `OpenAIProvider` Responses mode both send `"store": False` (and Responses sends `"include": ["reasoning.encrypted_content"]` with tool `"strict": False`). Conversation history stays client-managed [^provider-google] [^provider-responses].
- **Caller-owned immutability in `WireHistoryMemo`**: Cached dicts and lists are returned directly without defensive copying; callers must treat cached history entries as immutable [^provider-history].
- **Strict, bounded A2UI surface model**: `UIComponent` restricts surfaces to nine components (`Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form`, `Button`, `Tabs`). `validate_component_id` requires Python/UAX #31 identifiers (`str.isidentifier()`), rejecting hyphens, leading digits, whitespace, and punctuation. `A2UIBinding` accepts only `""` or `"/"`-prefixed RFC 6901 pointers. `render_sep1865_html` enforces CSP `default-src 'none'; style-src 'unsafe-inline';` with zero JavaScript, and `sanitize_url` permits only single-slash `/` or `#` relative paths plus `http`, `https`, and `mailto` (rejecting `//`, `./`, bare paths, `tel:`, `javascript:`, `data:`, `vbscript:`, and control characters) [^ui-builder] [^ui-html-fallback].
- **Explicit workflow ownership and cancellation safety**: `_PlanRun.__init__` rejects `None` values from `context.identity.owner_key()` so checkpoints stay owner-scoped. `WorkflowOutputBinding.resolve` traverses only `dict` (`str` keys) and `list` (non-negative `int` indices, excluding `bool`, `tuple`, and negative indices). Cancelled non-side-effecting steps are recorded as `"not_applied"` so resume can re-run them safely. `SQLiteWorkflowCheckpointStore` rejects `":memory:"` so callers pick `MemoryWorkflowCheckpointStore` explicitly [^workflow-engine] [^workflow-plan] [^workflow-store].
- **Strict tool input conventions**: All provider adapters validate non-blank `tool_call_id` values via `require_tool_call_id` before I/O. `AnthropicProvider` JSON-encodes non-error `tool_result.output` values, fills empty error text with `"Tool failed"`, and lifts inline `role == "system"` messages into top-level `system`. `GoogleGenAIProvider` JSON-encodes non-`str`, non-`dict` `function_result` payloads in `interactions` mode [^provider-http] [^provider-anthropic] [^provider-google] [^provider-responses].

## External Runtime, Protocol, and Vendor Constraints

- **Native Rust transport defaults**: `provider_stream` defaults to `max_frame_bytes=16_777_216` (16 MiB), `max_buffered_bytes=1_048_576` (1 MiB), and `timeout_s=None`. `OutboundClientConfig::default` sets `connect_timeout=10s`, `read_timeout=120s`, `timeout=None`, and `max_response_bytes=64 MiB` [^rs-http-client] [^rs-outbound-client].
- **Anthropic wire decoder (`anthropic.rs`)**: Accepts only `text`, `thinking`, `redacted_thinking`, and `tool_use` content blocks (rejecting server tools, citations, and media). Marks `complete=true` only for `stop_reason` in `{"end_turn", "stop_sequence", "tool_use"}`; `max_tokens`, `refusal`, and `pause_turn` fail incomplete and drop tool calls and replay data. Reports `thought_tokens=0`, `cost_usd=None`, and `continuation_token=None` [^rs-anthropic].
- **Bedrock wire decoder and AWS chain (`bedrock.py`, `bedrock.rs`)**: Allows one credential source, hardcodes SigV4 service `"bedrock"`, and depends on optional `botocore` for the default AWS chain (SSO, IMDS, ECS, `~/.aws/credentials`). Without `botocore`, the chain returns `None` and raises `ValueError`. The decoder buffers `reasoning.text` for replay only (never emitting `Delta::thought`), rejects unsigned reasoning blocks without `signature`, accepts only `end_turn`, `stop_sequence`, or `tool_use`, and leaves `response_model=None`, `thought_tokens=0`, `cost_usd=None`, and `continuation_token=None` [^provider-bedrock] [^rs-bedrock].
- **OpenAI-compatible wire decoder and Mistral IDs (`chat.py`, `openai_chat.rs`)**: Mistral requires 9-character ASCII alphanumeric tool call IDs, so `chat.py` aliases other IDs using `sha256[:9]`. The decoder rejects multi-choice streams (`choices.len()` other than 1 or `index` other than 0), buffers reasoning fields without emitting `Delta::thought`, marks only `stop` (without calls) or `tool_calls` (with calls) complete, reports `cost_usd` only for `openrouter`, and exposes no `continuation_token` [^provider-chat] [^rs-openai-chat].
- **Gemini API modes and Vertex AI regions (`google.py`, `gemini.rs`)**: Uses `/v1beta` for Developer API and `/v1beta1` for Vertex AI. Vertex AI restricts `location` to `("global", "us", "eu")` for `api_mode="interactions"` or default models (`gemini-4-hydrogen`, `gemini-4-neon`). `gemini_generate_content` reads only `candidates[0]`, rejects `partialArgs` and `willContinue` streaming function calls, accepts only `STOP` or `CONTINUATION` (with token), and omits `cost_usd`. `gemini_interactions` accepts only `completed`, `requires_action`, or `requires_continuation`, drops `usage` if any hop lacks it, omits `cache_write_input_tokens` and `cost_usd`, and maps `error` events to opaque `ProviderError::Stream` without an HTTP status [^provider-google] [^rs-gemini].
- **Ollama `/api/chat` wire constraints (`ollama.py`, `ollama.rs`)**: `role == "tool"` requires a resolvable `tool_name` (from `tool_result.name`, `message.name`, or prior assistant `tool_calls`) or raises `ValueError`, and fallback assistant `tool_calls` omit call `id`. The decoder buffers `message.thinking` for replay without `Delta::thought`, holds tool calls until `done: true`, rejects duplicate `call_id` values or non-object arguments, accepts only absent, `"stop"`, or `"tool_calls"` as `done_reason`, and reports `thought_tokens=0`, `cache_write_input_tokens=None`, `cost_usd=None`, and `continuation_token=None` [^provider-ollama] [^rs-ollama].
- **OpenAI and Azure Responses wire constraints (`responses.py`, `responses.rs`)**: Azure supports `/openai/v1` Responses URLs only (no `api-version` query mode). The decoder marks only `response.completed` with `status == "completed"` as complete (`response.failed`, `response.incomplete`, or `[DONE]` without a terminal event fail). It rejects terminal text that does not start with streamed text, matches `restore_reasoning` by `output_index` and `id` only, maps `error` events to opaque `ProviderError::Stream`, and leaves `cache_write_input_tokens=None`, `cost_usd=None`, and `continuation_token=None` [^provider-responses] [^rs-responses].
- **A2UI v1.0 and MCP protocol rules (`a2ui.py`)**: A2UI remains `v1.0` only with no `v0.8` or `v0.9` dialects; `validate_a2ui_peer_settings` accepts only `version == "1.0"` or `"1.*"` and requires `application/a2ui+json` when `mimeTypes` is supplied. `extract_a2ui_capabilities` checks top-level `client_capabilities["org.a2ui/ui"]` only when `protocol_version` differs from `"2026-07-28"` [^ui-a2ui].
- **A2A `0.3.0` compatibility boundaries (`_v03_compat.py`, `routes.py`, `sdk.py`, `bridges/a2a.py`)**: `ListTasks` is absent from both `V03_REST_OPERATIONS` and `V03_RPC_METHODS` in A2A `0.3.0` [^a2a-v03-compat]. `/v1` is reserved on HTTP+JSON prefixes because `A2AHttpHandler._resolve_rest` matches `segments[0] == "v1"` before tenant fallback, so `"v1"` cannot act as a `1.0` tenant slug [^a2a-routes]. Enabling `A2ABindingsConfig(enable_otel_plugin=True)` loads `a2a.plugins.otel.OpenTelemetryPlugin`, which requires `opentelemetry-api` (`a2a-sdk[telemetry]`) [^a2a-sdk]. `A2AClient.stream_message` raises `TypeError` unless the configured client provides a callable `stream()` method matching `AsyncHttpClient` [^a2a-client].
- **SQLite WAL and host topology (`workflow_store.py`)**: `SQLiteWorkflowCheckpointStore` requires the optional `vertebra.db.adapters.sqlite._native` native extension (`vertebra-core[sqlite]`) and opens SQLite with `wal_mode=True`, `synchronous="NORMAL"`, `max_readers=2`, and default `busy_timeout_ms=5000`. Under SQLite WAL, `synchronous="NORMAL"` can lose recently committed transactions on OS crash or power loss, and local POSIX WAL `-shm` files restrict the store to single-host workers [^workflow-store].

## Audit Scope

This chapter covers `src/py/vertebra/agent/providers/`, `src/py/vertebra/agent/ui/`, `src/py/vertebra/agent/workflow/`, `src/py/vertebra/agent/workflow_store.py`, `src/py/vertebra/agent/confirmation.py`, `src/py/vertebra/agent/sessions/`, `src/py/vertebra/agent/controller.py`, `src/py/vertebra/agent/planning.py`, `src/py/vertebra/agent/environments.py`, `src/py/vertebra/agent/bots/router.py`, A2A `0.3.0` compatibility boundaries in `src/py/vertebra/agent/a2a/{_v03_compat.py,routes.py,sdk.py}` and `src/py/vertebra/agent/bridges/a2a.py`, and paired Rust wire decoders under `src/rs/vertebra-core/src/outbound/provider/`. Protocol transport boundaries for MCP, A2A, ACP, OAuth proxy, and Gemini Live live in [MCP Implementation Limitations](mcp-limitations.md).

[^agent-messages]: `src/py/vertebra/agent/agents.py::AgentMessage`: Multimodal `AgentMessage` content model (`str | Sequence[ContentPart]`).
[^agent-runtime]: `src/py/vertebra/agent/runtime/core.py::AgentRuntime`: `AgentRuntime` retry rules, `GenerationOptions`, progress tracking, and `aclose()` lifecycle.
[^agent-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin`: `AgentPlugin` shutdown hook registration for `AgentRuntime`.
[^provider-types]: `src/py/vertebra/agent/providers/types.py::ModelCapabilities`: Provider capability declarations, `ServiceTier`, and multimodal `ContentPart` types.
[^provider-fallback]: `src/py/vertebra/agent/providers/fallback.py::FallbackModelProvider`: Pre-delta failover wrapper over ordered providers.
[^provider-http]: `src/py/vertebra/agent/providers/_http.py::ProviderTransport`: Provider HTTP streaming transport, per-adapter limits, `require_tool_call_id`, and continuation accounting.
[^provider-history]: `src/py/vertebra/agent/providers/_history.py::WireHistoryMemo`: Bounded wire history memoization cache.
[^provider-stream]: `src/py/vertebra/agent/providers/_stream.py::BatchStreamMixin`: `BatchStreamMixin` stream flattening adapter.
[^provider-anthropic]: `src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider`: Anthropic Messages streaming provider adapter.
[^provider-bedrock]: `src/py/vertebra/agent/providers/bedrock.py::BedrockProvider`: AWS Bedrock ConverseStream provider adapter.
[^provider-chat]: `src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider`: OpenAI-compatible and OpenRouter provider adapters.
[^provider-google]: `src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider`: Google GenAI Developer and Vertex AI provider adapter.
[^provider-ollama]: `src/py/vertebra/agent/providers/ollama.py::OllamaProvider`: Ollama native `/api/chat` NDJSON provider adapter.
[^provider-responses]: `src/py/vertebra/agent/providers/responses.py::OpenAIProvider`: OpenAI and Azure OpenAI Responses API adapters.
[^rs-http-client]: `src/rs/vertebra-py/src/http_client.rs::provider_stream`: Native `provider_stream` signature and framing defaults.
[^rs-py-errors]: `src/rs/vertebra-py/src/errors.rs::ProviderHttpError`: Redacted `ProviderHttpError` and `ProviderStreamError` Python types.
[^rs-outbound-client]: `src/rs/vertebra-core/src/outbound/client.rs::OutboundClientConfig`: Outbound HTTP client timeout and response size defaults.
[^rs-stream-drive]: `src/rs/vertebra-core/src/outbound/provider/stream.rs::drive`: Rust provider stream driver and error status remapping.
[^rs-anthropic]: `src/rs/vertebra-core/src/outbound/provider/anthropic.rs`: Rust Anthropic SSE wire decoder.
[^rs-bedrock]: `src/rs/vertebra-core/src/outbound/provider/bedrock.rs`: Rust Bedrock EventStream wire decoder.
[^rs-openai-chat]: `src/rs/vertebra-core/src/outbound/provider/openai_chat.rs`: Rust OpenAI chat completions SSE wire decoder.
[^rs-gemini]: `src/rs/vertebra-core/src/outbound/provider/gemini.rs`: Rust Gemini GenerateContent and Interactions wire decoders.
[^rs-ollama]: `src/rs/vertebra-core/src/outbound/provider/ollama.rs`: Rust Ollama NDJSON wire decoder.
[^rs-responses]: `src/rs/vertebra-core/src/outbound/provider/responses.rs`: Rust OpenAI Responses SSE wire decoder.
[^core-schema]: `src/py/vertebra/agent/core/schema.py::extract_a2ui_resource_uris`: Multi-URI A2UI resource extraction and syntax validation.
[^ui-a2ui]: `src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings`: A2UI capability validation, catalog constants, reserved tool checks, and A2A helpers.
[^ui-builder]: `src/py/vertebra/agent/ui/builder.py::UIComponent`: Closed nine-component A2UI `Surface` builder.
[^ui-html-fallback]: `src/py/vertebra/agent/ui/html_fallback.py::render_sep1865_html`: Static SEP-1865 HTML fallback renderer and URL sanitizer.
[^mcp-models]: `src/py/vertebra/agent/mcp/models.py::A2UI_DEFAULT_CATALOG_ID`: Shared A2UI default catalog identifier constant.
[^mcp-server]: `src/py/vertebra/agent/mcp/server.py::MCPServer`: MCP server static A2UI and SEP-1865 resource registration.
[^mcp-service]: `src/py/vertebra/agent/mcp/service.py`: MCP exact reserved A2UI tool gating.
[^mcp-catalog]: `src/py/vertebra/agent/mcp/registry/catalog.py::validate_ui_links_for`: MCP catalog A2UI link validation.
[^mcp-validator]: `src/py/vertebra/agent/mcp/validator.py::validate_mcp_readiness`: MCP readiness checks for A2UI UI resource links.
[^workflow-engine]: `src/py/vertebra/agent/workflow/engine.py::WorkflowEngine`: Event-driven graph `WorkflowEngine` with durable checkpoints, run deadlines, and HITL resume.
[^workflow-graph]: `src/py/vertebra/agent/workflow/graph.py::Workflow`: Clean-break edges-first `Workflow` graph definition and `RequestInput` interrupts.
[^workflow-plan]: `src/py/vertebra/agent/workflow/plan.py::WorkflowPlan`: Model-authored `WorkflowPlan` validation, step timeouts, execution, and reservation lease tracking.
[^workflow-schema]: `src/py/vertebra/agent/workflow/_schema.py::validate_json_schema`: JSON Schema validator for workflow plan literal and resolved arguments.
[^workflow-store]: `src/py/vertebra/agent/workflow_store.py::CacheWorkflowCheckpointStore`: Multi-host `CacheWorkflowCheckpointStore` and single-host `SQLiteWorkflowCheckpointStore`.
[^confirmation-gate]: `src/py/vertebra/agent/confirmation.py::AsyncConfirmationGate`: Tool confirmation gates with memory default and `CacheConfirmationStore`.
[^agent-sessions]: `src/py/vertebra/agent/sessions/protocol.py::AgentSessionStore`: Agent session stores and process-local locking.
[^agent-sessions-sql]: `src/py/vertebra/agent/sessions/sql.py::SQLSpecSessionStore`: SQL session stores with owner validation and compare-and-swap persistence.
[^agent-controller]: `src/py/vertebra/agent/controller.py::AgentChatController`: Chat controller queued turns with optional `queue_service` and shared owner checks.
[^agent-planning]: `src/py/vertebra/agent/planning.py::WorkflowPlanner`: `PlanTree` conversion and raw JSON workflow planner.
[^agent-environments]: `src/py/vertebra/agent/environments.py::LocalEnvironment`: Workspace-confined `LocalEnvironment` sandbox implementation (remote adapters `E2B`, `Daytona`, `OpenSandbox`, and `k8s-agent-sandbox` remain unshipped).
[^bots-router]: `src/py/vertebra/agent/bots/router.py::BotRouter`: Native chat bot router for Slack, Discord, and Google Chat adapters (`TeamsRunner` and `LiveKitRunner` remain unshipped).
[^a2a-v03-compat]: `src/py/vertebra/agent/a2a/_v03_compat.py::V03CompatDispatcher`: A2A `0.3.0` compatibility dispatcher omitting `ListTasks`.
[^a2a-routes]: `src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler`: Native A2A route handler reserving `/v1` on HTTP+JSON prefixes for A2A `0.3.0`.
[^a2a-sdk]: `src/py/vertebra/agent/a2a/sdk.py::A2ABindingsConfig`: `A2ABindingsConfig` with opt-in `enable_otel_plugin` requiring `opentelemetry-api` (`a2a-sdk[telemetry]`).
[^a2a-client]: `src/py/vertebra/agent/bridges/a2a.py::A2AClient`: Outbound A2A client requiring an `AsyncHttpClient` supporting `stream()` for SSE streaming.
