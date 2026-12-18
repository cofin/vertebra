---
type: Concept
title: "Agent Providers, A2UI Surfaces, and Workflow Durability Limitations"
description: "Verified bugs, missing capabilities, intentional design choices, and external constraints across vertebra.agent model providers, A2UI surface helpers, workflow execution, and checkpoint stores (issue #429)."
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
    title: Provider HTTP streaming transport and continuation accounting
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
  - id: ui-a2ui
    resource: repo:src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings
    title: A2UI capability validation, catalog constants, and A2A helpers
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
    title: MCP reserved a2ui_* tool gating
  - id: provider-types
    resource: repo:src/py/vertebra/agent/providers/types.py::ModelCapabilities
    title: Model provider capabilities, ServiceTier, and multimodal ContentPart types
  - id: provider-fallback
    resource: repo:src/py/vertebra/agent/providers/fallback.py::FallbackModelProvider
    title: Pre-delta failover model provider wrapper
  - id: workflow-engine
    resource: repo:src/py/vertebra/agent/workflow/engine.py::WorkflowEngine
    title: Event-driven graph WorkflowEngine with durable checkpoints and HITL resume
  - id: workflow-graph
    resource: repo:src/py/vertebra/agent/workflow/graph.py::Workflow
    title: Clean-break edges-first Workflow graph definition and RequestInput interrupts
  - id: workflow-plan
    resource: repo:src/py/vertebra/agent/workflow/plan.py::WorkflowPlan
    title: Model-authored WorkflowPlan execution and reservation lease tracking
  - id: workflow-store
    resource: repo:src/py/vertebra/agent/workflow_store.py::CacheWorkflowCheckpointStore
    title: Multi-host CacheWorkflowCheckpointStore and single-host SQLiteWorkflowCheckpointStore
  - id: confirmation-gate
    resource: repo:src/py/vertebra/agent/confirmation.py::AsyncConfirmationGate
    title: Tool confirmation gates with memory default and CacheConfirmationStore
  - id: agent-sessions
    resource: repo:src/py/vertebra/agent/sessions/protocol.py::AgentSessionStore
    title: Agent session stores and process-local locking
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
---

# Agent Providers, A2UI Surfaces, and Workflow Durability Limitations

<!-- truth: start -->
- Model providers under `src/py/vertebra/agent/providers/` support streaming POST calls with multimodal `AgentMessage.content` (`TextPart`, `BinaryPart`, `FileUriPart`), `output_schema`, `tool_choice`, `prompt_cache_key`, `ServiceTier`, and HTTP `529` retry/failover (`FallbackModelProvider`), while omitting per-request stream limit overrides (`max_frame_bytes`, `max_buffered_bytes`, `timeout_s`) and live cloud tests remain offline-only by default [^agent-messages] [^provider-types] [^provider-http] [^provider-fallback] [^agent-runtime] [^agent-plugin].
- `GoogleGenAIProvider` omits `WireHistoryMemo`, `safetySettings`, server tools, and a `v1` toggle; `BedrockProvider` wraps `toolResult` as `[{"json": output}]` and omits `guardrailConfig`, `additionalModelRequestFields`, and `cachePoint` [^provider-google] [^provider-bedrock].
- `a2ui.py` still defines distinct `A2UI_DEFAULT_CATALOG_ID` (`catalogs/standard/v1.0`) and `A2UI_BASIC_CATALOG_ID` (`specification/v1_0/catalogs/basic/catalog.json`) constants and gates all `a2ui_*` tool names by prefix in `is_reserved_a2ui_tool` and `MCPCore._prepare_a2ui_tool_call`, while `validate_a2ui_peer_settings` validates catalog ID URIs and `with_a2ui_capabilities`/`a2ui_artifact` preserve overrides and `DataPart` metadata [^ui-a2ui] [^mcp-models] [^mcp-service].
- `html_fallback.py` emits static zero-JavaScript HTML under CSP `default-src 'none'; style-src 'unsafe-inline';`, supports plain-string `FormField.options` only (no value/label pairs), and ignores `gap` values outside `px`, `rem`, `em`, or `%` [^ui-html-fallback].
- `WorkflowEngine` drives clean-break `Workflow(edges=[...])` graphs with automatic checkpoint persistence, per-node `RetryConfig`, `RequestInput` resume, `run_timeout_seconds`, `store_ttl_seconds` pruning, and `max_concurrent_steps`; `watchdog_interval` still only informs default `store_ttl_seconds` with no background watchdog loop [^workflow-engine] [^workflow-graph].
- `CacheWorkflowCheckpointStore` provides multi-host checkpoint persistence over `vertebra.cache` alongside `CacheConfirmationStore` (`SyncConfirmationGate` and `AsyncConfirmationGate` default to in-memory tickets unless a `ConfirmationTicketStore` is supplied), while `_ACTIVE_DISPATCHES` in `workflow/plan.py` remains process-local without heartbeat renewal [^workflow-store] [^workflow-plan] [^confirmation-gate].
- `SQLiteWorkflowCheckpointStore` remains single-host only (`wal_mode=True`, `synchronous="NORMAL"`) and defines no SQLite `FOREIGN KEY` constraints across `workflow_runs`, `workflow_plans`, and `workflow_step_outputs` [^workflow-store].
- `AgentSessionStore` locking (`_LockManager`) remains process-local across backends alongside optimistic `expected_revision` checks and `BufferedSessionStore`, and `AgentChatController.turns_async` falls back to process-local tasks when `queue_service` is `None` [^agent-sessions] [^agent-controller].
- Remote sandbox `AgentEnvironment` adapters (`E2B`, `Daytona`, `OpenSandbox`, `k8s-agent-sandbox`) and optional `TeamsRunner` / `LiveKitRunner` channel and voice adapters remain unshipped beyond `LocalEnvironment` and the built-in Slack, Discord, and Google Chat adapters [^agent-environments] [^bots-router].
<!-- truth: end -->

This chapter documents verified bugs, missing capabilities, intentional design choices, and external constraints for GitHub issue `#429` (`#543`, `#544`, `#545` resolved). Related protocol boundaries live in [MCP Implementation Limitations](mcp-limitations.md), [Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols](mcp-and-a2a-protocol-harness.md), and [A2UI, AI Studio, and Gemini Live](a2ui-aistudio-and-gemini-live.md).

## Verified Bugs and Missing Code Gaps

### Model Providers

Cross-provider gaps affect every adapter under `src/py/vertebra/agent/providers/`:

- `ProviderTransport.open` and all provider constructors omit `max_frame_bytes`, `max_buffered_bytes`, and `timeout_s`, so Python callers cannot override native stream limits per adapter [^provider-http] [^rs-http-client].
- `stream_batches` places no hop-count cap on `next_hop` continuations, `_sum_usage` returns `None` if any hop omits usage, and `_usage_delta` keeps `response_model`, `finish_reason`, and `cost_usd` from the final hop only. Tool calls are withheld until the final hop completes [^provider-http].
- `ProviderStreamError` subclasses `(HttpClientError, ValueError)` with no `status_code`, and `stream_batches` raises `ValueError` on incomplete summaries. `AgentRuntime._is_retryable` retries neither stream errors nor HTTP 401 (only `GoogleGenAIProvider` performs a single pre-yield 401 retry after invalidating `_token_cache`) [^rs-py-errors] [^provider-http] [^agent-runtime] [^provider-google].
- `WireHistoryMemo` defaults to `capacity=256`, raises `ValueError` below 1, and holds strong references to `AgentMessage` objects keyed by `(id(message), variant)` until eviction. It releases its lock while building, so concurrent misses compute the same history more than once [^provider-history].

Adapter-specific missing controls and remaining limits (`GenerationOptions` covers `temperature`, `max_tokens`, `top_p`, `top_k`, `stop_sequences`, `output_schema`, `prompt_cache_key`, `service_tier`, and `tool_choice` across providers with wire-specific omissions below; live cloud tests in `src/py/tests/integration/agent/test_providers_live.py`, `src/py/tests/integration/agent/test_decisions_live.py`, and preview Decisions/Google Cloud endpoints stay skipped offline unless credentials and `VERTEBRA_LIVE_*` variables are set):

- **Anthropic (`anthropic.py`)**: Defaults `max_tokens=4096` and `anthropic_version="2023-06-01"`. Supports `tool_choice`, `output_config.format`, system `cache_control`, and `service_tier` (`standard`, `priority`), while omitting `anthropic-beta` headers and custom headers [^provider-anthropic].
- **Bedrock (`bedrock.py`)**: Supports `toolChoice`, `BinaryPart`, and `s3://` `FileUriPart`, while omitting `guardrailConfig`, `additionalModelRequestFields`, and `cachePoint` and wrapping every `toolResult` as `[{"json": output}]` with no text blocks, media blocks, or `status: "error"` field [^provider-bedrock].
- **OpenAI-compatible and OpenRouter (`chat.py`)**: Accepts only seven fixed profiles (`openai`, `groq`, `deepseek`, `mistral`, `xai`, `vllm`, `openrouter`). Missing `api_key` values are not validated locally, so requests go out with empty auth headers until HTTP 401 returns. `stream_options: {"include_usage": True}` defaults on for `openai`, `deepseek`, and `vllm` only. A `role == "tool"` message with `tool_call_id=None` sends `"tool_call_id": None` without raising [^provider-chat].
- **Google GenAI (`google.py`)**: Supports `output_schema`, `prompt_cache_key` (`cachedContent`), `tool_choice` (`functionCallingConfig`), `service_tier` (`deferred` polling in `interactions` mode), and multimodal parts, while omitting `WireHistoryMemo`, `safetySettings`, server tools, and a `v1` endpoint toggle [^provider-google].
- **Ollama (`ollama.py`)**: Targets `/api/chat` NDJSON only (forwarding `GenerationOptions` `temperature`, `max_tokens` as `num_predict`, `top_p`, `top_k`, `stop_sequences` as `stop`, `output_schema` as `format`, and `image/*` `BinaryPart`). It omits `/api/generate`, embeddings, `FileUriPart`, and `keep_alive` [^provider-ollama].
- **OpenAI and Azure Responses (`responses.py`)**: Supports `tool_choice`, `text.format`, `prompt_cache_key`, `service_tier`, and multimodal parts, while still passing inline `role == "system"` messages into `input` alongside `instructions` and ignoring `GenerationOptions.top_k` and `stop_sequences`. It omits `previous_response_id`, `metadata`, `truncation`, and built-in server tools [^provider-responses].

### A2UI Surface Helpers

- **Catalog identifier mismatch and unvalidated peer catalog membership (`a2ui.py`, `mcp/models.py`)**: `A2UI_DEFAULT_CATALOG_ID` is `"https://a2ui.org/catalogs/standard/v1.0"`, while `A2UI_BASIC_CATALOG_ID` is `"https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json"`. `validate_a2ui_peer_settings` validates catalog entry URI syntax (`_is_valid_catalog_id`) and `acceptInlineCatalogs` boolean typing without restricting custom catalogs to `A2UI_STANDARD_CATALOG_IDS` [^ui-a2ui] [^mcp-models].
- **Over-broad reserved tool gating (`a2ui.py`, `mcp/service.py`)**: `is_reserved_a2ui_tool` and `MCPCore._prepare_a2ui_tool_call` still check `name.startswith("a2ui_")` rather than exact membership in the four-item `A2UI_RESERVED_TOOLS` set (`a2ui_action`, `a2ui_error`, `a2ui_call_function`, `a2ui_function_response`), so any custom `a2ui_*` tool is gated behind `org.a2ui/ui` [^ui-a2ui] [^mcp-service].
- **Single-URI extraction and mapping-only helpers (`a2ui.py`)**: `extract_a2ui_resource_uris` returns only a single `resourceUri` without URI validation, and `extract_renderer_data_model` and `extract_a2a_a2ui_metadata` accept `Mapping` payloads only [^ui-a2ui].
- **Snapshot-only builder and sticky template fields (`builder.py`, `mcp/server.py`)**: `to_a2ui_messages` always emits a full `createSurface`, flattened `updateComponents`, and optional `updateDataModel` snapshot with no incremental patch helper. `Form` has no `action_context` field (unlike `Button`). `Surface.template` wrapping an existing `Surface` cannot reset a custom `catalog_id` to `A2UI_DEFAULT_CATALOG_ID` or clear `send_data_model=True` to `False`. `MCPServer._register_surface_resources` pre-renders `a2ui_json` and `sep_html` once at registration; `_read_a2ui` and `_read_sep` ignore URI template parameters [^ui-builder] [^mcp-server].
- **HTML fallback rendering limits (`html_fallback.py`)**: `_render_flex` ignores `gap` values outside `px`, `rem`, `em`, or `%`. `_render_form_field` supports plain-string `FormField.options` only (no separate value/label pairs) [^ui-html-fallback].

### Workflow Engine and Checkpoint Store

- **Watchdog configuration (`workflow/plan.py`, `workflow/engine.py`)**: `WorkflowEngine.__init__` validates and stores `watchdog_interval` solely to derive the default `store_ttl_seconds` floor (`86_400` seconds minimum); no background watchdog loop polls `watchdog_interval` [^workflow-engine] [^workflow-plan].
- **In-memory default approvals and process-local dispatch tracking (`workflow/plan.py`, `confirmation.py`)**: `SyncConfirmationGate` and `AsyncConfirmationGate` default to a process-local `dict[str, ConfirmationTicket]` (`ttl_seconds=600.0`, `max_tickets=10_000`) unless callers inject a `ConfirmationTicketStore` (such as `CacheConfirmationStore`, which supports multi-host `SyncCacheStore.add` single-use claims). `_ACTIVE_DISPATCHES` in `workflow/plan.py` is a module-level `set[str]` invisible to peer processes; peers rely on caller-supplied `worker_stopped=True` and a one-shot wall-clock lease (`time.time() + timeout + 30.0`) with no heartbeat or renewal [^workflow-plan] [^confirmation-gate].
- **Plan validation and observability limits (`workflow/plan.py`)**: `WorkflowPlan.validate` checks only top-level `required` keys and `additionalProperties: False` names (not JSON Schema types, enums, formats, or nested schemas). `WorkflowPlanStep` lacks `condition` and per-step `timeout_seconds` (falling back to `action.tool.timeout_seconds` or `60.0` s). `_dispatch` records only `type(exc).__name__` in `checkpoint.errors`, and `reconcile_plan` hardcodes `"Workflow action failed during dispatch"`. `WorkflowPlanCheckpoint.from_stored` splices raw JSON slices (`stored.state[:-1] + b"," + stored.plan[1:]`), assuming non-empty objects with no trailing whitespace and separate keys. `_notify` swallows errors after a `2.0` s timeout and omits `failed_nodes`, `skipped_nodes`, and `errors` from plan `WorkflowLiveState` broadcasts [^workflow-plan].
- **Checkpoint store topology and schema limits (`workflow_store.py`)**: `CacheWorkflowCheckpointStore` provides distributed multi-host checkpoints across `vertebra.cache` schemes (`memory://`, `redis://`, `valkey://`, and SQL cache URLs) via `claim_revision` leases, while `MemoryWorkflowCheckpointStore` stays unbounded/in-memory and `SQLiteWorkflowCheckpointStore` stays single-file/single-host only. The `WorkflowCheckpointStore` protocol defines only `load` and `compare_and_swap` (`delete_run`, `list_runs`, and `prune_expired` are concrete methods invoked best-effort via `getattr`). The `workflow_runs`, `workflow_plans`, and `workflow_step_outputs` tables in `SQLiteWorkflowCheckpointStore` define no SQLite `FOREIGN KEY` constraints [^workflow-store].

### Coupled Agent Modules

- **Process-local session locking (`sessions/`)**: All `AgentSessionStore` backends (`Memory`, `KV`, `SQLSpec`, `Alchemy`, `ObjectStore`, and `BufferedSessionStore`) use an in-memory `_LockManager` with no distributed lock; multi-host coordination relies on `expected_revision` optimistic checks (`SessionRevisionConflictError`). `SQLSpecSessionStore.save` and `AlchemySessionStore.save` run manual UPDATE, INSERT, and fallback UPDATE catching bare `Exception` instead of using native `ON CONFLICT` upserts. `MemorySessionStore` defaults to `max_sessions=1024` and `ttl_seconds=3600.0` [^agent-sessions].
- **Process-local queued turn fallback (`controller.py`)**: When `queue_service` is `None` (the default), `AgentChatController.turns_async` runs via process-local `asyncio.create_task` stored in `self._queued_turns` (lost on restart and invisible to peer workers), whereas passing a `QueueService` dispatches `execute_queued_turn` with optional `CacheStore` turn-owner tracking [^agent-controller].
- **Stub executors (`planning.py`)**: `PlanTree.to_workflow` emits placeholder callables returning `"Executed {tid}"` when `executors` is omitted, while `WorkflowPlanner._generate` now requests `GenerationOptions(output_schema=WORKFLOW_PLAN_OUTPUT_SCHEMA)` and strips exact JSON fences before `decode_json` [^agent-planning].

## Intentional Design Choices

- **Streaming-only provider transport**: All adapters call streaming POST endpoints with `Content-Type: application/json` (or `interactions` deferred polling in `GoogleGenAIProvider`), while `BatchStreamMixin.stream_chat` flattens `stream_chat_batches` and `AgentMessage.content` carries `str | Sequence[ContentPart]`. Non-streaming `generate_content` endpoints remain outside the provider interface [^agent-messages] [^provider-types] [^provider-http] [^provider-stream].
- **Redacted HTTP errors and progress-gated retries**: `ProviderHttpError` keeps only `status_code` and drops response bodies and headers (including `Retry-After` and provider messages) so raw upstream payloads cannot leak through exceptions. Some Rust dialects read up to `ERROR_BODY_LIMIT` only to remap the status code before discarding the body. In `AgentRuntime`, emitting any `text`, `usage`, `provider_metadata`, or `cost_usd` sets `attempt.progress = True` and turns off retries to prevent duplicate output [^rs-py-errors] [^rs-stream-drive] [^agent-runtime].
- **Fail-closed replay scoping and key checks**: All five provider families append `secrets.token_hex(8)` to `replay_key` whenever `client is not None` and `replay_scope is None` to avoid cross-test or cross-client replay collisions unless callers supply a stable `replay_scope`. `AnthropicProvider`, `OpenAICompatibleProvider`, and `OpenAIProvider` read environment API keys only when targeting their default endpoint URL, and `AzureOpenAIProvider` checks that `AZURE_OPENAI_API_KEY` matches HTTPS `.openai.azure.com` or `.services.ai.azure.com` endpoints matching `AZURE_OPENAI_ENDPOINT`. `OpenRouterProvider` defaults `provider` to `{"allow_fallbacks": False, "require_parameters": True}` and hashes seven routing fields into `replay_key`. `request_options` in `chat.py` blocks overriding `model`, `messages`, `stream`, `n`, `tools`, `functions`, `function_call`, and `provider` [^provider-anthropic] [^provider-chat] [^provider-responses].
- **Stateless server-storage defaults**: `GoogleGenAIProvider` `interactions` mode and `OpenAIProvider` Responses mode both send `"store": False` (and Responses sends `"include": ["reasoning.encrypted_content"]` with tool `"strict": False`). Conversation history stays client-managed [^provider-google] [^provider-responses].
- **Caller-owned immutability in `WireHistoryMemo`**: Cached dicts and lists are returned directly without defensive copying; callers must treat cached history entries as immutable [^provider-history].
- **Strict, bounded A2UI surface model**: `UIComponent` restricts surfaces to nine components (`Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form`, `Button`, `Tabs`). `validate_component_id` requires Python/UAX #31 identifiers (`str.isidentifier()`), rejecting hyphens, leading digits, whitespace, and punctuation. `A2UIBinding` accepts only `""` or `"/"`-prefixed RFC 6901 pointers. `render_sep1865_html` enforces CSP `default-src 'none'; style-src 'unsafe-inline';` with zero JavaScript, and `sanitize_url` permits only single-slash `/` or `#` relative paths plus `http`, `https`, and `mailto` (rejecting `//`, `./`, bare paths, `tel:`, `javascript:`, `data:`, `vbscript:`, and control characters) [^ui-builder] [^ui-html-fallback].
- **Explicit workflow ownership and cancellation safety**: `_PlanRun.__init__` rejects `None` values from `context.identity.owner_key()` so checkpoints stay owner-scoped. `WorkflowOutputBinding.resolve` traverses only `dict` (`str` keys) and `list` (non-negative `int` indices, excluding `bool`, `tuple`, and negative indices). Cancelled non-side-effecting steps are recorded as `"not_applied"` so resume can re-run them safely. `SQLiteWorkflowCheckpointStore` rejects `":memory:"` so callers pick `MemoryWorkflowCheckpointStore` explicitly [^workflow-engine] [^workflow-store].
- **Strict tool input conventions**: `AnthropicProvider` and `OpenAIProvider` raise `ValueError` for `role == "tool"` messages without `tool_call_id`. `AnthropicProvider` JSON-encodes non-error `tool_result.output` values, fills empty error text with `"Tool failed"`, and lifts inline `role == "system"` messages into top-level `system`. `GoogleGenAIProvider` JSON-encodes non-`str`, non-`dict` `function_result` payloads in `interactions` mode [^provider-anthropic] [^provider-google] [^provider-responses].

## External Runtime, Protocol, and Vendor Constraints

- **Native Rust transport defaults**: `provider_stream` defaults to `max_frame_bytes=16_777_216` (16 MiB), `max_buffered_bytes=1_048_576` (1 MiB), and `timeout_s=None`. `OutboundClientConfig::default` sets `connect_timeout=10s`, `read_timeout=120s`, `timeout=None`, and `max_response_bytes=64 MiB` [^rs-http-client] [^rs-outbound-client].
- **Anthropic wire decoder (`anthropic.rs`)**: Accepts only `text`, `thinking`, `redacted_thinking`, and `tool_use` content blocks (rejecting server tools, citations, and media). Marks `complete=true` only for `stop_reason` in `{"end_turn", "stop_sequence", "tool_use"}`; `max_tokens`, `refusal`, and `pause_turn` fail incomplete and drop tool calls and replay data. Reports `thought_tokens=0`, `cost_usd=None`, and `continuation_token=None` [^rs-anthropic].
- **Bedrock wire decoder and AWS chain (`bedrock.py`, `bedrock.rs`)**: Allows one credential source, hardcodes SigV4 service `"bedrock"`, and depends on optional `botocore` for the default AWS chain (SSO, IMDS, ECS, `~/.aws/credentials`). Without `botocore`, the chain returns `None` and raises `ValueError`. The decoder buffers `reasoning.text` for replay only (never emitting `Delta::thought`), rejects unsigned reasoning blocks without `signature`, accepts only `end_turn`, `stop_sequence`, or `tool_use`, and leaves `response_model=None`, `thought_tokens=0`, `cost_usd=None`, and `continuation_token=None` [^provider-bedrock] [^rs-bedrock].
- **OpenAI-compatible wire decoder and Mistral IDs (`chat.py`, `openai_chat.rs`)**: Mistral requires 9-character ASCII alphanumeric tool call IDs, so `chat.py` aliases other IDs using `sha256[:9]`. The decoder rejects multi-choice streams (`choices.len()` other than 1 or `index` other than 0), buffers reasoning fields without emitting `Delta::thought`, marks only `stop` (without calls) or `tool_calls` (with calls) complete, reports `cost_usd` only for `openrouter`, and exposes no `continuation_token` [^provider-chat] [^rs-openai-chat].
- **Gemini API modes and Vertex AI regions (`google.py`, `gemini.rs`)**: Uses `/v1beta` for Developer API and `/v1beta1` for Vertex AI. Vertex AI restricts `location` to `("global", "us", "eu")` for `api_mode="interactions"` or default models (`gemini-4-hydrogen`, `gemini-4-neon`). `gemini_generate_content` reads only `candidates[0]`, rejects `partialArgs` and `willContinue` streaming function calls, accepts only `STOP` or `CONTINUATION` (with token), and omits `cost_usd`. `gemini_interactions` accepts only `completed`, `requires_action`, or `requires_continuation`, drops `usage` if any hop lacks it, omits `cache_write_input_tokens` and `cost_usd`, and maps `error` events to opaque `ProviderError::Stream` without an HTTP status [^provider-google] [^rs-gemini].
- **Ollama `/api/chat` wire constraints (`ollama.py`, `ollama.rs`)**: `role == "tool"` requires a resolvable `tool_name` (from `tool_result.name`, `message.name`, or prior assistant `tool_calls`) or raises `ValueError`, and fallback assistant `tool_calls` omit call `id`. The decoder buffers `message.thinking` for replay without `Delta::thought`, holds tool calls until `done: true`, rejects duplicate `call_id` values or non-object arguments, accepts only absent, `"stop"`, or `"tool_calls"` as `done_reason`, and reports `thought_tokens=0`, `cache_write_input_tokens=None`, `cost_usd=None`, and `continuation_token=None` [^provider-ollama] [^rs-ollama].
- **OpenAI and Azure Responses wire constraints (`responses.py`, `responses.rs`)**: Azure supports `/openai/v1` Responses URLs only (no `api-version` query mode). The decoder marks only `response.completed` with `status == "completed"` as complete (`response.failed`, `response.incomplete`, or `[DONE]` without a terminal event fail). It rejects terminal text that does not start with streamed text, matches `restore_reasoning` by `output_index` and `id` only, maps `error` events to opaque `ProviderError::Stream`, and leaves `cache_write_input_tokens=None`, `cost_usd=None`, and `continuation_token=None` [^provider-responses] [^rs-responses].
- **A2UI v1.0 and MCP protocol rules (`a2ui.py`)**: `validate_a2ui_peer_settings` accepts only `version == "1.0"` or `"1.*"` and requires `application/a2ui+json` when `mimeTypes` is supplied. `extract_a2ui_capabilities` checks top-level `client_capabilities["org.a2ui/ui"]` only when `protocol_version` differs from `"2026-07-28"` [^ui-a2ui].
- **SQLite WAL and host topology (`workflow_store.py`)**: `SQLiteWorkflowCheckpointStore` requires the optional `vertebra._sqlite` native extension (`vertebra-core[sqlite]`) and opens SQLite with `wal_mode=True`, `synchronous="NORMAL"`, `max_readers=2`, and default `busy_timeout_ms=5000`. Under SQLite WAL, `synchronous="NORMAL"` can lose recently committed transactions on OS crash or power loss, and local POSIX WAL `-shm` files restrict the store to single-host workers [^workflow-store].

## Audit Scope and Open Questions

This audit skipped `src/py/vertebra/agent/a2a/` (outside A2UI handoff), `src/py/vertebra/agent/acp/`, `src/py/vertebra/agent/bridges/`, `src/py/vertebra/agent/aistudio/`, `src/py/vertebra/agent/live/` (separate WebSocket bridge), `src/py/vertebra/agent/mcp/` (beyond A2UI models, resource registration, and reserved tool gating), and `src/py/vertebra/agent/tools/`.

Open questions for follow-up under issue `#429`:

- Should `providers/` expose additional per-request controls (`safetySettings`, `anthropic-beta`, custom headers) and `timeout_s`, `max_frame_bytes`, and `max_buffered_bytes`, or stay minimal?
- Should `WorkflowEngine` run a background loop for `watchdog_interval` or remove the unused interval?

[^agent-messages]: `src/py/vertebra/agent/agents.py::AgentMessage`: Multimodal `AgentMessage` content model (`str | Sequence[ContentPart]`).
[^agent-runtime]: `src/py/vertebra/agent/runtime/core.py::AgentRuntime`: `AgentRuntime` retry rules, `GenerationOptions`, progress tracking, and `aclose()` lifecycle.
[^agent-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin`: `AgentPlugin` shutdown hook registration for `AgentRuntime`.
[^provider-types]: `src/py/vertebra/agent/providers/types.py::ModelCapabilities`: Provider capability declarations, `ServiceTier`, and multimodal `ContentPart` types.
[^provider-fallback]: `src/py/vertebra/agent/providers/fallback.py::FallbackModelProvider`: Pre-delta failover wrapper over ordered providers.
[^provider-http]: `src/py/vertebra/agent/providers/_http.py::ProviderTransport`: Provider HTTP streaming transport and continuation accounting.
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
[^ui-a2ui]: `src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings`: A2UI capability validation, catalog constants, and A2A helpers.
[^ui-builder]: `src/py/vertebra/agent/ui/builder.py::UIComponent`: Closed nine-component A2UI `Surface` builder.
[^ui-html-fallback]: `src/py/vertebra/agent/ui/html_fallback.py::render_sep1865_html`: Static SEP-1865 HTML fallback renderer and URL sanitizer.
[^mcp-models]: `src/py/vertebra/agent/mcp/models.py::A2UI_DEFAULT_CATALOG_ID`: Shared A2UI default catalog identifier constant.
[^mcp-server]: `src/py/vertebra/agent/mcp/server.py::MCPServer`: MCP server static A2UI and SEP-1865 resource registration.
[^mcp-service]: `src/py/vertebra/agent/mcp/service.py`: MCP reserved `a2ui_*` tool gating.
[^workflow-engine]: `src/py/vertebra/agent/workflow/engine.py::WorkflowEngine`: Event-driven graph `WorkflowEngine` with durable checkpoints and HITL resume.
[^workflow-graph]: `src/py/vertebra/agent/workflow/graph.py::Workflow`: Clean-break edges-first `Workflow` graph definition and `RequestInput` interrupts.
[^workflow-plan]: `src/py/vertebra/agent/workflow/plan.py::WorkflowPlan`: Model-authored `WorkflowPlan` execution and reservation lease tracking.
[^workflow-store]: `src/py/vertebra/agent/workflow_store.py::CacheWorkflowCheckpointStore`: Multi-host `CacheWorkflowCheckpointStore` and single-host `SQLiteWorkflowCheckpointStore`.
[^confirmation-gate]: `src/py/vertebra/agent/confirmation.py::AsyncConfirmationGate`: Tool confirmation gates with memory default and `CacheConfirmationStore`.
[^agent-sessions]: `src/py/vertebra/agent/sessions/protocol.py::AgentSessionStore`: Agent session stores and process-local locking.
[^agent-controller]: `src/py/vertebra/agent/controller.py::AgentChatController`: Chat controller queued turns with optional `queue_service` and shared owner checks.
[^agent-planning]: `src/py/vertebra/agent/planning.py::WorkflowPlanner`: `PlanTree` conversion and raw JSON workflow planner.
[^agent-environments]: `src/py/vertebra/agent/environments.py::LocalEnvironment`: Workspace-confined `LocalEnvironment` sandbox implementation (remote adapters `E2B`, `Daytona`, `OpenSandbox`, and `k8s-agent-sandbox` remain unshipped).
[^bots-router]: `src/py/vertebra/agent/bots/router.py::BotRouter`: Native chat bot router for Slack, Discord, and Google Chat adapters (`TeamsRunner` and `LiveKitRunner` remain unshipped).
