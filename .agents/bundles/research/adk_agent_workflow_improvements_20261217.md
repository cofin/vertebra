---
type: Research
title: "ADK 2.x Capabilities, Decisions API, and Vertebra Agent Architecture"
description: "Audit of Google ADK through v2.17.0 (December 2026), Gemini and OpenAI Decisions APIs, graph and dynamic workflows, and recommended upgrades for Vertebra and litestar-mcp."
status: stable
tags:
  - research
  - agent
  - adk
  - workflow
  - decisions
  - mcp
  - a2a
  - live
sources:
  - id: vtb-workflow
    resource: repo:src/py/vertebra/agent/workflow.py::WorkflowEngine
    title: "Vertebra DAG workflow engine and durable plan runner"
  - id: vtb-planning
    resource: repo:src/py/vertebra/agent/planning.py::WorkflowPlanner
    title: "Vertebra PlanTree and WorkflowPlanner"
  - id: vtb-agents
    resource: repo:src/py/vertebra/agent/agents.py::AgentGroup
    title: "Vertebra Agent, AgentMessage, and AgentGroup definitions"
  - id: vtb-runtime
    resource: repo:src/py/vertebra/agent/runtime.py::AgentRuntime
    title: "Vertebra AgentRuntime turn loop and retry policy"
  - id: vtb-google
    resource: repo:src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider
    title: "Vertebra Google GenAI GenerateContent and Interactions provider"
  - id: vtb-gemini-rs
    resource: repo:src/rs/vertebra-core/src/outbound/provider/gemini.rs
    title: "Rust Gemini SSE wire decoders"
  - id: vtb-live
    resource: repo:src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge
    title: "Vertebra Gemini Live ASGI WebSocket bridge"
  - id: vtb-bridges-mcp
    resource: repo:src/py/vertebra/agent/bridges/mcp.py::agent_to_mcp
    title: "Vertebra MCP and A2A tool bridges"
  - id: vtb-a2a-config
    resource: repo:src/py/vertebra/agent/a2a/config.py::A2AConfig
    title: "Vertebra A2A 1.0 service configuration"
  - id: vtb-sessions
    resource: repo:src/py/vertebra/agent/sessions.py::AgentSessionStore
    title: "Vertebra owner-scoped session stores"
  - id: vtb-confirmation
    resource: repo:src/py/vertebra/agent/confirmation.py::ConfirmationGate
    title: "Vertebra tool confirmation ticket store"
  - id: vtb-plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: "Vertebra AgentPlugin host and native mounting"
  - id: vtb-litestar-agent
    resource: repo:src/py/vertebra/extensions/litestar/agent.py::on_litestar_app_init
    title: "Vertebra Litestar host adapter for AgentPlugin"
  - id: vtb-litestar-mcp
    resource: repo:src/py/vertebra/extensions/litestar/mcp/plugin.py::create_mcp_plugin
    title: "Vertebra LitestarMCP plugin factory"
  - id: vtb-limits
    resource: repo:.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md
    title: "Vertebra agent providers, A2UI, and workflow limitations"
  - id: adk-changelog
    resource: https://github.com/google/adk-python/blob/main/CHANGELOG.md
    title: "Google ADK Python releases through v2.17.0 (2026-12-15)"
  - id: adk-decisions-guide
    resource: https://github.com/google/adk-python/blob/main/docs/guides/labs/classifiers/gemini_decisions_classifier/index.md
    title: "ADK GeminiDecisionsClassifier and Vertex AI Decisions API guide"
  - id: adk-classifier-node
    resource: https://github.com/google/adk-python/blob/main/docs/guides/labs/classifiers/classifier_node/index.md
    title: "ADK ClassifierNode multi-question routing guide"
  - id: adk-openai-decisions
    resource: https://github.com/google/adk-python/blob/main/docs/guides/integrations/openai/openai_decisions_classifier/index.md
    title: "ADK OpenAIDecisionsClassifier guide"
  - id: adk-live-context
    resource: https://github.com/google/adk-python/blob/main/docs/guides/live/context_updates/index.md
    title: "ADK live context updates guide"
  - id: adk-to-mcp
    resource: https://github.com/google/adk-python/blob/main/docs/guides/tools/mcp_tool/agent_to_mcp/index.md
    title: "ADK to_mcp_server agent and App export guide"
  - id: adk-file-uri-policy
    resource: https://github.com/google/adk-python/blob/main/docs/guides/a2a/converters/file_uri_policy/index.md
    title: "ADK A2A FileUriPolicy guide"
---

# ADK 2.x Capabilities, Decisions API, and Vertebra Agent Architecture

<!-- truth: start -->
- Google ADK `v2.17.0` (2026-12-15) centers on a graph `Workflow` runtime with dynamic `ctx.run_node()` scheduling and `ClassifierNode` routing [^adk-changelog] [^adk-classifier-node]. It also adds Gemini and OpenAI Decisions API classifiers, live context updates on Gemini Live, full `App` export in `to_mcp_server`, and fail-closed A2A `FileUriPolicy` [^adk-decisions-guide] [^adk-live-context] [^adk-to-mcp] [^adk-file-uri-policy].
- The Gemini Decisions API evaluates 1 to 1,000 typed questions (`choice`, `noul` binary, `score`) over one shared multimodal input up to 262,144 tokens [^adk-decisions-guide]. It emits no output tokens, costs `$0.10` per million input tokens, and returns calibrated probabilities, confidence scores, and refusals [^adk-decisions-guide].
- Vertebra already owns native Rust HTTP streaming, `AsyncGcpTokenCache`, `HubStreamBroker`, `vertebra.storage` presigned URLs, MCP 2026-07-28, A2A 1.0, ACP v1, A2UI v1.0, and `GeminiLiveBridge` [^vtb-live] [^vtb-limits]. Its workflow engine still runs static Kahn barriers without routed edges, cycles, dynamic node scheduling, per-node retries, or classifier routing [^vtb-workflow] [^vtb-limits].
- Vertebra's `AgentRuntime` lacks composable lifecycle hooks for model fallback, reflect-and-retry, HMAC tool-call integrity, context pruning, and classifier-based tool checks [^vtb-runtime] [^vtb-confirmation]. `AgentGroup` supports only chat transfers without `task` or `single_turn` delegation, and `AgentSessionStore` lacks write-behind batching and distributed locks [^vtb-agents] [^vtb-sessions] [^vtb-limits].
<!-- truth: end -->

## Question and Scope

This brief audits Google ADK releases through December 16, 2026 (`google-adk` v2.14.0 through v2.17.0, plus ADK Java 2.0). It maps those features onto Vertebra's `msgspec` and Rust agent harness, and defines a shared contract with `litestar-mcp`.

## Verified Findings: ADK 2.14 to 2.17 Landscape

| Area | Latest ADK Capability | Primary Source |
| :--- | :--- | :--- |
| Decisions API & classifiers | `GeminiDecisionsClassifier` (`gemini-decision-2`, Developer `POST /v1beta/decisions` and Vertex AI `POST /v1beta1/projects/{p}/locations/{loc}/decisions` for `global`, `us`, `eu`), `OpenAIDecisionsClassifier` (`gpt-6-luna`, `POST /v1/decisions`), `TypesafeClassifier` (`jev-latest`), and `ClassifierNode` with multi-question batching, dynamic `questions(ctx)`, `route_fn`, and build-time edge checks | [^adk-changelog] [^adk-decisions-guide] [^adk-classifier-node] [^adk-openai-decisions] |
| Graph & dynamic workflows | Event-driven `Workflow` graph with routed edges, `DEFAULT_ROUTE`, controlled cycles, `JoinNode` fan-in, `parallel_worker=True` with `max_parallel_workers`, imperative `ctx.run_node()` (`rerun_on_resume=True`, `run_id`, `use_as_output`, `use_sub_branch`), per-node `RetryConfig` retrying in place without cancelling siblings, `RequestInput` HITL pauses, and coalesced tick checkpoints | [^adk-changelog] |
| Multi-agent delegation | `Agent.mode` (`chat`, `task`, `single_turn`) with `input_schema`, `output_schema`, and synthesized `finish_task` tool; `Workflow` and `@node` callables passed directly in `tools=` with `skip_summarization=True` | [^adk-changelog] |
| Runtime plugins & safety | `FallbackModel` failover (including HTTP 529), `ReflectAndRetryToolPlugin` / `ReflectAndRetryModelPlugin`, `ToolCallIntegrityPlugin` (HMAC-SHA256 on stored tool calls), `ContextFilterPlugin` (pair-safe pruning) + `DYNAMIC_INSTRUCTION_ROUTING` for prompt cache reuse, `ModelConsultTool` (executor-to-advisor escalation), `ModelArmorPlugin` (output buffering on SSE), and `GroundingPlugin` | [^adk-changelog] |
| Sessions, artifacts & sandboxes | `BufferedSessionService` write-behind batching (`append_events`), `FsspecArtifactService` (`get_signed_url`, `get_authenticated_url`), `BaseEnvironment` with `EnvironmentScope` (`SHARED`, `USER`, `SESSION`), `read_file_stream`, workspace path checks, `release()`, and `Daytona`/`E2B`/`OpenSandbox`/`k8s-agent-sandbox` backends | [^adk-changelog] |
| Protocol & live adapters | `RunConfig.enable_live_context_updates` + background tool execution on Gemini 3+/4 Live, `to_mcp_server(app)` single-tool export with progress notifications and multimodal content, `McpToolset` `include_output_schema` (16,384-char cap) + explicit prompt arguments, A2A `FileUriPolicy` (fail-closed `PLACEHOLDER` default), `InteractionsApiTransport`, `ServiceTier` (`standard`, `flex`, `priority`, `deferred`), and channel runners (`SlackRunner`, `TeamsRunner`, `LiveKitRunner`) | [^adk-changelog] [^adk-live-context] [^adk-to-mcp] [^adk-file-uri-policy] |

## Gap Analysis Against Vertebra

| Subsystem | Current State in Vertebra | Key Gaps to Close |
| :--- | :--- | :--- |
| Workflow engine (`src/py/vertebra/agent/workflow.py`) [^vtb-workflow] | Static Kahn barriers (`topological_waves()`) for `Workflow`; durable `WorkflowPlan` on `SQLiteWorkflowCheckpointStore`; `WorkflowLiveState` HLC sync | No routed edges, controlled cycles, `JoinNode`, `parallel_worker` map, `ctx.run_node()` dynamic scheduling, `ClassifierNode`, per-node retries, `RequestInput` HITL, or `cancel_plan`; `run()`/`resume_run()` ignore `max_concurrent_steps` and engine timeouts; single-host SQLite store only [^vtb-limits] |
| Multi-agent & planning (`agents.py`, `planning.py`) [^vtb-agents] [^vtb-planning] | `Agent`, `AgentGroup` with `transfer_to_agent`, `PlanTree`, `WorkflowPlanner` parsing raw JSON text | No `mode="task"` / `mode="single_turn"` schema delegation or `finish_task`; `Workflow` cannot be passed as an `Agent` tool; `AgentMessage.content` is text-only; `WorkflowPlanner` lacks structured output schemas [^vtb-limits] |
| Model providers & Decisions (`providers/google.py`, `gemini.rs`) [^vtb-google] [^vtb-gemini-rs] | Native Rust `provider_stream` across Gemini (GenerateContent + Interactions), Anthropic, OpenAI/Azure Responses, OpenAI-compatible/OpenRouter, Bedrock, Ollama | No Decisions API clients (`GeminiDecisionsClassifier`, `OpenAIDecisionsClassifier`, `TypesafeDecisionsClassifier`); no `ServiceTier` (`flex`, `priority`, `deferred`); no structured output schemas or prompt cache controls; HTTP 529 not retried; providers not auto-closed by `AgentPlugin` [^vtb-limits] |
| Runtime hooks & sessions (`runtime.py`, `sessions.py`, `confirmation.py`) [^vtb-runtime] [^vtb-sessions] [^vtb-confirmation] | Single `compaction_hook`, `RetryPolicy`, `TurnBudget`, process-local `ConfirmationGate`, five `AgentSessionStore` backends with process-local locks | No composable hook pipeline (`FallbackModelProvider`, `ReflectAndRetry`, HMAC `ToolCallIntegrity`, pair-safe `ContextFilter`, `DYNAMIC_INSTRUCTION_ROUTING`, `ClassifierToolGate`, `ModelConsultTool`); no `BufferedSessionStore`; `ConfirmationGate` is process-local [^vtb-limits] |
| Gemini Live (`live/gemini.py`) [^vtb-live] | ASGI WebSocket relay keeping keys/ADC server-side and dispatching `toolCall` with `ConfirmationGate` | Sends `setup` once on connect with no mid-session `send_context_update`; tool calls execute inline rather than in background tasks; lacks `sessionResumptionUpdate` and `goAway` handling |
| MCP & A2A bridges (`bridges/mcp.py`, `a2a/config.py`) [^vtb-bridges-mcp] [^vtb-a2a-config] | `agent_to_mcp` projects an agent's internal tools and skills into `MCPCore`; `A2AService` serves A2A 1.0 JSON-RPC, HTTP+JSON, and gRPC | No single-tool `agent_to_mcp(..., mode="tool")` / `workflow_to_mcp` export with progress notifications; no `FileUriPolicy` fail-closed default on A2A ingress/egress; `MCPClient` lacks `include_output_schema` / 16,384-char cap and dropped-session single retry; no `InteractionsApiTransport` |

## Recommended Architecture and Priority Plan

### Priority 1: Core Runtime and Workflow Upgrades

1. **Decisions API & `Classifier` package (`vertebra.agent.classifiers`)**:
   - Define `msgspec.Struct` types `Choice`, `Binary`, `Score`, `ChoiceAnswer`, `BinaryAnswer`, `ScoreAnswer`, `RefusalAnswer`, `ClassifierResponse`, and a `Classifier` protocol (`classify(*, input, questions) -> ClassifierResponse`).
   - Ship `GeminiDecisionsClassifier` (`gemini-decision-2`, Developer `v1beta/decisions` and Vertex AI `v1beta1/projects/{project}/locations/{location}/decisions` on `global`, `us`, `eu`, plus optional `X-Vertex-AI-LLM-Shared-Request-Type: priority`), `OpenAIDecisionsClassifier` (`gpt-6-luna`, `/v1/decisions`), `TypesafeDecisionsClassifier` (`jev-latest`, `/v1/systemone`), and `LlmClassifier` fallback on Vertebra's native `AsyncHttpClient` and `AsyncGcpTokenCache` with `follow_redirects=False` and host checks for ambient ADC.
   - Add `ClassifierToolGate` to dynamically decide `allow`, `confirm`, or `block` on `{tool, args}`, failing closed on `RefusalAnswer`.

2. **Unified Graph + Dynamic Workflow Engine (`vertebra.agent.workflow`)**:
   - Replace rigid barrier execution in `WorkflowEngine` with an event-driven graph scheduler supporting routed edges (`str | int | bool | Sequence`), `DEFAULT_ROUTE = "__DEFAULT__"`, validated bounded cycles with a visit cap, `JoinNode` fan-in (clearing loop arrivals per iteration), `ClassifierNode`, `ToolNode`, nested workflows, and `parallel_worker=True` (`max_parallel_workers`).
   - Add imperative `await ctx.run_node(target, node_input=..., run_id=..., use_as_output=..., use_sub_branch=...)` with `rerun_on_resume=True` replay semantics and structured `RequestInput(interrupt_id, message, payload, response_schema)` HITL pauses with `engine.resume(run_id, interrupt_id, response)`.
   - Add per-node `RetryConfig` (`should_retry`, `get_retry_delay`) retrying failed nodes in place without cancelling running siblings, enforce `max_concurrent_steps` and `run_timeout_seconds`, add `"paused"` and `"cancelled"` (`cancel_plan`) run statuses, coalesce status checkpoints per tick, and back `WorkflowCheckpointStore` plus `ConfirmationGate` with shared SQL/cache stores (`vertebra.cache` / native drivers).

3. **Structured Multi-Agent Delegation & Runtime Hook Pipeline**:
   - Extend `Agent` with `mode: Literal["chat", "task", "single_turn"] = "chat"`, `input_schema`, `output_schema`, and `Agent.as_tool()`; synthesize typed sub-agent delegation tools and `finish_task` in `AgentGroup`; accept `Workflow` and `@node` objects in `Agent.tools` with `skip_summarization=True`.
   - Add composable `RuntimeHook` callbacks (`before_run`, `after_run`, `on_run_error`, `before_model`, `after_model`, `on_model_error`, `before_tool`, `after_tool`, `on_tool_error`, `on_event`) on `AgentRuntime`. Ship `FallbackModelProvider` (HTTP `{429, 500, 502, 503, 504, 529}`, excluding `408`, before the first yielded delta), `ReflectAndRetryHook`, `ToolCallIntegrityHook` (HMAC-SHA256), `ContextFilterHook`, `CompactionHook`, `OutputScreeningHook`, `ClassifierToolGate`, and `ModelConsultTool`.
   - Seal dangling `ToolCall` entries with synthetic cancelled `ToolResult` records whenever a turn is cancelled.
   - Add `BufferedSessionStore` (write-behind batched flush with `flush()`), optional scoped state (`app:`, `user:`, `temp:`), `rewind`, and optimistic revision checks on `AgentSessionStore`.

### Priority 2: Protocol, Live, and Provider Parity

1. **Gemini Live Context Updates & Background Tools**: Add `enable_live_context_updates=True` (`send_context_update` on state change or turn end), background `toolCall` dispatch so audio and barge-ins stay unblocked, and `sessionResumptionUpdate` / `goAway` handling in `GeminiLiveBridge`.
2. **A2A `FileUriPolicy` & `InteractionsApiTransport`**: Add fail-closed `FileUriPolicy` (`PLACEHOLDER` default, `allow_prefixes(...)`, `DROP`, `REJECT`) to `A2AConfig` and outbound A2A tools, plus an optional `InteractionsApiTransport` adapter mapping A2A 1.0 onto Gemini Interactions API.
3. **Single-Tool `agent_to_mcp` & `MCPClient` Tightening**: Add `mode: Literal["catalog", "tool"] = "catalog"` to `agent_to_mcp` (plus `workflow_to_mcp`) to expose a full `Agent`, `AgentGroup`, or `Workflow` as one MCP tool with `notifications/progress` and multimodal content blocks while keeping `"catalog"` as the default; add `include_output_schema` / 16,384-char schema capping and dropped-session retry to `MCPClient` / `mcp_to_tools`.
4. **Provider Completeness**: Add `ServiceTier` (`standard`, `flex`, `priority`, `deferred`, with 5s to 30s backoff polling for deferred Interactions calls), `ModelCapabilities` self-reporting, `GenerationOptions` (`output_schema`, `service_tier`, `temperature`, `max_tokens`, prompt caching) on `TurnRequest`, HTTP 529 retries, multimodal `AgentMessage` parts, and automatic `provider.aclose()` on shutdown.

### Priority 3: Optional Ecosystem Adapters (Extras Only)

- **Artifact Service over `vertebra.storage`**: Wrap native `AsyncObjectStore` (`s3://`, `gs://`, `az://`, `r2://`, `oci://`, `file://`) as `AgentArtifactService` with versioning and `get_signed_url` without adding `fsspec`/`gcsfs`.
- **Execution Environments (`AgentEnvironment`)**: `LocalEnvironment` plus optional extras for `E2B`, `Daytona`, `OpenSandbox`, and `k8s-agent-sandbox` with `EnvironmentScope` (`SHARED`, `USER`, `SESSION`), streaming reads, workspace path checks, and `release()`.
- **Channel & Voice Runners (optional extras)**: Thin `SlackRunner`, `TeamsRunner`, and `LiveKitRunner` adapters over `AgentRuntime` and `GeminiLiveBridge`.
- **Enterprise Google Cloud Hooks (optional `[gcp]` extra)**: `ModelArmorHook` (SSE output buffering), `GroundingHook` (Discovery Engine `CheckGrounding`), `GcpAgentIdentityAuthProvider`, and `BigQueryAgentAnalytics` exporter.
- **Evaluation Helpers (optional `[eval]` extra)**: Multi-run `pass@k` / `pass^k`, `ToolArgsMatcher`, and threshold tuning for `ClassifierNode`.
- **Defer or Omit**: Legacy `SequentialAgent` / `ParallelAgent` / `LoopAgent` shells (superseded by `Workflow`), visual drag-and-drop builders (removed in ADK 2.15), and Pydantic or heavy GAPIC dependencies.

## Shared Coordination Contract with `litestar-mcp`

Both `vertebra.agent` and `litestar_mcp.agent` converged on shared public names, `msgspec.Struct` shapes, and Litestar host-adapter seams while keeping internals optimized for each runtime (Rust HTTP/SHM/SSE/storage in Vertebra vs pure-Python `httpx2` and `litestar-queues` in `litestar-mcp`) [^vtb-litestar-agent] [^vtb-litestar-mcp]:

- **Decisions & Classifiers**: Identical `Choice`, `Binary`, `Score`, `ChoiceAnswer`, `BinaryAnswer`, `ScoreAnswer`, `RefusalAnswer`, `ClassifierResponse`, and `Classifier.classify(*, input, questions)` across `GeminiDecisionsClassifier` (including optional `X-Vertex-AI-LLM-Shared-Request-Type: priority`), `OpenAIDecisionsClassifier`, `TypesafeDecisionsClassifier`, and `LlmClassifier`.
- **Workflow Primitives**: Identical `ClassifierNode`, `JoinNode`, `ToolNode`, `DEFAULT_ROUTE = "__DEFAULT__"`, `RetryConfig`, `RequestInput`, `parallel_worker`, `ctx.run_node()`, `engine.resume(run_id, interrupt_id, response)`, and `RunStatus = Literal["running", "paused", "completed", "failed", "cancelled"]`. Vertebra backs checkpoints with native SQL/cache/LiveState; `litestar-mcp` bridges distributed runs to `litestar-queues` (`DurableWorkflowEngine` / `WorkflowStore` with interrupt and attempt-scoped retry keys).
- **Agent Delegation & Runtime Hooks**: Identical `Agent.mode` (`chat`, `task`, `single_turn`), `input_schema`, `output_schema`, `Agent.as_tool()`, `finish_task`, and 10 `RuntimeHook` callbacks (`before_run`, `after_run`, `on_run_error`, `before_model`, `after_model`, `on_model_error`, `before_tool`, `after_tool`, `on_tool_error`, `on_event`) supporting `FallbackModelProvider`, `ReflectAndRetryHook`, `ToolCallIntegrityHook`, `ContextFilterHook`, `CompactionHook`, `OutputScreeningHook`, `ClassifierToolGate`, and `ModelConsultTool`, plus synthetic cancelled `ToolResult` sealing on turn cancellation.
- **Protocol, Session & Litestar Extension Seams**: Identical `FileUriPolicy` (`PLACEHOLDER`, `DROP`, `REJECT`, `allow_prefixes`, `allow_all`), `agent_to_mcp(..., mode="catalog" | "tool")` (`"catalog"` default), `workflow_to_mcp`, `MCPClient` 16,384-char output-schema cap, `ServiceTier` (including deferred 5s to 30s polling), `ModelCapabilities`, `TurnRequest.generation_options` / `service_tier`, additive `AgentStreamFrame` workflow/interrupt events, and `BufferedSessionStore` (scoped state `app:`/`user:`/`temp:`, optimistic revision check, `rewind`, `flush()`). `vertebra.extensions.litestar` stays duck-typed and version-checked against `litestar-mcp`.

## Skipped Subtrees and Open Risks

- Skipped `src/ts/vertebra-client/` implementation internals beyond file inventory; TypeScript SDK updates for `RequestInput` HITL frames, `WorkflowLiveState` route/error fields, and live context updates should be scoped during spec planning.
- Gemini Decisions API on Vertex AI and OpenAI Decisions API (`gpt-6-luna`) are preview endpoints whose field limits can evolve; keep request-limit validation server-driven where possible and validate against live endpoints before release.
- `BufferedSessionStore` trades strict per-event durability for lower turn latency; default `max_attempts=1` and require explicit flush before terminal turn responses or shutdown.

[^vtb-workflow]: `src/py/vertebra/agent/workflow.py::WorkflowEngine`
[^vtb-planning]: `src/py/vertebra/agent/planning.py::WorkflowPlanner`
[^vtb-agents]: `src/py/vertebra/agent/agents.py::AgentGroup`
[^vtb-runtime]: `src/py/vertebra/agent/runtime.py::AgentRuntime`
[^vtb-google]: `src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider`
[^vtb-gemini-rs]: `src/rs/vertebra-core/src/outbound/provider/gemini.rs`
[^vtb-live]: `src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge`
[^vtb-bridges-mcp]: `src/py/vertebra/agent/bridges/mcp.py::agent_to_mcp`
[^vtb-a2a-config]: `src/py/vertebra/agent/a2a/config.py::A2AConfig`
[^vtb-sessions]: `src/py/vertebra/agent/sessions.py::AgentSessionStore`
[^vtb-confirmation]: `src/py/vertebra/agent/confirmation.py::ConfirmationGate`
[^vtb-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin`
[^vtb-litestar-agent]: `src/py/vertebra/extensions/litestar/agent.py::on_litestar_app_init`
[^vtb-litestar-mcp]: `src/py/vertebra/extensions/litestar/mcp/plugin.py::create_mcp_plugin`
[^vtb-limits]: `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md`
[^adk-changelog]: `https://github.com/google/adk-python/blob/main/CHANGELOG.md`
[^adk-decisions-guide]: `https://github.com/google/adk-python/blob/main/docs/guides/labs/classifiers/gemini_decisions_classifier/index.md`
[^adk-classifier-node]: `https://github.com/google/adk-python/blob/main/docs/guides/labs/classifiers/classifier_node/index.md`
[^adk-openai-decisions]: `https://github.com/google/adk-python/blob/main/docs/guides/integrations/openai/openai_decisions_classifier/index.md`
[^adk-live-context]: `https://github.com/google/adk-python/blob/main/docs/guides/live/context_updates/index.md`
[^adk-to-mcp]: `https://github.com/google/adk-python/blob/main/docs/guides/tools/mcp_tool/agent_to_mcp/index.md`
[^adk-file-uri-policy]: `https://github.com/google/adk-python/blob/main/docs/guides/a2a/converters/file_uri_policy/index.md`
