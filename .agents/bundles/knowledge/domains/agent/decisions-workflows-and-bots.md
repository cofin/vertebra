---
type: Concept
title: "Decisions API, Dynamic Workflows, Runtime Hooks & Native Chat Bots"
description: "Native Decisions API classifiers, clean-break edges-first WorkflowEngine, RuntimeHook pipelines, BufferedSessionStore, AsyncObjectStore artifacts, LocalEnvironment, Google Cloud hooks, evaluation helpers, and Slack, Discord, and Google Chat bot adapters."
status: stable
tags:
  - agent
  - decisions
  - workflow
  - hooks
  - artifacts
  - bots
  - eval
  - cli
generated:
  by: agent:bb-executor
  at: "2026-12-18T04:20:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-executor
    at: "2026-12-18T04:20:00Z"
    commit: 59bad1dcc
sources:
  - id: classifiers-init
    resource: repo:python/vertebra/agent/classifiers/__init__.py
    title: "Native Decisions API and model-backed classifier exports"
  - id: classifiers-types
    resource: repo:python/vertebra/agent/classifiers/types.py::Classifier
    title: "Typed Question, Answer, ClassifierInput, and Classifier protocol contracts"
  - id: classifiers-gemini
    resource: repo:python/vertebra/agent/classifiers/gemini.py::GeminiDecisionsClassifier
    title: "Gemini Developer and Vertex AI Decisions classifier"
  - id: classifiers-openai
    resource: repo:python/vertebra/agent/classifiers/openai.py::OpenAIDecisionsClassifier
    title: "OpenAI /decisions classifier"
  - id: classifiers-typesafe
    resource: repo:python/vertebra/agent/classifiers/typesafe.py::TypesafeDecisionsClassifier
    title: "Typesafe System One classifier"
  - id: classifiers-llm
    resource: repo:python/vertebra/agent/classifiers/llm.py::LLMClassifier
    title: "ModelProvider-backed fallback classifier"
  - id: classifiers-gate
    resource: repo:python/vertebra/agent/classifiers/gate.py::ClassifierToolGate
    title: "Fail-closed tool authorization gate backed by any Classifier"
  - id: workflow-graph
    resource: repo:python/vertebra/agent/workflow/graph.py::Workflow
    title: "Edges-first Workflow, Edge, RequestInput, and WorkflowCheckpoint contracts"
  - id: workflow-nodes
    resource: repo:python/vertebra/agent/workflow/nodes.py::ClassifierNode
    title: "FunctionNode, @node, ClassifierNode, JoinNode, and ToolNode primitives"
  - id: workflow-engine
    resource: repo:python/vertebra/agent/workflow/engine.py::WorkflowEngine
    title: "Event-driven WorkflowEngine with durable checkpoints and interrupt resume"
  - id: workflow-store
    resource: repo:python/vertebra/agent/workflow_store.py::CacheWorkflowCheckpointStore
    title: "Multi-host CacheWorkflowCheckpointStore and SQLiteWorkflowCheckpointStore"
  - id: confirmation-store
    resource: repo:python/vertebra/agent/confirmation.py::CacheConfirmationStore
    title: "Cache-backed ConfirmationTicketStore, SyncConfirmationGate, and AsyncConfirmationGate helpers"
  - id: agent-delegation
    resource: repo:python/vertebra/agent/agents.py::Agent
    title: "Agent execution modes, schema contracts, Agent.as_tool, and multimodal AgentMessage"
  - id: runtime-hooks
    resource: repo:python/vertebra/agent/hooks.py::RuntimeHook
    title: "Ten-callback RuntimeHook protocol and built-in safety hooks"
  - id: fallback-provider
    resource: repo:python/vertebra/agent/providers/fallback.py::FallbackModelProvider
    title: "Pre-output failover ModelProvider wrapper"
  - id: buffered-sessions
    resource: repo:python/vertebra/agent/sessions/buffered.py::BufferedSessionStore
    title: "Write-behind BufferedSessionStore, scoped prefixes, and session rewind"
  - id: agent-artifacts
    resource: repo:python/vertebra/agent/artifacts.py::AgentArtifactService
    title: "Versioned AsyncObjectStore artifact service with presigned URLs"
  - id: agent-environments
    resource: repo:python/vertebra/agent/environments.py::LocalEnvironment
    title: "Workspace-contained AgentEnvironment and LocalEnvironment"
  - id: gcp-hooks
    resource: repo:python/vertebra/agent/gcp/hooks.py::ModelArmorHook
    title: "ModelArmorHook and GroundingHook over native AsyncHttpClient"
  - id: gcp-auth
    resource: repo:python/vertebra/agent/gcp/auth.py::GCPAgentIdentityAuthProvider
    title: "Google Cloud agent identity auth provider"
  - id: gcp-bigquery
    resource: repo:python/vertebra/agent/gcp/bigquery.py::BigQueryAgentAnalytics
    title: "BigQueryAgentAnalytics runtime hook"
  - id: agent-eval
    resource: repo:python/vertebra/agent/eval.py::evaluate_pass_at_k
    title: "Evaluation helpers for pass@k, pass^k, ToolArgsMatcher, and threshold tuning"
  - id: bots-router
    resource: repo:python/vertebra/agent/bots/router.py::BotRouter
    title: "Owner- and thread-scoped chat bot router with HITL workflow resume"
  - id: bots-slack
    resource: repo:python/vertebra/agent/bots/slack.py::SlackBotAdapter
    title: "Slack webhook, Block Kit, and Socket Mode adapter"
  - id: bots-discord
    resource: repo:python/vertebra/agent/bots/discord.py::DiscordBotAdapter
    title: "Discord Ed25519 interaction, modal, and Gateway adapter"
  - id: bots-gchat
    resource: repo:python/vertebra/agent/bots/gchat.py::GoogleChatBotAdapter
    title: "Google Chat JWKS bearer, Card v2, and ADC adapter"
  - id: cli-bot
    resource: repo:python/vertebra/cli/ai/inspect.py
    title: "vtb ai inspect, vtb doctor --app, vtb dev, and vtb run --bots-only CLI commands"
---

# Decisions API, Dynamic Workflows, Runtime Hooks & Native Chat Bots

<!-- truth: start -->
- `vertebra.agent.classifiers` implements typed `Choice`, `Binary`, and `Score` classification over native `AsyncHttpClient` and `AsyncGcpTokenCache` via `GeminiDecisionsClassifier`, `OpenAIDecisionsClassifier`, `TypesafeDecisionsClassifier`, and `LLMClassifier`, plus fail-closed `ClassifierToolGate` (`"allow"`, `"confirm"`, or `"block"`) [^classifiers-init] [^classifiers-types] [^classifiers-gate].
- `Workflow` (`vertebra.agent.workflow`) uses an edges-first `Workflow(edges=[...])` graph model with `@node`, `ClassifierNode`, `JoinNode`, `ToolNode`, `DEFAULT_ROUTE = "__DEFAULT__"`, bounded routed cycles, per-node `RetryConfig`, nested workflows, `parallel_worker=True`, dynamic `await ctx.run_node(...)`, and `RequestInput` pauses resumed via `WorkflowEngine.resume` [^workflow-graph] [^workflow-nodes] [^workflow-engine].
- Multi-host workflow and approval state uses `CacheWorkflowCheckpointStore` (atomic `claim_revision` leases from `vertebra.cache.lease` over `AsyncCacheStore` or `SyncCacheStore`) alongside `CacheConfirmationStore` (`SyncCacheStore.add` single-use ticket claims), `SyncConfirmationGate`, and `AsyncConfirmationGate` (`approve`/`reject`) [^workflow-store] [^confirmation-store].
- `Agent` adds `mode` (`"chat"`, `"task"`, `"single_turn"`), `input_schema`/`output_schema`, `Agent.as_tool()`, automatic `finish_task` in `AgentGroup`, direct `Workflow`/`Node` tool coercion with `skip_summarization=True`, and multimodal `AgentMessage` parts (`TextPart`, `BinaryPart`, `FileUriPart`) [^agent-delegation].
- `AgentRuntime` composes ten-callback `RuntimeHook` pipelines (`BaseRuntimeHook`, `OutputScreeningHook`, `ReflectAndRetryHook`, `ToolCallIntegrityHook`, `ContextFilterHook`, `CompactionHook`, `ModelConsultTool`, `ClassifierToolGateHook`) and `FallbackModelProvider` (pre-delta failover on `{429, 500, 502, 503, 504, 529}`), while `BufferedSessionStore` batches write-behind saves, `app:`/`user:`/`temp:` scoped state, optimistic revisions, and `rewind()` [^runtime-hooks] [^fallback-provider] [^buffered-sessions].
- `AgentArtifactService` persists versioned artifacts on `AsyncObjectStore` with `get_signed_url`, `LocalEnvironment` confines file and subprocess work to a validated root, `vertebra.agent.gcp` provides `ModelArmorHook`, `GroundingHook`, `GCPAgentIdentityAuthProvider`, `GCPHookError`, and `BigQueryAgentAnalytics`, and `vertebra.agent.eval` computes `pass@k`, `pass^k`, `ToolArgsMatcher`, and threshold tuning [^agent-artifacts] [^agent-environments] [^gcp-hooks] [^gcp-auth] [^gcp-bigquery] [^agent-eval].
- `vertebra.agent.bots` ships `BotRouter`, `SlackBotAdapter`, `DiscordBotAdapter`, and `GoogleChatBotAdapter` mounted through `AgentPluginConfig(bots=...)` and managed via `vtb ai inspect --only bots`, `vtb doctor --app`, `vtb dev` (opt-out `--no-bots`), and `vtb run --bots-only` [^bots-router] [^bots-slack] [^bots-discord] [^bots-gchat] [^cli-bot].
<!-- truth: end -->

## 1. Decisions API & Fail-Closed Classifiers

`vertebra.agent.classifiers` defines immutable `msgspec.Struct` question and answer schemas (`Choice`, `Binary`, `Score`, `ChoiceAnswer`, `BinaryAnswer`, `ScoreAnswer`, `RefusalAnswer`, `ClassifierResponse`, `ClassifierInputPart`) and the runtime-checkable `Classifier` protocol [^classifiers-init] [^classifiers-types].

- **Backend adapters**: `GeminiDecisionsClassifier` targets the Gemini Developer API or Vertex AI (`location` in `global`, `us`, `eu`, restricting ambient credentials to `https://*.googleapis.com` with `follow_redirects=False`) [^classifiers-gemini]. `OpenAIDecisionsClassifier` posts to `/decisions` (up to 400 questions and 10 score levels) [^classifiers-openai]. `TypesafeDecisionsClassifier` targets Typesafe System One endpoints [^classifiers-typesafe]. `LLMClassifier` evaluates the same question contracts over any `ModelProvider.stream_chat` implementation [^classifiers-llm].
- **Fail-closed tool authorization**: `ClassifierToolGate` evaluates `{tool, args, context}` with a `Choice` question over `("allow", "confirm", "block")` and enforces `min_confidence` (default `0.7`), defaulting to `ToolGateDecision(action="block", refused=True)` on `RefusalAnswer`, upstream errors, or invalid outputs [^classifiers-gate]. `ClassifierToolGateHook` wires this check into `RuntimeHook.before_tool` [^runtime-hooks].

## 2. Clean-Break Graph & Dynamic Workflows

`vertebra.agent.workflow` replaces legacy `WorkflowStep` barriers with an edges-first `Workflow(name, edges, nodes=..., start=..., retry_config=..., max_concurrency=..., input_schema=..., max_node_visits=50)` definition [^workflow-graph].

- **Node primitives**: `@node` and `FunctionNode` wrap sync or async callables (`parallel_worker=True` for bounded parallel worker execution), `ClassifierNode` maps `ClassifierResponse` answers to `RouteResult` edge keys (falling back to `DEFAULT_ROUTE = "__DEFAULT__"` on refusal or below `threshold`), `JoinNode` reduces `"all"` or `"any"` upstream arrivals, `ToolNode` binds inputs into `Tool.invoke`, and nested `Workflow` instances satisfy the `Node` protocol [^workflow-graph] [^workflow-nodes].
- **Event-driven scheduling, dynamic execution, and HITL**: `WorkflowEngine` drives ready nodes concurrently as upstream edges settle, validates bounded routed cycles (`max_node_visits`), supports dynamic child execution via `await ctx.run_node(...)` with persisted `DynamicRunRecord` replay logs, enforces `RetryConfig` exponential backoff, pauses on `RequestInput` (`PendingInterrupt`), and resumes after schema validation via `WorkflowEngine.resume(run_id, interrupt_id, response)` [^workflow-graph] [^workflow-engine].
- **Multi-host checkpoints and approvals**: `CacheWorkflowCheckpointStore` coordinates `load` and `compare_and_swap` across distributed `memory://`, `redis://`, `valkey://`, and SQL cache schemes using `claim_revision` leases, alongside single-host `SQLiteWorkflowCheckpointStore` [^workflow-store]. `CacheConfirmationStore` persists `ConfirmationTicket` records and atomic `SyncCacheStore.add` single-use claims for `SyncConfirmationGate` and `AsyncConfirmationGate` (`approve`, `reject`) [^confirmation-store].

## 3. Structured Delegation, Hooks & Buffered Sessions

- **Agent modes and schemas**: `Agent` accepts `mode="chat" | "task" | "single_turn"`, optional `input_schema` and `output_schema` (`msgspec.Struct` or JSON Schema mapping), `Agent.as_tool()` for schema-validated parent delegation, automatic `finish_task` injection in `AgentGroup` task mode, direct `Workflow` and `Node` entries in `Agent.tools` (`skip_summarization=True`), and multimodal `AgentMessage.content` (`str | Sequence[ContentPart]`) [^agent-delegation].
- **Runtime hook pipeline and pre-delta failover**: `RuntimeHook` exposes `before_run`, `after_run`, `on_run_error`, `before_model`, `after_model`, `on_model_error`, `before_tool`, `after_tool`, `on_tool_error`, and `on_event` [^runtime-hooks]. Built-in hooks include `OutputScreeningHook`, `ReflectAndRetryHook`, `ToolCallIntegrityHook` (HMAC-SHA256 tool call signatures), `ContextFilterHook`, `CompactionHook`, `ModelConsultTool`, and `ClassifierToolGateHook` [^runtime-hooks]. `FallbackModelProvider` wraps an ordered sequence of providers and fails over on configurable status codes (`DEFAULT_FALLBACK_STATUS_CODES = {429, 500, 502, 503, 504, 529}`) strictly before the first non-marker delta is yielded [^fallback-provider].
- **Buffered and scoped sessions**: `BufferedSessionStore` wraps any `AgentSessionStore` with write-behind batching (`flush_threshold`, explicit `flush()`), `app:` / `user:` / `temp:` state partitioning (`ScopedSessionStore`), optimistic `expected_revision` checks (`SessionRevisionConflictError`), and `rewind()` [^buffered-sessions].

## 4. Artifacts, Environments, Google Cloud Hooks & Evaluation

- **Native artifacts (`AgentArtifactService`)**: Stores immutable `v<int>` revisions and `.meta.json` SHA-256 sidecars in `AsyncObjectStore` scoped by app, user (`user:` prefix), and session, with conditional slot reservation and `get_signed_url` over Google Cloud Storage, S3, or Azure signing configurations [^agent-artifacts].
- **Local workspace environments (`LocalEnvironment`)**: Implements `AgentEnvironment` (`EnvironmentScope.SHARED | USER | SESSION`) with path-traversal and symlink escape rejection, streaming `read_file_stream`, bounded pipe capture (`ExecResult`), explicit environment allowlisting on `asyncio.create_subprocess_exec`, and `release()` cleanup [^agent-environments].
- **Google Cloud hooks (`vertebra.agent.gcp`)**: `ModelArmorHook` screens prompts and responses via Google Cloud Model Armor (`https://modelarmor.*.rep.googleapis.com`), `GroundingHook` queries Vertex AI grounding checks, `GCPAgentIdentityAuthProvider` validates Google Cloud agent identity tokens, `GCPHookError` reports hook transport failures, and `BigQueryAgentAnalytics` streams buffered turn records to BigQuery Storage Write or insertAll endpoints [^gcp-hooks] [^gcp-auth] [^gcp-bigquery].
- **Evaluation helpers (`vertebra.agent.eval`)**: Provides unbiased `evaluate_pass_at_k`, `evaluate_pass_pow_k`, `ToolArgsMatcher` (`exact`, `subset`, `regex`, `in_order`), and `tune_classifier_threshold` across `f1`, `precision`, and `recall` [^agent-eval].

## 5. Native Chat Bots & CLI Lifecycle

`BotRouter` maps platform-qualified owner keys (`format_bot_owner_id`) and thread session IDs (`format_bot_session_id`) onto `AgentRuntime`, `AgentSessionStore`, `AsyncConfirmationGate`, and `WorkflowEngine.resume`, issuing compact `vtb:confirm:` and `vtb:workflow:` HITL action tokens (`build_request_input_response`) [^bots-router].

- **Platform adapters**: `SlackBotAdapter` verifies `X-Slack-Signature` HMAC-SHA256 headers within a 300-second window, renders Block Kit interactive payloads (`build_slack_blocks`), and runs local Socket Mode with `app_token` (`vertebra-core[acp]`) [^bots-slack]. `DiscordBotAdapter` verifies Ed25519 signatures (`vertebra-core[cryptography]`), renders components and modals (`build_discord_components`, `build_discord_modal`) with deferred `@original` PATCH follow-ups, and runs Gateway dev loops (`vertebra-core[acp]`) [^bots-discord]. `GoogleChatBotAdapter` verifies Google Chat bearer JWTs via `JWKSVerifier`, renders Card v2 HITL actions (`build_gchat_card_v2`), and posts outbound replies using `AsyncGcpTokenCache` [^bots-gchat].
- **CLI and plugin mounting**: `AgentPluginConfig` mounts configured `bots` routes and shares `bot_router` on native and Litestar host apps; `vtb ai inspect --only bots` inspects configured adapters, `vtb doctor --app` verifies credentials and runs zero-network webhook checks, `vtb dev` launches local Socket Mode and Gateway loops inside app lifespan (`VERTEBRA_BOT_LOOPS=1`, disabled with `--no-bots`), and `vtb run --bots-only` runs outbound loops without binding HTTP [^cli-bot].
