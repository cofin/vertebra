# Agent Runtime, MCP, A2A & Workflows

`vertebra.agent` provides the agent execution runtime, Model Context Protocol (MCP) and Agent-to-Agent (A2A) services, identity verification, protocol bridges, task planning trees, and DAG workflows. See the [Agent Protocols Usage Guide](../usage/agent-protocols.md) for walkthroughs.

| Section | Responsibility |
| --- | --- |
| **Agent Plugin & Harness Runtime** | Mount MCP, A2A, and chat routes on `App`, run bounded LLM tool-calling loops, and gate destructive tools behind single-use human approval. |
| **Model Context Protocol** | Negotiate stateless and session MCP protocol versions, stream SSE notifications, serve `SKILL.md` and UI resources, verify IAP JWTs, and track async tool tasks. |
| **Agent-to-Agent Protocol & Bridges** | Serve JWS-signed `/.well-known/agent-card.json` descriptors, stream A2A task updates, and bridge MCP tools with A2A agents. |
| **PlanTree, Workflows & Session Stores** | Break goals into dependency trees, run parallel DAG waves with checkpointing, and store multi-turn conversation state. |

## Agent Plugin & Harness Runtime

`AgentPlugin` mounts MCP, A2A, and SSE chat routes onto `App`. `AgentRuntime` coordinates multi-turn LLM generation, approval checks, and tool invocation. `AgentChatController` loads and saves the session history for each turn, so `AgentRuntime` takes no session store.

::: vertebra.agent.plugin.AgentPluginConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.plugin.AgentPlugin
    options:
      heading_level: 3

::: vertebra.agent.runtime.AgentRuntime
    options:
      heading_level: 3

::: vertebra.agent.planning.WorkflowPlanner
    options:
      heading_level: 3

::: vertebra.agent.workflow_store.SQLiteWorkflowCheckpointStore
    options:
      heading_level: 4

::: vertebra.agent.workflow_store.WorkflowCheckpointStore
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.workflow_store.StoredCheckpoint
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.runtime.ConfirmationGate
    options:
      heading_level: 4
      members:
        - request_confirmation
        - approve
        - reject
        - consume_call_approvals

::: vertebra.agent.core.schema.Tool
    options:
      heading_level: 4
      members:
        - invoke

## Model Providers

The runtime accepts any `ModelProvider` and selects a provider per agent when configured with `model_providers`. The
built-in adapters keep streaming and replay state scoped to the configured provider, model, and endpoint. Use
`replay_scope` to distinguish separate accounts or deployments that share an endpoint.

::: vertebra.agent.runtime.ModelProvider
    options:
      heading_level: 4

A provider that also implements `BatchedModelProvider` hands the runtime every delta ready at one wake. The runtime
drives `stream_chat_batches` in place of `stream_chat` for such a provider.

::: vertebra.agent.runtime.BatchedModelProvider
    options:
      heading_level: 4
      show_bases: false

See the [provider table](../usage/a2a-and-workflows.md#other-model-providers) for the available classes and optional extras.

## Provider Tools

`build_tools` adapts a `vertebra.typing.ToolProvider` into validated `Tool` objects. Adapters own their operations and policies, and constructing tools opens no database connection. Operations use named parameters; positional-only and variadic signatures are rejected.

```python
from vertebra.agent import ConfirmationGate, build_tools
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryToolProvider

gate = ConfirmationGate()
tools = build_tools(
    BigQueryToolProvider(
        config=BigQueryConfig(project_id="my-project"),
        maximum_bytes_billed=1_000_000,
    ),
    confirmation_gate=gate,
)
rows = await tools["bigquery_query"].invoke(
    {"sql": "SELECT @id AS id", "params": {"id": 1}}
)
```

Spanner's adapter exports `SpannerToolProvider` with optional read-only snapshot staleness. Each provider accepts a driver, config, or registry alias resolved at invocation. Mutations and ambiguous SQL, including `WITH`, require approval; retry with the approved `confirmation_token` input. Approval tickets bind to the operation, validated arguments (including defaults), and caller identity. BigQuery enforces the lowest of the provider, per-call, and configured billing caps even when the dry-run guard is disabled.

::: vertebra.agent.tools.build_tools
    options:
      heading_level: 4

## Model Context Protocol

See the [Model Context Protocol API Reference](mcp.md) for the service, clients, registry, and extension configuration.

## Agent-to-Agent Protocol & Bridges

The optional `vertebra-core[a2a]` extra publishes the A2A 1.0.1 wire contract. Native HTTP streaming, the gRPC binding,
and the internal task service share caller identity and task outcomes. Use `A2ABindingsConfig` to configure interfaces
and discovery signing.

::: vertebra.agent.a2a.routes.A2AHttpHandler
    options:
      heading_level: 4

::: vertebra.agent.a2a.models.AgentCard
    options:
      heading_level: 4
      members: false

::: vertebra.agent.a2a.service.A2AConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.a2a.service.A2AService
    options:
      heading_level: 3
      members:
        - handle_payload
        - handle_decoded
        - execute_task_flow
        - handle_message_send
        - handle_message_stream
        - stream_message

`A2ATaskStore` declares `atomic_operations`, `blocking_io`, and `settlement_notifications`. A store with
`blocking_io = True` is called from a worker thread; a store with `settlement_notifications = False` makes task
streams poll. `watch_settlement`, `add_eviction_listener`, and `task_page` are the hooks a replacement store
implements for event-driven streams, replay buffer cleanup, and indexed listing.

::: vertebra.agent.a2a.tasks.A2ATaskStore
    options:
      heading_level: 4
      members:
        - watch_settlement
        - add_eviction_listener
        - task_page
        - next_event_id

::: vertebra.agent.a2a.service.PushNotificationDispatcher
    options:
      heading_level: 4
      members:
        - enqueue
        - drain
        - aclose
        - dropped
        - dispatch

`encode_json_sorted` from `vertebra.utils.serializers` encodes mapping keys and struct fields in sorted order. The
A2A idempotency digest and `AgentCardSigner` use it.

`MCPToolBridge(card)` exposes the skills of a remote agent as `tools` and owns one native `AsyncHttpClient`, shared by
every event loop. Release the client with `async with` or `aclose`. `from_agent_card` and `a2a_card_to_mcp_tools`
return bare tools and require a caller-supplied `transport` or `client` (any `AsyncHttpRequester`).

```python
from vertebra.agent.bridges import MCPToolBridge

async with MCPToolBridge(card, prefix="inventory") as bridge:
    for tool in bridge.tools:
        registry.register_tool(tool)
    await serve()
```

::: vertebra.agent.bridges.MCPToolBridge
    options:
      heading_level: 4
      members:
        - aclose
        - from_a2a_service
        - from_agent_card

::: vertebra.agent.bridges.A2AAgentBridge
    options:
      heading_level: 4
      members:
        - from_mcp_service

## PlanTree, Workflows & Session Stores

::: vertebra.agent.planning.PlanTree
    options:
      heading_level: 4
      members:
        - add_node
        - add_step
        - ready_nodes
        - to_workflow

::: vertebra.agent.workflow.Workflow
    options:
      heading_level: 4
      members:
        - add
        - add_step
        - topological_waves

::: vertebra.agent.workflow.WorkflowEngine
    options:
      heading_level: 3
      members: false
      show_bases: false
      show_source: false

::: vertebra.agent.sessions.MemorySessionStore
    options:
      heading_level: 3
      members:
        - load
        - save
        - delete

::: vertebra.agent.sessions.SQLSpecSessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete

::: vertebra.agent.sessions.AlchemySessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete

::: vertebra.agent.sessions.ObjectStoreSessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete
