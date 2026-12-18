# A2A Protocol & Bridges

The optional `vertebra-core[a2a]` extra publishes the A2A 1.0.1 wire contract. Native HTTP streaming, the gRPC binding,
and the internal task service share caller identity and task outcomes. Use `A2ABindingsConfig` to configure interfaces
and discovery signing. See [A2A, WebMCP & Workflows](../../usage/a2a-and-workflows.md) for walkthroughs.

## A2A Service & Task Store

::: vertebra.agent.a2a.routes.A2AHttpHandler
    options:
      heading_level: 4

::: vertebra.agent.a2a.models.AgentCard
    options:
      heading_level: 4
      members: false

::: vertebra.agent.a2a.config.A2AConfig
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

::: vertebra.agent.a2a.policy.FileUriPolicy
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.a2a.interactions.InteractionsAPITransport
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.a2a.push.PushNotificationDispatcher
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

## Protocol Bridges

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

::: vertebra.agent.bridges.a2a.a2a_to_tools
    options:
      heading_level: 4

::: vertebra.agent.bridges.mcp.workflow_to_mcp
    options:
      heading_level: 4
