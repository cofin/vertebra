# A2A, WebMCP, Bridges & Agent Workflows

Vertebra supports peer-to-peer Agent-to-Agent (A2A 1.0) discovery and streaming tasks, browser-side WebMCP tools, bidirectional MCP/A2A bridges, and DAG agent workflows.

## Agent-to-Agent Protocol

Serve an A2A 1.0 discovery card at `/.well-known/agent-card.json` (with optional JWS signing) alongside JSON-RPC and SSE task endpoints.

When `supported_interfaces` is omitted, Vertebra adds a default JSON-RPC interface and resolves its public URL from incoming Forwarded, X-Forwarded-*, or Host headers and the configured path, or from an explicit `base_url`:

```python
from vertebra.agent.a2a import (
    A2AConfig,
    A2AService,
    AgentCapabilities,
    AgentCard,
    AgentSkill,
)

skill = AgentSkill(
    id="order-lookup",
    name="Order Lookup",
    description="Query order status.",
)
card = AgentCard(
    name="OrderSupportAgent",
    description="Resolves order status and shipment inquiries.",
    capabilities=AgentCapabilities(streaming=True),
    skills=(skill,),
)
a2a = A2AService(A2AConfig(path="/a2a", agent_card=card))
```

## Browser WebMCP & Protocol Bridges

- **Browser WebMCP**: Use `@vertebra/client/webmcp` to register client-side tools on `document.modelContext` (falling back to `navigator.modelContext`) via `registerWebMCPTools`. Mark server tools with `@mcp_tool(webmcp=True)` to publish them in `/.well-known/webmcp.json`, including confirmation hints when `requires_confirmation=True`.
- **Protocol bridges**: Convert between MCP tools and A2A agents in either direction using `vertebra.agent.bridges`.

## PlanTree Decomposition & DAG Workflows

Break goals into dependency trees with `PlanTree`, or run parallel topological waves with `Workflow` and `WorkflowEngine`:

```python
from vertebra.agent.planning import PlanTree
from vertebra.agent.workflow import (
    Workflow,
    WorkflowEngine,
    WorkflowStep,
)

tree = PlanTree(root_goal="Fulfill enterprise order")
validate_node = tree.add_step(
    "validate-inventory",
    "Validate inventory",
    description="Verify warehouse stock",
)
ship_node = tree.add_step(
    "create-shipment",
    "Create shipment",
    description="Book carrier label",
    depends_on=(validate_node.id,),
)

workflow = Workflow(
    name="order-fulfillment",
    steps=[
        WorkflowStep(name="validate", fn=lambda ctx: {"ok": True}),
        WorkflowStep(
            name="ship",
            depends_on=("validate",),
            fn=lambda ctx: {"shipped": ctx.get_output("validate")["ok"]},
        ),
    ],
)
engine = WorkflowEngine()
```

## Agent Runtime, Confirmation Gates & Sessions

Combine `AgentRuntime`, guard chains, turn budgets, and human-in-the-loop confirmation gates with memory, cache, SQL, or object-store session backends.

Configure `AgentRuntime(model_provider=...)` with a default model provider. Pass `model_providers` keyed by agent name to select a specialist's provider when an `AgentGroup` transfers control.

Buffered turns, SSE chat, and background turns use the same tool execution loop. Session history keeps each assistant tool call next to its correlated tool result so the next model step can use the structured output. Subscribe to a background turn from the same server process and with the same caller identity that started it. Each turn publishes one terminal event, `done`, `error`, or `confirmation_required`.

For an agent turn paused at a confirmation gate, approve the ticket through `/agent/confirmations/{token}`. Submit another turn with the same `session_id`, the approved `confirmation_token`, and an empty `message` to resume the stored call.

When an MCP tool sets `requires_confirmation=True`, unconfirmed calls fail and return a confirmation token. Approve the token once (for example through `/agent/confirmations/{token}` with `AgentPlugin`) and repeat the exact call with `_meta["vertebra/confirmationToken"]`. Confirmations are single-use, expire after `ttl_seconds`, and reject mismatched callers or modified arguments.
