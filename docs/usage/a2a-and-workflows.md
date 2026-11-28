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

### Model-authored workflows

Give `WorkflowPlanner` a dedicated agent without executable tools and an application-owned action catalog. The planner proposes a typed `WorkflowPlan`. `WorkflowEngine` validates the plan again before executing its registered actions, including dependencies and output bindings.

```python
from vertebra.agent import (
    Agent,
    AgentRuntime,
    GoogleGenAIProvider,
    SQLiteWorkflowCheckpointStore,
    Tool,
    WorkflowAction,
    WorkflowEngine,
    WorkflowPlanner,
)


def describe_order(order_id: str) -> dict[str, str]:
    """Return a sample order's status."""
    return {"order_id": order_id, "status": "shipped"}


actions = {"describe_order": WorkflowAction(tool=Tool(describe_order), version="1", side_effecting=False)}
planner = WorkflowPlanner(
    AgentRuntime(agent=Agent(name="planner"), model_provider=GoogleGenAIProvider(thinking=True)),
    actions,
)
store = SQLiteWorkflowCheckpointStore("workflows.db")
engine = WorkflowEngine()
plan = await planner.create_plan("Describe order A-23", name="order-status", context=context)
checkpoint = await engine.run_plan(plan, actions=actions, store=store, context=context)
```

Pass the authenticated caller's `AgentContext` to plan execution and resume. Register MCP tools, skill actions, and A2A calls as application-owned `WorkflowAction` entries, with a visibility predicate when their availability varies by caller. A revision preserves started and completed steps. Use `plan_live_room` to resolve a LiveState room for each owner and run.

Supply a `ConfirmationGate` for side-effecting actions. Use the gate that issued the token to approve it as the run owner and call `resume_plan`. If dispatch leaves the outcome uncertain, check the destination system using the action's `context.metadata["idempotency_key"]` before calling `reconcile_plan`. For a reservation left by a crashed worker, wait for its lease to expire and confirm the worker stopped. SQLite checkpoints survive process restarts. `MemoryWorkflowCheckpointStore` serves process-local workflows.

## Agent Runtime, Confirmation Gates & Sessions

Combine `AgentRuntime`, guard chains, turn budgets, and human-in-the-loop confirmation gates with memory, cache, SQL, or object-store session backends.

Configure `AgentRuntime(model_provider=...)` with a default model provider. Pass `model_providers` keyed by agent name to select a specialist's provider when an `AgentGroup` transfers control.

Buffered turns, SSE chat, and background turns use the same tool execution loop. Session history keeps each assistant tool call next to its correlated tool result so the next model step can use the structured output. Subscribe to a background turn from the same server process and with the same caller identity that started it. Each turn publishes one terminal event, `done`, `error`, or `confirmation_required`.

For an agent turn paused at a confirmation gate, approve the ticket through `/agent/confirmations/{token}`. Submit another turn with the same `session_id`, the approved `confirmation_token`, and an empty `message` to resume the stored call.

When an MCP tool sets `requires_confirmation=True`, unconfirmed calls fail and return a confirmation token. Approve the token once (for example through `/agent/confirmations/{token}` with `AgentPlugin`) and repeat the exact call with `_meta["vertebra/confirmationToken"]`. Confirmations are single-use, expire after `ttl_seconds`, and reject mismatched callers or modified arguments.

### Gemini and Vertex AI

Install `vertebra-core[google-genai]` and give `AgentRuntime` a `GoogleGenAIProvider`. The adapter streams model output, sends structured tool results, and preserves the signed response parts needed for later model calls. Fast mode defaults to `gemini-4-hydrogen` with low thinking. Pass `thinking=True` to default to `gemini-4-neon` with high thinking. An explicit `model` overrides the preset. [Gemini 4 model guide](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/start/get-started-with-gemini-4)

```python
from vertebra.agent import AgentRuntime, GoogleGenAIProvider

provider = GoogleGenAIProvider(vertexai=True, project="my-project", location="us")
runtime = AgentRuntime(model_provider=provider)
```

For the Gemini Developer API, supply an API key or use the SDK's environment configuration. Vertex AI uses Application Default Credentials when configured with a project and location. Set `api_mode="interactions"` for the stateless Interactions API. On Vertex AI, that mode requires `global`, `us`, or `eu`. With `generate_content`, choose a location that serves your configured model. [Google Cloud model locations](https://docs.cloud.google.com/gemini-enterprise-agent-platform/resources/locations)

Reuse the provider across turns and close its client at application shutdown with `await provider.aclose()`. Applications that inject an SDK client own its lifecycle.
