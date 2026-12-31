# A2A, WebMCP, Bridges & Agent Workflows

Vertebra supports peer-to-peer Agent-to-Agent (A2A 1.0) discovery and streaming tasks, browser-side WebMCP tools, bidirectional MCP/A2A bridges, and DAG agent workflows.

## Agent-to-Agent Protocol

Install `a2a-sdk[signing]` to serve A2A 1.0.1. Requests use `A2A-Version: 1.0`. `AgentPlugin` publishes the Agent Card and mounts JSON-RPC and HTTP+JSON bindings onto `Vertebra`'s streaming response path.

=== "uv"

    ```bash
    uv add "a2a-sdk[signing]"
    ```

=== "pip"

    ```bash
    pip install "a2a-sdk[signing]"
    ```

=== "pdm"

    ```bash
    pdm add "a2a-sdk[signing]"
    ```

=== "poetry"

    ```bash
    poetry add "a2a-sdk[signing]"
    ```

Configure the public origin used for discovery and register `AgentPlugin` on `Vertebra(plugins=[...])`:

```python
from vertebra import Vertebra
from vertebra.agent import AgentPlugin, AgentPluginConfig
from vertebra.agent.a2a import (
    A2ABindingsConfig,
    A2AConfig,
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
app = Vertebra(
    plugins=[
        AgentPlugin(
            AgentPluginConfig(
                mcp=None,
                a2a=A2AConfig(
                    path="/a2a",
                    base_url="https://orders.example.com",
                    agent_card=card,
                ),
                a2a_bindings=A2ABindingsConfig(http_json_path="/a2a/http"),
            )
        ),
    ],
)
```

A2A task IDs, event streams, and webhook configurations are scoped to the authenticated caller and tenant. `A2AConfig.tenant_header` (default `"X-A2A-Tenant"`) applies as a fallback when neither the URL path `{tenant}` nor the request payload specifies `tenant`, and `A2AConfig.agent_card_route_opt` attaches custom route metadata (such as auth policy opts) to the published Agent Card route. Inspect cards or dispatch test turns from the CLI:

```bash
vtb ai inspect --app app:app --only a2a --json
vtb ai send "Check order 42" --url https://orders.example.com/a2a \
  --tenant acme --json
```

### gRPC bindings

Two bindings serve `lf.a2a.v1.A2AService`. They differ in where they listen.

- `grpc_ingress=True` serves all eleven methods as native routes on the Vertebra listener. The server frames each
  message and writes the HTTP/2 trailers, so gRPC shares the port, TLS, and worker pool with the HTTP bindings.
  The listener speaks HTTP/2 through TLS, or in cleartext with `VERTEBRA_H2C=1`.
- `register_a2a_grpc` registers the same request handler on a `grpc.aio.Server` that the host runs on its own port.

```python
from vertebra import Vertebra
from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard
from vertebra.agent.core.identity import CallableIdentitySource
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig

app = Vertebra(
    plugins=[
        AgentPlugin(
            AgentPluginConfig(
                mcp=None,
                a2a=A2AConfig(agent_card=AgentCard(name="OrderSupportAgent")),
                a2a_bindings=A2ABindingsConfig(
                    grpc_ingress=True,
                    grpc_require_auth=True,
                ),
                identity_source=CallableIdentitySource(
                    resolver=lambda request: None
                ),
            )
        ),
    ],
)
```

`grpc_require_auth=True` ends calls without an authenticated identity with status `16` and needs an identity
source. The card advertises one `GRPC` interface:

| `grpc_ingress` | `grpc_target` | Routes | Advertised `GRPC` URL |
| --- | --- | --- | --- |
| false | unset | none | none |
| false | set | none; the host runs `register_a2a_grpc` | `grpc_target` |
| true | unset | native routes | the request authority (`host[:port]`) |
| true | set | native routes | `grpc_target`, for a public name behind a proxy |

The Litestar mount has no native route table and rejects `grpc_ingress`; serve gRPC there with `register_a2a_grpc`.
Both bindings read metadata through `call_metadata`, map A2A errors to the same status codes with
`google.rpc.Status` details, and pass the caller's `traceparent` to the RPC span. Neither registers gRPC reflection
or health services. Pass the same identity source to HTTP and gRPC so callers reach their tasks on every binding.

The service reserves message IDs before starting task execution and returns the existing state or outcome for an identical retry.
An application can inject an atomic task store for a shared deployment. The built-in memory store is scoped to one process.
Set `v03_path` to publish the A2A 0.3 slash-method JSON-RPC dialect on a separate endpoint.
`AgentPluginConfig(a2a_v03_only=True)` mounts only the 0.3 dialect and does not need the optional A2A SDK.

Set `card_signer=create_a2a_card_signer(...)` on the bindings configuration to attach a detached JWS to the published card. The
signing key and its key ID come from the application. Supply an explicit public origin for a signed card.

### Webhook delivery

Task updates reach webhooks through a background queue, so `send_message` and `cancel_task` return without waiting
for delivery. Delivery is best-effort: events of one task arrive in order, a full queue drops new events, and
`PushNotificationDispatcher.dropped` counts them. Deliveries share one native `AsyncHttpClient` across hosts and event
loops and go to the configured URL, so TLS verifies the webhook hostname. Each URL is validated when it is registered
and again before delivery, with a validated DNS answer reused for `dns_ttl_seconds`. The client then refuses to
connect to a private, loopback, or link-local address and does not follow redirects, so a DNS answer that changes
after validation cannot reach an internal service. `allow_insecure_webhooks=True` allows private and loopback
addresses for local development; link-local addresses such as `169.254.169.254` stay refused at connect time. An
injected `http_client` must be an `AsyncHttpClient` with `address_policy="public"`; with insecure webhooks allowed it
may be any `AsyncHttpRequester`.

```python
from vertebra.agent.a2a import A2AConfig, A2AService, PushNotificationDispatcher

dispatcher = PushNotificationDispatcher(
    max_pending=1024,
    delivery_shards=4,
    dns_ttl_seconds=60.0,
)
service = A2AService(A2AConfig(push_dispatcher=dispatcher))

await dispatcher.drain()
await service.aclose()
await dispatcher.aclose()
```

`drain()` waits for the events queued on the running loop. `aclose()` stops intake, drains for up to five seconds,
and closes the client the dispatcher built. `A2AService.aclose` closes a dispatcher the service built itself, and
`AgentPlugin` registers `aclose` on `Vertebra.shutdown()`. Close a dispatcher you pass in yourself.

## Browser WebMCP & Protocol Bridges

- **Browser WebMCP**: Use `@vertebra/client/webmcp` to register client-side tools on `document.modelContext` (falling back to `navigator.modelContext`) via `registerWebMCPTools`. Mark server tools with `@mcp_tool(webmcp=True)` to publish them in `/.well-known/webmcp.json`, including confirmation hints when `requires_confirmation=True`. The manifest also advertises the route the browser uses to approve or reject a confirmation challenge: `AgentPlugin` sets it to `{agent_base_path}/confirmations/{token}`, and `MCPConfig(webmcp=WebMCPConfig(confirmation_endpoint="/assist/confirmations/{token}"))` overrides it. The browser accepts a manifest-advertised route only on the manifest's own origin.
- **Protocol bridges**: Expose any `Agent` or `AgentGroup` directly as an A2A service or MCP server with `agent_to_a2a`, `agent_to_mcp(agent, mode="catalog" | "tool")`, and `workflow_to_mcp(workflow, engine)`, import MCP tools onto an agent with `mcp_to_tools` or `discover_mcp_tools`, or bridge remote A2A cards and `InteractionsAPITransport` with `a2a_card_to_mcp_tools` (`dialect="0.3"` for 0.3 endpoints) and `a2a_to_tools` (sanitized by `FileUriPolicy`):

```python
from vertebra.agent import Agent
from vertebra.agent.bridges import (
    agent_to_a2a,
    agent_to_mcp,
    discover_mcp_tools,
    mcp_to_tools,
)

agent = Agent(name="ops", instructions="Handle incident triage.")
a2a_service = agent_to_a2a(agent, path="/a2a", tenant_header="X-A2A-Tenant")
mcp_core = agent_to_mcp(agent, path="/mcp")
bridged_tools = mcp_to_tools(mcp_core)
```

## PlanTree Decomposition & Graph Workflows

Break goals into dependency trees with `PlanTree`, or run routed, event-driven graphs with `Workflow`, `@node`, `ClassifierNode`, `RequestInput`, and `WorkflowEngine`:

```python
from vertebra.agent.classifiers import Binary, GeminiDecisionsClassifier
from vertebra.agent.workflow import (
    DEFAULT_ROUTE,
    ClassifierNode,
    Edge,
    RequestInput,
    RetryConfig,
    Workflow,
    WorkflowContext,
    WorkflowEngine,
    node,
)


@node(retry_config=RetryConfig(max_attempts=3))
async def validate_order(ctx: WorkflowContext) -> dict[str, object]:
    return {"order_id": ctx.input["order_id"], "amount": ctx.input["amount"]}


@node
async def approve_high_value(
    ctx: WorkflowContext, order: dict[str, object]
) -> object:
    if "high_value_approval" not in ctx.resume_inputs:
        return RequestInput(
            interrupt_id="high_value_approval",
            message=f"Approve order {order['order_id']}?",
        )
    return {"approved": ctx.resume_inputs["high_value_approval"], **order}


@node
async def auto_fulfill(
    ctx: WorkflowContext, order: dict[str, object]
) -> dict[str, object]:
    return {"approved": True, **order}


classifier = GeminiDecisionsClassifier(
    vertexai=True, project="my-project", location="global"
)
risk_gate = ClassifierNode(
    "risk_gate",
    classifier=classifier,
    questions=Binary(
        instructions="Return true if the order amount exceeds $10,000."
    ),
    input_fn=lambda _ctx, order: (
        f"Order {order['order_id']} amount {order['amount']}"
    ),
)

workflow = Workflow(
    name="order-fulfillment",
    edges=[
        Edge(source=validate_order, target=risk_gate),
        Edge(source=risk_gate, target=approve_high_value, route=True),
        Edge(source=risk_gate, target=auto_fulfill, route=(False, DEFAULT_ROUTE)),
    ],
)
engine = WorkflowEngine()
ctx = await engine.run(workflow, input={"order_id": "A-23", "amount": 15_000})
if ctx.status == "paused":
    ctx = await engine.resume(ctx.run_id, "high_value_approval", {"ok": True})
```

### Model-authored workflows

Give `WorkflowPlanner` a dedicated agent without executable tools and an application-owned action catalog. The planner proposes a typed `WorkflowPlan`. `WorkflowEngine` validates the plan again before executing its registered actions, including dependencies and output bindings.

```python
from vertebra.agent import Agent, AgentRuntime, Tool, WorkflowEngine
from vertebra.agent.planning import WorkflowPlanner
from vertebra.agent.providers import GoogleGenAIProvider
from vertebra.agent.workflow import WorkflowAction
from vertebra.agent.workflow_store import SQLiteWorkflowCheckpointStore


def describe_order(order_id: str) -> dict[str, str]:
    """Return a sample order's status."""
    return {"order_id": order_id, "status": "shipped"}


actions = {
    "describe_order": WorkflowAction(
        tool=Tool(describe_order), version="1", side_effecting=False
    )
}
planner = WorkflowPlanner(
    AgentRuntime(
        agent=Agent(name="planner"),
        model_provider=GoogleGenAIProvider(thinking=True),
    ),
    actions,
)
store = SQLiteWorkflowCheckpointStore("workflows.db")
engine = WorkflowEngine()
plan = await planner.create_plan(
    "Describe order A-23", name="order-status", context=context
)
checkpoint = await engine.run_plan(
    plan, actions=actions, store=store, context=context
)
await store.aclose()
```

Pass the authenticated caller's `AgentContext` to plan execution and resume. Register MCP tools, skill actions, and A2A calls as application-owned `WorkflowAction` entries, with a visibility predicate when their availability varies by caller. A revision preserves started and completed steps. Use `plan_live_room` to resolve a LiveState room for each owner and run.

Supply an `AsyncConfirmationGate` for side-effecting actions. Use the gate that issued the token to approve it as the run owner and call `resume_plan`. If dispatch leaves the outcome uncertain, check the destination system using the action's `context.metadata["idempotency_key"]` before calling `reconcile_plan`. For a reservation left by a crashed worker, wait for its lease to expire and confirm the worker stopped. SQLite checkpoints survive process restarts.

Steps that become ready in the same round run concurrently. `WorkflowEngine(max_concurrent_steps=16)` caps how many steps one round reserves, and each step keeps its own lease, reservation, and approval. Dependent steps start in the next round.

### Checkpoint stores

`CacheWorkflowCheckpointStore` coordinates multi-host checkpoints across `memory://`, `redis://`, `valkey://`, and SQL cache URLs using atomic `claim_revision` leases, alongside `CacheConfirmationStore` for distributed single-use `SyncConfirmationGate` and `AsyncConfirmationGate` claims. `SQLiteWorkflowCheckpointStore` requires the `vertebra-core[sqlite]` extra for single-host persistence. It keeps one native SQLite client per store, which serves every event loop, so create one store per database file and close it at shutdown with `await store.aclose()`. `MemoryWorkflowCheckpointStore` serves process-local workflows.

A store keeps each run as a small state document with an integer store revision, the plan document, and one row per step output. A write succeeds only when the caller's revision matches, and it carries only the outputs that changed. To persist checkpoints elsewhere, implement `load` and `compare_and_swap` from `WorkflowCheckpointStore`, returning a `StoredCheckpoint` from `load`.

## Decisions API Classifiers

`vertebra.agent.classifiers` defines typed `Choice`, `Binary`, and `Score` questions backed by `GeminiDecisionsClassifier`, `OpenAIDecisionsClassifier`, `TypesafeDecisionsClassifier`, or `LLMClassifier` (wrapping any `ModelProvider`). Use `ClassifierToolGate` to enforce fail-closed `"allow"`, `"confirm"`, or `"block"` tool authorization decisions:

```python
from vertebra.agent.classifiers import (
    Choice,
    ClassifierToolGate,
    GeminiDecisionsClassifier,
)

classifier = GeminiDecisionsClassifier(
    vertexai=True, project="my-project", location="global"
)
response = await classifier.classify(
    input="Refund order A-23 for $40",
    questions={
        "route": Choice(
            instructions="Route the customer request.",
            choices=("billing", "shipping", "support"),
        )
    },
)
gate = ClassifierToolGate(classifier, min_confidence=0.75)
verdict = await gate.evaluate(
    tool="issue_refund", args={"order_id": "A-23", "amount": 40}
)
```

## Runtime Hooks & Buffered Sessions

Attach `RuntimeHook` subclasses (`BaseRuntimeHook`) to `AgentPluginConfig(hooks=...)` or `AgentRuntime(hooks=...)` to intercept turns, model calls, tool invocations, errors, and streamed frames. Built-in hooks include `OutputScreeningHook`, `ReflectAndRetryHook`, `ToolCallIntegrityHook`, `ContextFilterHook`, `CompactionHook`, and `ClassifierToolGateHook`, alongside the `ModelConsultTool` advisor escalation tool. Wrap multiple providers in `FallbackModelProvider` for pre-delta failover on `{429, 500, 502, 503, 504, 529}`.

Wrap any `AgentSessionStore` in `BufferedSessionStore` to batch write-behind saves, partition `app:`, `user:`, and `temp:` scoped state keys, enforce `expected_revision` checks, and call `rewind()` or `flush()`:

```python
from vertebra.agent import AgentPlugin, AgentPluginConfig
from vertebra.agent.hooks import BaseRuntimeHook
from vertebra.agent.sessions import BufferedSessionStore, MemorySessionStore


class AuditHook(BaseRuntimeHook):
    async def after_run(self, response, ctx):
        return response


sessions = BufferedSessionStore(MemorySessionStore(), flush_threshold=5)
plugin = AgentPlugin(
    AgentPluginConfig(
        hooks=(AuditHook(),),
        session_store=sessions,
    )
)
```

## Native Slack, Discord & Google Chat Bots

Mount `SlackBotAdapter`, `DiscordBotAdapter`, and `GoogleChatBotAdapter` on `AgentPluginConfig(bots=...)` with a shared `BotRouter` to route channel threads and interactive HITL cards to `AgentRuntime`, `AsyncConfirmationGate`, and `WorkflowEngine.resume`.

Install optional third-party packages directly when using Discord Ed25519 signature verification (`cryptography`) or local Slack Socket Mode and Discord Gateway dev loops (`websockets`):

=== "uv"

    ```bash
    uv add cryptography websockets
    ```

=== "pip"

    ```bash
    pip install cryptography websockets
    ```

=== "pdm"

    ```bash
    pdm add cryptography websockets
    ```

=== "poetry"

    ```bash
    poetry add cryptography websockets
    ```

Configure the adapters and mount them on `Vertebra`:

```python
import os

from vertebra import Vertebra
from vertebra.agent import Agent, AgentPlugin, AgentPluginConfig, AgentRuntime
from vertebra.agent.bots import (
    BotRouter,
    DiscordBotAdapter,
    DiscordBotConfig,
    GoogleChatBotAdapter,
    GoogleChatBotConfig,
    SlackBotAdapter,
    SlackBotConfig,
)
from vertebra.agent.providers import GoogleGenAIProvider

runtime = AgentRuntime(
    agent=Agent(name="ops", instructions="Triage incidents and runbooks."),
    model_provider=GoogleGenAIProvider(),
)
router = BotRouter(runtime)

app = Vertebra(
    plugins=[
        AgentPlugin(
            AgentPluginConfig(
                runtime=runtime,
                bot_router=router,
                bots=(
                    SlackBotAdapter(
                        SlackBotConfig(
                            signing_secret=os.environ["SLACK_SIGNING_SECRET"],
                            bot_token=os.environ["SLACK_BOT_TOKEN"],
                        )
                    ),
                    DiscordBotAdapter(
                        DiscordBotConfig(
                            application_id=os.environ["DISCORD_APP_ID"],
                            public_key=os.environ["DISCORD_PUBLIC_KEY"],
                        )
                    ),
                    GoogleChatBotAdapter(
                        GoogleChatBotConfig(audience=os.environ["GCHAT_AUDIENCE"])
                    ),
                ),
            )
        )
    ]
)
```

Verify bot configuration and signatures from the CLI with `vtb ai inspect --app app:app --only bots` and `vtb doctor --app app:app`, or start local Socket Mode and Gateway dev loops with `vtb dev app:app` (or `vtb run app:app --bots-only`).

## Agent Runtime, Confirmation Gates & Sessions

Combine `AgentRuntime`, guard chains, turn budgets, and human-in-the-loop confirmation gates with memory, cache, SQL, or object-store session backends.

Configure `AgentRuntime(model_provider=...)` with a default model provider. Pass `model_providers` keyed by agent name to select a specialist's provider when an `AgentGroup` transfers control.

Buffered turns, SSE chat, and background turns use the same tool execution loop. Session history keeps each assistant tool call next to its correlated tool result so the next model step can use the structured output. Subscribe to a background turn from the same server process and with the same caller identity that started it. Each turn publishes one terminal event, `done`, `error`, or `confirmation_required`.

For an agent turn paused at a confirmation gate, approve the ticket through `/agent/confirmations/{token}`. Submit another turn with the same `session_id`, the approved `confirmation_token`, and an empty `message` to resume the stored call.

When an MCP tool sets `requires_confirmation=True`, unconfirmed calls fail and return a confirmation token. Approve the token once (for example through `/agent/confirmations/{token}` with `AgentPlugin`) and repeat the exact call with `_meta["vertebra/confirmationToken"]`. Confirmations are single-use, expire after `ttl_seconds`, and reject mismatched callers or modified arguments. `MCPCore` asks the gate (`AsyncConfirmationGate.consume_call_approval`) before it starts an elicitation round, so a gate subclass can approve a call from its arguments. Once a call is confirmed, the tool runs with `context.metadata[CONFIRMATION_CONTEXT_KEY]` set to `True`; a handler that also confirms direct calls can read it to skip a second round.

### Gemini and Vertex AI

Give `AgentRuntime` a `GoogleGenAIProvider`; it needs no extra. The adapter calls the Gemini REST API on the native provider stream, streams model output, sends structured tool results, and preserves the signed response parts needed for later model calls. Fast mode defaults to `gemini-4-hydrogen` with low thinking. Pass `thinking=True` to default to `gemini-4-neon` with high thinking. An explicit `model` overrides the preset. [Gemini 4 model guide](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/start/get-started-with-gemini-4)

```python
from vertebra.agent import AgentRuntime
from vertebra.agent.providers import GoogleGenAIProvider

provider = GoogleGenAIProvider(vertexai=True, project="my-project", location="us")
runtime = AgentRuntime(model_provider=provider)
```

For the Gemini Developer API, pass `api_key` or set `GOOGLE_API_KEY` (checked first) or `GEMINI_API_KEY`. Vertex AI uses Application Default Credentials through `AsyncGcpTokenCache` when configured with a project and location; pass `token_cache=` to share a cache. `base_url` replaces the scheme and host for a gateway or emulator. Set `api_mode="interactions"` for the stateless Interactions API. On Vertex AI, that mode requires `global`, `us`, or `eu`. With `generate_content`, choose a location that serves your configured model. [Google Cloud model locations](https://docs.cloud.google.com/gemini-enterprise-agent-platform/resources/locations)

Reuse the provider across turns and close its client at application shutdown with `await provider.aclose()`. Pass `client=AsyncHttpClient(...)` from `vertebra.utils.http_client` to share one pool; the adapter never closes an injected client. Replay state written by the earlier SDK-based adapter is ignored, and the visible history is sent instead.

### Other model providers

Pass any of these adapters as the default `model_provider` or in the `model_providers` mapping for individual agents. Every adapter streams on the native provider stream and needs no extra. Each accepts `client=AsyncHttpClient(...)` to share a connection pool, and leaves an injected client open.

| Adapter | Transport and configuration |
| --- | --- |
| `OpenAIProvider` | OpenAI Responses with an API key and application-owned conversation state. |
| `AzureOpenAIProvider` | Azure Responses v1 with a deployment name, endpoint, and API key or Entra token provider. |
| `AnthropicProvider` | Anthropic Messages with an API key and configurable output-token limit. |
| `OpenRouterProvider` | OpenRouter Chat Completions with gateway-reported cost and optional provider routing policy. |
| `OpenAICompatibleProvider` | OpenAI Chat Completions or the `groq`, `deepseek`, `mistral`, `xai`, and `vllm` profiles. Set `base_url` for a self-hosted endpoint. |
| `OllamaProvider` | Native Ollama NDJSON chat with a configurable server endpoint and thinking setting. |
| `BedrockProvider` | ConverseStream over REST with an AWS model or inference profile ID, signed with SigV4. |

`BedrockProvider` resolves credentials per request, in this order: `api_key` or `AWS_BEARER_TOKEN_BEDROCK` (sent as a bearer token without a signature); a `credentials_provider` callable that returns `AWSCredentials`, sync or async; constructor `access_key_id`, `secret_access_key`, and `session_token`; the `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` environment variables; then the botocore credential chain (profiles, SSO, web identity, container and instance roles) when `botocore` is installed. Pass one explicit source at most. The region comes from `region`, `AWS_REGION`, or `AWS_DEFAULT_REGION`.

Run the live smoke test with a model identifier and the endpoint's usual credentials. For example, set
`VERTEBRA_LIVE_OPENAI_MODEL`, then run:

```bash
uv run --no-sync pytest src/py/tests/unit/agent/providers/test_live.py -k openai
```

Each case makes one model turn when its `VERTEBRA_LIVE_<ENDPOINT>_MODEL` variable is present.

A custom provider implements `ModelProvider.stream_chat`. It may also define `stream_chat_batches` from `BatchedModelProvider` to hand the runtime every delta ready at one wake as a sequence. The runtime then drives that method instead of `stream_chat`.

The adapters preserve native tool and reasoning replay within the configured provider and endpoint. For xAI, the Chat Completions profile supports the endpoint's text and tool contract. Encrypted reasoning across turns requires xAI Responses. Close owned provider clients with `await provider.aclose()` when the application shuts down. [xAI reasoning behavior](https://docs.x.ai/developers/advanced-api-usage/troubleshooting-reasoning#using-chat-completions-for-multi-turn-conversations)
