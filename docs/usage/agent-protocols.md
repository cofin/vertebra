# Model Context Protocol (MCP, Skills & Stdio)

Expose typed Python functions, prompt templates, resources, and `SKILL.md` bundles over the Model Context Protocol, covering both stateless HTTP (2026-07-28) and Streamable HTTP sessions (2025-11-25, 2025-06-18, 2025-03-26). See [A2A, WebMCP & Workflows](a2a-and-workflows.md), [Vector Embeddings & Slabs](embeddings-and-vectors.md), and the [Agent API Reference](../reference/agent/index.md) for companion AI subsystems.

## Subsystem Overview

| Subsystem | When to Use |
| --- | --- |
| **MCP Server** | Expose Python tools, prompts, resources, `SKILL.md` bundles, and UI links over HTTP or stdio |
| **[A2A & WebMCP](a2a-and-workflows.md)** | Publish `/.well-known/agent-card.json` discovery cards, handle streaming A2A tasks, and expose browser tools |
| **[Bridges & Workflows](a2a-and-workflows.md)** | Bridge MCP and A2A services or run multi-turn agent loops with approval gates and graph workflows |
| **[Vector Embeddings](embeddings-and-vectors.md)** | Generate embeddings via Google Cloud APIs, in-database SQL pushdown, or local models |

## Registering Tools, Prompts & Resources

Decorate typed Python tools with `@tool()`, wrap prompts and resources in
`PromptEntry` and `ResourceEntry`, and pass them directly to
`AgentPlugin(..., tools=[...])` on `Vertebra(plugins=[...])`. Tool JSON Schemas
compile once at registration time. `AgentPlugin` injects `AgentRuntime`, plus
`MCPCore` when `mcp` is configured and `A2AService` when `a2a` is configured.

```python
from vertebra import Vertebra
from vertebra.agent import AgentPlugin, AgentPluginConfig
from vertebra.agent.core import tool
from vertebra.agent.mcp import (
    MCPConfig,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    TextContent,
)


@tool(description="Look up current stock count for a SKU.")
def check_stock(sku: str) -> dict[str, int | str]:
    return {"sku": sku, "available": 42}


def restock_prompt(sku: str, quantity: str = "50") -> tuple[PromptMessage, ...]:
    text = f"Please restock {quantity} units of {sku}."
    return (PromptMessage(content=TextContent(text=text)),)


def list_warehouses() -> str:
    return "us-east, us-west, eu-central"


app = Vertebra(
    plugins=[
        AgentPlugin(
            AgentPluginConfig(mcp=MCPConfig(server_name="inventory")),
            tools=[
                check_stock,
                PromptEntry(
                    name="restock_prompt",
                    description="Draft a restock request.",
                    arguments=(
                        PromptArgument(name="sku", required=True),
                        PromptArgument(name="quantity"),
                    ),
                    getter=restock_prompt,
                ),
                ResourceEntry(
                    uri="inventory://warehouses",
                    name="Warehouses",
                    reader=list_warehouses,
                ),
            ],
        ),
    ],
)
```

### Dependency injection, metadata & annotations

`@mcp_tool` handlers resolve `AgentContext`, `DIRegistry`/`DIContext`, and
`Dependency`-marked app providers (`NamedDependency` and `TypeDependency`, not
implicit `State`) from the active request context and exclude them from the
published JSON Schema—including when promoted to background tasks.
Read deeply frozen caller `params._meta` through `AgentContext.current().meta`.
Tool descriptions automatically trim `Args:`/`Returns:`/`Raises:` blocks with
`strip_docstring_sections`, and route-backed tools infer `ToolAnnotations`
(`readOnlyHint`, `destructiveHint`, `idempotentHint`) from their HTTP method
via `infer_http_method_annotations`:

```python
from vertebra import NamedDependency
from vertebra.agent.core import (
    AgentContext,
    ToolAnnotations,
    strip_docstring_sections,
)
from vertebra.agent.mcp import infer_http_method_annotations, mcp_tool


@mcp_tool(description="Look up an invoice for the active tenant.")
async def get_invoice(
    invoice_id: str,
    repo: NamedDependency[dict[str, str]],
) -> dict[str, object]:
    ctx = AgentContext.current()
    trace = (
        ctx.meta.get("trace_id")
        if ctx is not None and ctx.meta is not None
        else None
    )
    return {"id": invoice_id, "source": repo["name"], "trace": trace}
```

## Transport, Extensions & CLI

The native endpoint and Python and TypeScript clients use MCP 2026-07-28 by
default. Each HTTP POST carries the protocol version and method in headers
along with request-local capabilities in `params._meta`. Discovery uses
`server/discover`, and subscription filters use `subscriptions/listen`.
Declare exact `MCPConfig.allowed_hosts` for local or publicly named listeners
and configure `allowed_origins` for trusted browser origins. Static discovery
returns an ETag, and resource reads default to private, zero-TTL responses.

Select `mode="session"` or a session revision for Streamable HTTP session
support. Session clients initialize a session and use GET for a
session stream and DELETE to terminate it. Python and TypeScript also allow an
opt-in automatic discovery probe before a side-effecting call.

The MCP surface can mount on Vertebra, Starlette, FastAPI, Flask, Django, or
Litestar. An application that installs the upstream Litestar MCP plugin can
retain its configured endpoint and route guards. Native discovery and Apps
descriptors validate registered `ui://` links and filter protected entries.

### Agent streams on the ingress SSE hub

On a native Vertebra route, MCP session, listen, and POST progress streams,
A2A v1.0 `SendStreamingMessage` and `SubscribeToTask` streams, A2A 0.3
`message/stream` streams, and agent-controller turn streams attach to the
ingress SSE hub. The worker publishes each event once and returns a
`TopicSubscription`; the ingress frames, fans out, replays after
`Last-Event-ID`, sends keepalives, and closes the stream after its terminal
event. A2A 0.3 `tasks/resubscribe` and gRPC streams stay on the Python broker.
Each service resolves its broker on first use: a `stream_broker=` you pass
wins, a service mounted only natively uses `HubStreamBroker` when the hub
transport is ready, and any other host keeps a Python broker
(`vertebra.agent.core.sse_cache.CacheSseStreamBroker` with `cache_url`, else
`vertebra.agent.core.sse.SseStreamBroker`).
`AsgiMCPApp`, `WsgiMCPApp`, framework mounts, and stdio keep Python streams; a
`TopicSubscription` that reaches an ASGI or WSGI host raises `TypeError`.

One ingress owns one hub. A single embedded process and the shared-memory
topology with any worker count share it, so `MCPCore.log` reaches a stream
held through any worker. With embedded `--workers > 1` or several nodes, each
ingress has its own hub. When the service's `cache_url` is Redis or Valkey,
`HubStreamBroker` runs in shared mode: each event is appended to a capped log
in the store, which assigns its sequence, and relayed to every ingress, so a
reconnect on any process resumes exactly after its `Last-Event-ID`. Shared
mode adds one store round trip before local subscribers see an event; `publish`
itself does no I/O. Without a Redis or Valkey store, streams are local to the
process that attached them, and a reconnect that lands on another process
receives the replay-window signal (`event: resync`).

### Discovery documents on the ingress

On a native `Vertebra` app, static discovery documents are published with
`Vertebra.publish_discovery_document` and answered by the ingress without
entering Python. The ingress serves each document with its ETag, `304` for a
matching `If-None-Match`, `HEAD`, and the document's own CORS preflight. The
published documents are app associations, MCP protected-resource and
authorization-server metadata, `/.well-known/ai-catalog.json`, the MCP Server
Card, `/.well-known/mcp.json`, the WebMCP manifest, and an A2A Agent Card whose
origin is fixed by `A2AConfig.base_url` or explicit interfaces. A card whose
URLs follow request headers stays on the Python route.

Registering a tool or skill after mounting republishes both manifests.
Embedded workers update the ingress directly. Shared-memory workers send
the new document to the ingress, which polls for updates every 250 ms.
Only apps attached to the server publish to its cache.

Call `app.withdraw_discovery_document(path)` to remove the cached copy
at each mount. A worker that holds the document can still answer `GET`,
`HEAD`, and preflight requests. Pass `keep_worker_fallback=False` to
remove the local document too. If workers publish different bodies at the
same path, clients can see different versions as updates arrive.

Serve an app's agent protocol (ACP or MCP) over stdio, bridge a local host to an HTTPS, IAP,
or Cloud Run server with credential refresh via `run_stdio_http_bridge`
(`vertebra.agent.mcp.stdio_bridge`, also exported from `vertebra.agent.mcp`), or validate,
inspect, call, install, and export tools from the CLI:

```bash
vtb run app:app --stdio
vtb ai bridge https://agent.example.com/mcp --audience https://agent.example.com
vtb doctor --app app:app
vtb ai inspect --app app:app
vtb ai call check_stock --app app:app --args '{"sku": "SKU-1"}'
vtb ai install --host claude --app app:app --dry-run
vtb ai export --app app:app --runtime python --out ./aistudio-app
```

## Standalone `MCPServer`, `MCPContext`, `MCPMiddleware` & Composition

Build standalone or mounted MCP servers directly with `MCPServer`, inject `MCPContext` for back-channel logging, progress, resource reads, sampling, and form/URL elicitation (`Annotated[T, Elicit(...)]`), wrap requests with bidirectional `MCPMiddleware` (`ResponseLimitingMiddleware`, `ResponseCachingMiddleware`), and compose servers with `mount()`, `as_proxy()`, `from_openapi()`, and `ComponentTransform` (`ToolTransform`, `NamespaceTransform`, `ResourcesAsTools`, `PromptsAsTools`):

```python
from vertebra.agent import MCPClient, MCPServer
from vertebra.agent.mcp import MCPContext
from vertebra.agent.ui import Card, Metric, Surface

mcp = MCPServer("inventory")


@mcp.tool(
    ui=Surface.template(
        "a2ui://inventory/stock",
        root=Card(
            id="root",
            title="Stock",
            children=(Metric(id="count", label="Available", value="42"),),
        ),
    )
)
async def check_stock(sku: str, ctx: MCPContext) -> dict[str, int | str]:
    await ctx.info(f"Checking stock for {sku}")
    return {"sku": sku, "available": 42}
```

Use `async with MCPClient(target) as client:` across in-memory `MCPServer`/`MCPCore` instances, subprocess stdio commands, Streamable HTTP URLs (with single-attempt dropped-session recovery), or multi-server `mcpServers` configs, returning typed `CallToolResult` values (`.text`, `.structured_content`, `.decode(...)`). Pass `include_output_schema=True` to include sanitized tool output schemas capped at 16,384 characters. Expose an entire `Agent` or `Workflow` as a single MCP tool with `agent_to_mcp(..., mode="tool")` and `workflow_to_mcp(..., engine=...)`, both forwarding MCP progress notifications. For interactive OAuth 2.1 authorization proxying, configure `OAuthProxy` / `OIDCProxy` (DCR RFC 7591, CIMD, PKCE S256), `IntrospectionTokenVerifier` (RFC 7662), and per-tool SEP-835 `insufficient_scope` challenges (with optional `pyjwt[crypto]` for PyJWT signing).

## ACP, A2UI v1.0, AI Studio Build Export & Gemini Live

- **Agent Client Protocol (`vertebra.agent.acp`)**: Serve an `AgentRuntime` over WebSocket (`ACPMount`) or opt-in Streamable HTTP (`ACPConfig(enable_http_transport=True)`), connect via subprocess or WebSocket (`ACPClient`), forward sessions (`ACPProxyMount`), or connect from browsers using `@vertebra/client/agent/acp`.
- **A2UI v1.0 (`vertebra.agent.ui`)**: Advertise `org.a2ui/ui` on MCP and `https://a2ui.org/a2a-extension/a2ui/v1.0` on A2A alongside SEP-1865 `ui://` apps. Define declarative components (`Surface`, `Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form`, `Button`, `Tabs`) once to emit both A2UI v1.0 JSON envelopes and XSS-escaped SEP-1865 HTML fallback resources.
- **Google AI Studio Build Export (`vertebra.agent.aistudio`)**: Run `vtb ai export` (`--target aistudio` default, or `export_aistudio_app`) with `--runtime python` (Python 3.12+ server binding `0.0.0.0:3000`, `requirements.txt`, `metadata.json`, `.env.example`) or `--runtime web` (Node 22 + React + Vite + Tailwind companion with server-side `/api/*` proxies, `@vertebra/client`, and schema-derived mock fixtures) into a directory or `.zip` archive. In the web export, setting `VERTEBRA_URL` connects the frontend's ACP WebSocket and MCP calls to a running Vertebra app; add the AI Studio app's origin to that app's `ACPConfig.allowed_origins` so it accepts the relayed WebSocket.
- **Gemini Live Bridge (`vertebra.agent.live`)**: Configure `AgentPluginConfig(live=GeminiLiveConfig(...))` or mount `GeminiLiveBridge` at `/agent/live` (using optional `websockets`) to relay real-time browser audio and video streams to Gemini Live while keeping `GEMINI_API_KEY` or Vertex ADC server-side. Upstream `toolCall` frames run concurrently inside `max_concurrent_tool_calls` with barge-in cancellation (`toolCallCancellation`), while `enable_live_context_updates` (`send_context_update`), `sessionResumptionUpdate`, and `goAway` frames keep active sessions current.

## Caller Identity, IAP Verification & Cancellation

Read caller context inside tools via `AgentContext.current()`. ASGI auth state and WSGI `REMOTE_USER` can establish caller identity. Accepting proxy identity headers requires `MCPConfig(trust_proxy_identity=True)` paired with an explicit identity source.

```python
from vertebra.agent.core.identity import IapIdentitySource, MtlsIdentitySource
from vertebra.agent.mcp import MCPConfig

iap_config = MCPConfig(
    trust_proxy_identity=True,
    identity_source=IapIdentitySource(
        "/projects/123456789/global/backendServices/987"
    ),
)
mtls_config = MCPConfig(
    trust_proxy_identity=True,
    identity_source=MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",)),
)
```

- **Google IAP (`pyjwt[crypto]`)**: `IapIdentitySource` verifies `x-goog-iap-jwt-assertion` JWTs against Google IAP JWKs and fails closed on invalid or expired tokens. Plain `x-goog-authenticated-user-email` headers are never trusted.
- **mTLS and custom policies**: `MtlsIdentitySource` accepts `x-vertebra-mtls-subject` only from configured proxy CIDRs. Use `CallableIdentitySource` for custom policies.
- **Cancellation**: Stdio cancellation notifications abort in-flight dispatches, and `tasks/cancel` cancels promoted background tasks for matching owners.

## MCP extensions

| Extension | Configured behavior |
| --- | --- |
| Apps | Projects UI resources and tool visibility for peers that declare a matching UI MIME type. |
| Skills Beta | Discovers `SKILL.md` manifests with registered resource URIs and bounded, digest-verified directory or file reads. An application resource policy also filters the catalog. |
| Tasks Beta | Registers `TasksBinding` against the configured task store and uses `MCPConfig.task_promoter` to promote eligible work. Supports owner-scoped polling, partial input updates, and cancellation. |
| Events Beta | Registers `EventsBinding` for source- and caller-scoped polling with cursor retention. |
| Server Cards Beta | Adds a static configured Server Card and optional AI Catalog. Public cards and `/.well-known/mcp.json` filter protected catalog data. |
| OAuth Client Credentials and Enterprise-Managed Authorization | Uses `MCPAuthPolicy` for resource authentication and discovery, and `MCPTokenProvider` for preregistered issuers, client credentials, or an application-provided OIDC identity token exchanged through ID-JAG. |

Use `MRTRManager` in `MCPConfig.continuation` to issue signed, one-use
continuations for tool calls, prompts, and resource reads. A resumed request
reuses the original arguments and includes its latest `requestState` and
typed `inputResponses`. Provide a shared continuation store and stable signing
key when workers serve the same endpoint.

### Shared MRTR stores & async skill sources

Share interactive continuations across workers with `RedisMRTRStore` or
`CacheMRTRStore`, and pause tool execution for user confirmation with
`confirm_tool_call`. Load dynamic or request-scoped skills by implementing
`AsyncSkillSource` and constructing in-memory bundles with `Skill.from_content`
and `SkillFile.from_content`:

```python
from vertebra.agent.mcp import (
    AsyncSkillSource,
    CacheMRTRStore,
    RedisMRTRStore,
    Skill,
    SkillFile,
    confirm_tool_call,
)

skill = Skill.from_content(
    "---\nname: billing\ndescription: Billing playbooks.\n---\nUse ledger API.",
    files={"notes.md": SkillFile.from_content("notes.md", "Audit weekly.")},
)
```

The draft bindings in `vertebra.agent.mcp.experimental` require explicit
registration, an approved policy or backend, and matching revisions. The
implemented surfaces are ordered Interceptors, static Variants, Action
Metadata and Trust Annotations, single-stage Files transfers and Resource
Operations with conditional writes. Each binding advertises the operations
it has enabled. [MCP 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28) ·
[Extension lifecycle](https://modelcontextprotocol.io/extensions/overview)
