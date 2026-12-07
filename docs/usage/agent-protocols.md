# Model Context Protocol (MCP, Skills & Stdio)

Expose typed Python functions, prompt templates, resources, and `SKILL.md` bundles over the Model Context Protocol, covering both stateless HTTP (2026-07-28) and Streamable HTTP sessions (2025-11-25, 2025-06-18, 2025-03-26). See [A2A, WebMCP & Workflows](a2a-and-workflows.md), [Vector Embeddings & Slabs](embeddings-and-vectors.md), and the [Agent API Reference](../reference/agent/index.md) for companion AI subsystems.

## Subsystem Overview

| Subsystem | When to Use |
| --- | --- |
| **MCP Server** | Expose Python tools, prompts, resources, `SKILL.md` bundles, and UI links over HTTP or stdio |
| **[A2A & WebMCP](a2a-and-workflows.md)** | Publish `/.well-known/agent-card.json` discovery cards, handle streaming A2A tasks, and expose browser tools |
| **[Bridges & Workflows](a2a-and-workflows.md)** | Bridge MCP and A2A services or run multi-turn agent loops with approval gates and DAG workflows |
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
`Vertebra.publish_discovery_document` and answered by the Rust ingress without
entering Python. The ingress serves each document with its ETag, `304` for a
matching `If-None-Match`, `HEAD`, and the document's own CORS preflight. The
published documents are app associations, MCP protected-resource and
authorization-server metadata, `/.well-known/ai-catalog.json`, the MCP Server
Card, `/.well-known/mcp.json`, the WebMCP manifest, and an A2A Agent Card whose
origin is fixed by `A2AConfig.base_url` or explicit interfaces. A card whose
URLs follow request headers stays on the Python route.

The ingress reads `Vertebra.discovery_documents` once at startup. A tool or skill
registered after mount republishes both manifests. In embedded workers the new
document replaces the ingress copy. In shared-memory workers a changed document
withdraws the ingress copy, and each worker's Python route serves its own
version. Every document keeps a sync Python route, so Litestar, Starlette,
FastAPI, Flask, Django, and non-Vertebra ASGI servers serve the same bytes and
ETag.

Serve an app's MCP surface over stdio or bridge a local host to an HTTPS, IAP,
or Cloud Run MCP server with credential refresh via `run_stdio_http_bridge`
(`vertebra.agent.mcp.stdio_bridge`, also exported from `vertebra.agent.mcp`).

```bash
vtb ai mcp serve --app app:app
vtb ai mcp bridge \
  --url https://agent.example.com/mcp \
  --audience https://agent.example.com
```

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

- **Google IAP (`vertebra-core[iap]`)**: `IapIdentitySource` verifies `x-goog-iap-jwt-assertion` JWTs against Google IAP JWKs and fails closed on invalid or expired tokens. Plain `x-goog-authenticated-user-email` headers are never trusted.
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
