# Model Context Protocol API Reference

Vertebra serves MCP 2026-07-28 and the 2025 session revisions through its native runtime. The [Agent Protocols Usage Guide](../usage/agent-protocols.md) covers transports, authorization, and extensions.

## Service and Transport

::: vertebra.agent.mcp.service.MCPCore
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.models.MCPConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.client.MCPStreamableHttpClient
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.routes.MCPBindingsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.mrtr.MRTRManager
    options:
      heading_level: 4
      members: false

::: vertebra.agent.core.identity.IapIdentitySource
    options:
      heading_level: 4
      members: false

## Tool Registry and Extensions

::: vertebra.agent.mcp.registry.ToolRegistry
    options:
      heading_level: 3
      members:
        - register_tool
        - register_provider
        - list_tools
        - list_specs
        - register_controller

::: vertebra.agent.mcp.skills.MCPSkillsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.tasks.MCPTaskConfig
    options:
      heading_level: 4
      members: false

## Sessions and Tasks

`MCPSessionStore` keeps sessions in memory and `CacheMCPSessionStore` keeps them in a shared `AsyncCacheStore`. Both expire sessions lazily without scanning. `MCPSession.revision` counts committed updates; the cache store orders concurrent updates by claiming the next revision, so two workers that update one session both keep their change. `log_levels(session_ids)` returns the log level of each live session among the given ids in one call. `CacheMCPSessionStore` counts capacity per time bucket: `max_sessions` is never exceeded, but `create` can refuse early while expired sessions still count, for at most two sixteenths of the session lifetime.

`MCPCore.stream_broker` is resolved on first use. A core mounted only with `MCPHttpHandler.mount` on a native route uses `HubStreamBroker`: session, listen, and POST progress streams return a `TopicSubscription`, and the ingress SSE hub frames, fans out, replays, and closes them. `AsgiMCPApp`, `WsgiMCPApp`, framework mounts, and stdio call `MCPCore.require_python_streams()` and keep a Python broker. `MCPCore.log` publishes to every live session in the session store on the hub transport, so a stream held through another worker receives the message; its return value counts sessions published to.

The task store API is asynchronous. Await every state method from tool code:

```python
task = await core.task_store.create("report", owner_id)
request = {"approval": {"method": "elicitation/create"}}
await core.task_store.require_input(task.task_id, request)
done = await core.task_store.complete(task.task_id, {"content": []})
records, cursor = await core.task_store.list_for_owner(owner_id)
```

`TaskRecord.revision` counts committed transitions. `CacheMCPTaskStore` takes an `AsyncCacheStore`, lists tasks through an owner index, and lets cache item lifetimes remove expired tasks, so `prune_expired()` returns 0. Its `atomic_transitions` is false for object-store URLs (`s3`, `gs`, `az`, `r2`, `oci`, `file`), which cannot back stateless MCP Tasks. Close a store you created with `await store.aclose()`.

Stateless list methods (`server/discover`, `tools/list`, `resources/list`, `resources/templates/list`, `prompts/list`, `skills/list`) serve encoded result pages from a bounded cache and answer `If-None-Match` with `304` before dispatch. Requests with a catalog scope, a tool-projecting binding, protected skills, or parameters other than `cursor` and `_meta` are built per request.

`MCPToolBridge.from_agent_card` and `a2a_card_to_mcp_tools` require a `transport` or `client`; use `MCPToolBridge(card)` as an async context manager to let the bridge own a pooled client. See the [Agent Runtime reference](agent/a2a.md#protocol-bridges).

::: vertebra.agent.mcp.sessions.CacheMCPSessionStore
    options:
      heading_level: 4
      members:
        - log_levels

::: vertebra.agent.mcp.tasks.MCPTaskStore
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.tasks.CacheMCPTaskStore
    options:
      heading_level: 4
      members: false

## Authorization

`MCPAuthPolicy` keeps a verified access token for `verification_cache_seconds` (default 30, range 0 to 300) or until the token expires, whichever comes first. A token revoked at the issuer is accepted for at most that long. Call `invalidate_verification(token)` to drop one token, `invalidate_verification()` to drop all, or set `verification_cache_seconds=0` to verify every request. `MCPTokenProvider` returns its cached access token while the enterprise identity assertion text is unchanged and calls `verify_identity` only when it obtains a new token.

::: vertebra.agent.mcp.auth.MCPAuthPolicy
    options:
      heading_level: 4
      members:
        - invalidate_verification

::: vertebra.agent.mcp.auth.MCPTokenProvider
    options:
      heading_level: 4
      members:
        - invalidate

## Discovery Documents

On a native `Vertebra` app, `MCPHttpHandler.mount` publishes the Server Card, `/.well-known/ai-catalog.json`, authorization metadata, `/.well-known/mcp.json`, and the WebMCP manifest through `Vertebra.publish_discovery_document`, and the ingress server serves them with ETag, `304`, and `HEAD`. `well_known_document()` and `webmcp_document()` return the memoized manifests; a registry or skill change clears them and republishes. See [Discovery documents on the ingress](../usage/agent-protocols.md#discovery-documents-on-the-ingress).
