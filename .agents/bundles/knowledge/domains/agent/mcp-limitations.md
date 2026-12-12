---
type: Gotcha
title: MCP Implementation Limitations
description: Residual architectural boundaries across the native vertebra.agent.mcp server and TypeScript client that callers and maintainers must account for.
status: stable
tags:
- agent
- mcp
- limitations
generated:
  by: flow/0.28.0
  at: "2026-11-12T01:15:00Z"
verified:
- by: agent:flow-learn
  at: "2026-12-10T22:36:00Z"
  commit: 045964f1
- by: agent:coordinator
  at: "2026-12-08T02:15:00Z"
  commit: 8be11953
- by: agent:flow-executor
  at: "2026-11-29T03:36:55Z"
  commit: dd43135e
- by: agent:codex
  at: '2026-11-29T02:53:38.051053+00:00'
  commit: 4a66a64f
- by: agent:flow-executor
  at: "2026-11-17T05:50:00Z"
  commit: 5a833832
- by: agent:flow-executor
  at: "2026-11-13T20:35:00Z"
  commit: 54a5103d
- by: agent:flow-setup
  at: "2026-11-12T23:30:00Z"
  commit: 18baadcd
sources:
- id: mcp-sessions
  resource: repo:src/py/vertebra/agent/mcp/sessions.py::MCPSessionStore
  title: Per-process and CacheMCPSessionStore MCP session stores
- id: mcp-tasks
  resource: repo:src/py/vertebra/agent/mcp/tasks.py::CacheMCPTaskStore
  title: SyncCacheStore-backed distributed MCP task store
- id: mcp-sse
  resource: repo:src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker
  title: SSE replay broker with per-frame SyncCacheStore slots
- id: a2a-task-cache
  resource: repo:src/py/vertebra/agent/a2a/task_cache.py::CacheA2ATaskStore
  title: SyncCacheStore-backed A2A task store
- id: a2a-push
  resource: repo:src/py/vertebra/agent/a2a/push.py::PushNotificationDispatcher
  title: Background A2A webhook dispatcher
- id: mcp-ts-client
  resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
  title: TypeScript MCP client and explicit session negotiation
- id: mcp-identity
  resource: repo:src/py/vertebra/agent/core/identity.py::MtlsIdentitySource
  title: Immediate peer checks for trusted proxy mTLS identity
- id: agent-plugin
  resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin.mount_native
  title: Header-only native context construction without peer socket address
- id: mcp-mrtr
  resource: repo:src/py/vertebra/agent/mcp/mrtr.py::CacheMRTRStore
  title: Cache-backed MRTR store rejecting combined L1+L2 AsyncCacheStore instances
- id: mcp-skills
  resource: repo:src/py/vertebra/agent/mcp/skills.py
  title: MCP skill wire metadata assembly preserving first-defined keys
- id: a2a-config
  resource: repo:src/py/vertebra/agent/a2a/config.py::A2AConfig
  title: A2A configuration advertising HTTP+JSON unconditionally
- id: acp-http-routes
  resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
  title: Opt-in ACP Streamable HTTP profile and per-session capability tokens
- id: mcp-oauth-proxy
  resource: repo:src/py/vertebra/agent/mcp/oauth_proxy.py::OAuthProxy
  title: OAuthProxy in-memory state and optional oauth extra for PyJWT signing
- id: aistudio-exporter
  resource: repo:src/py/vertebra/agent/aistudio/exporter.py::export_aistudio_app
  title: AI Studio web export relaying ACP over HTTP only
- id: gemini-live-bridge
  resource: repo:src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge
  title: GeminiLiveBridge optional acp websockets extra requirement
---

# MCP Implementation Limitations

<!-- truth: start -->
- Default `MCPSessionStore`, `MCPTaskStore`, `SseStreamBroker`, and `A2ATaskStore` store state in per-process memory when `cache_url` is unset; multi-worker sharing requires `MCPConfig(cache_url=...)` (`CacheMCPSessionStore` over `AsyncCacheStore`, `CacheMCPTaskStore`, `CacheSseStreamBroker`) or `A2AConfig(cache_url=...)` (`CacheA2ATaskStore`, cache-backed `PushNotificationDispatcher`, `CacheSseStreamBroker`) [^mcp-sessions] [^mcp-tasks] [^a2a-task-cache] [^a2a-push].
- `CacheSseStreamBroker` keeps each session's replay log in `SyncCacheStore` as one slot per frame: `h:{session_id}` holds `"{epoch}:{seq}"` and `f:{session_id}:{epoch}:{seq}` holds one MessagePack record, claimed with `add` so concurrent workers never overwrite each other. A frame the store refuses (an SHM value exceeding the segment's configured `max_value_bytes`, defaulting to `65536` bytes with the `4 MiB` overflow ring arena on `SyncCacheStore`/`AsyncCacheStore`), a full writer queue, or a store error leaves a one-byte tombstone, and a lost head starts a new epoch. Resuming across a tombstone, an evicted slot, or an old epoch is a gap: `follow` raises `SseReplayGapError`, `open_stream` sends one `event: resync` frame, and `replay_after_checked` returns `None`. Stores outside `memory` and `shm` are written by the `vtb-sse-replay-writer` thread, so another worker sees a frame once that thread stores it. Live fan-out to an open stream stays local to the worker holding it; other workers' frames arrive only on resume with `Last-Event-ID`. Object-store schemes implement `add` as a read then a write, so two workers can claim one slot there [^mcp-sse].
- Distributed cache-backed stores accept `vertebra.cache` URL schemes (`memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, and object-store schemes `s3://`, `gs://`, `az://`, `r2://`, `oci://`, `file://`); SQL schemes are outside `vertebra.cache` [^mcp-sessions] [^a2a-task-cache].
- `MCPClient` defaults to stateless MCP 2026-07-28. It selects session initialization with `mode: "session"` or through the opt-in discovery probe. The bridge owns the extra GET session relay. [^mcp-ts-client].
- Native `App` routes constructed via `AgentPlugin.mount_native` supply headers without socket peer addresses, so `MtlsIdentitySource` refuses header identity on header-only native paths [^mcp-identity] [^agent-plugin].
- When `MCPConfig.continuation` is unset and a tool triggers MRTR confirmation/elicitation, `MCPCore` falls back to a process-local ephemeral `MRTRManager` (logging a warning once) bounded by `MCPConfig.confirmation_timeout_seconds` (default `120.0 s`); multi-worker confirmation or elicitation deployments must configure a shared `MCPConfig.continuation` backend.
- `CacheMRTRStore` rejects combined L1+L2 `AsyncCacheStore` instances with `ImproperConfigurationError`, prefers atomic `getdel`/`pop` consumption, and constructs its `anyio.Lock` lazily [^mcp-mrtr].
- `mcp/skills.py` populates wire dictionaries with `wire.setdefault(...)` so first-defined keys are preserved, and `agent_to_a2a` always advertises `HTTP+JSON` (`A2AConfig` exposes no `enable_rest` toggle) [^mcp-skills] [^a2a-config].
- `ACPMount` keeps Streamable HTTP opt-in (`ACPConfig.enable_http_transport=False`, default `426 Upgrade Required`) until the ACP Streamable HTTP RFD is finalized; HTTP session state is process-local unless backed by a shared session store [^acp-http-routes].
- `OAuthProxy` stores registered clients, authorization codes, and opaque proxy tokens in process-local memory by default, and JWT proxy token signing requires the optional `vertebra-core[oauth]` (`pyjwt[crypto]`) extra [^mcp-oauth-proxy].
- `GeminiLiveBridge` and `ACPClient.from_websocket` require the optional `vertebra-core[acp]` (`websockets>=15.0`) extra for outbound WebSocket connections; offline unit tests inject fake upstream transports [^gemini-live-bridge].
- The `--runtime web` AI Studio export's frontend opens an `ACPClient` WebSocket to `/api/acp`, but the generated `server.ts` relays `/api/acp` and `/api/mcp` to `VERTEBRA_URL` with plain HTTP `fetch` and handles no WebSocket upgrade, so the ACP status stays in preview mode; the Python runtime export serves ACP from the Vertebra app itself [^aistudio-exporter].
<!-- truth: end -->

## Scope & Operational Notes

- Multi-worker deployments running session `2025-03-26` / `2025-06-18` / `2025-11-25` clients without `cache_url` require sticky single-worker routing or stateless `2026-07-28` clients (`subscriptions/listen`) because default `MCPSessionStore` and `SseStreamBroker` replay buffers are process-local [^mcp-sessions].
- For verified Google Cloud proxy authentication across both native `App` and host adapters, configure `IapIdentitySource` (`vertebra-core[iap]`), which validates ES256 JWT assertions without requiring socket peer CIDR matching; plain `x-goog-authenticated-user-email` headers are never trusted [^mcp-identity].

Current protocol capabilities and extensions are documented in [Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols](mcp-and-a2a-protocol-harness.md).

## Deployment boundaries

Shared MCP continuations require a shared signing key and atomically consumed request state. The Tasks binding currently exposes polling, input updates and cancellation. Events delivers authorized polls. Configure explicit allowed authorities on local MCP listeners. Python OAuth grants use an application-configured HTTPS issuer and resource. Browser and TypeScript integrations obtain scoped bearer tokens through an injected provider.

[^mcp-sessions]: `src/py/vertebra/agent/mcp/sessions.py::MCPSessionStore` — Per-process and `CacheMCPSessionStore` MCP session stores.
[^mcp-tasks]: `src/py/vertebra/agent/mcp/tasks.py::CacheMCPTaskStore` — `SyncCacheStore`-backed distributed MCP task store.
[^mcp-sse]: `src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker` — SSE replay broker with per-frame `SyncCacheStore` slots.
[^a2a-task-cache]: `src/py/vertebra/agent/a2a/task_cache.py::CacheA2ATaskStore` — `SyncCacheStore`-backed A2A task store.
[^a2a-push]: `src/py/vertebra/agent/a2a/push.py::PushNotificationDispatcher` — Background A2A webhook dispatcher.
[^mcp-ts-client]: `src/ts/vertebra-client/src/agent/mcp.ts::MCPClient` — Stateless MCP `2026-07-28` TypeScript client SDK.
[^mcp-identity]: `src/py/vertebra/agent/core/identity.py::MtlsIdentitySource` — Immediate-peer proxy policy.
[^agent-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin.mount_native` — Header-only native context forwarding.
[^mcp-mrtr]: `src/py/vertebra/agent/mcp/mrtr.py::CacheMRTRStore` — Cache-backed MRTR store rejecting combined L1+L2 `AsyncCacheStore` instances.
[^mcp-skills]: `src/py/vertebra/agent/mcp/skills.py` — MCP skill wire metadata assembly preserving first-defined keys.
[^a2a-config]: `src/py/vertebra/agent/a2a/config.py::A2AConfig` — A2A configuration advertising `HTTP+JSON` unconditionally.
[^acp-http-routes]: `src/py/vertebra/agent/acp/routes.py::ACPMount` — Opt-in ACP Streamable HTTP profile and per-session capability tokens.
[^mcp-oauth-proxy]: `src/py/vertebra/agent/mcp/oauth_proxy.py::OAuthProxy` — `OAuthProxy` process-local defaults and optional `oauth` extra for PyJWT signing.
[^aistudio-exporter]: `src/py/vertebra/agent/aistudio/exporter.py::export_aistudio_app` — Generated web `server.ts` proxies ACP and MCP over HTTP `fetch` only.
[^gemini-live-bridge]: `src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge` — `GeminiLiveBridge` optional `acp` extra requirement for live upstream sockets.
