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
- by: agent:executor
  at: "2026-12-23T01:38:00Z"
  commit: "ff41021a5"
- by: agent:executor
  at: "2026-12-20T20:55:00Z"
  commit: "712f80c60"
- by: agent:bb-executor
  at: "2026-12-17T01:45:00Z"
  commit: 5adf4c459
- by: agent:flow-learn
  at: "2026-12-12T01:56:52Z"
  commit: 565e5a797
- by: agent:flow-executor
  at: "2026-12-11T01:29:13Z"
  commit: f4cfa81b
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
- id: mcp-tasks-handlers
  resource: repo:src/py/vertebra/agent/mcp/_core/tasks.py::TaskHandlers
  title: MCP Tasks RPC handlers, flat 2025-11-25 Task mapping, and tasks/result wait
- id: mcp-lifecycle
  resource: repo:src/py/vertebra/agent/mcp/_core/lifecycle.py::LifecycleHandlers
  title: MCP capability negotiation, tasks advertisement, and version gating
- id: mcp-tools-core
  resource: repo:src/py/vertebra/agent/mcp/_core/tools.py::ToolHandlers
  title: MCP tools/list execution.taskSupport and tools/call params.task handling
- id: mcp-models
  resource: repo:src/py/vertebra/agent/mcp/models.py::SESSION_ONLY_METHODS
  title: MCPConfig.session_task_dialect and session-only RPC method list
- id: mcp-client-http
  resource: repo:src/py/vertebra/agent/mcp/client/http.py::MCPStreamableHttpClient
  title: MCP Streamable HTTP client with long-read tasks/result and pollInterval handling
- id: mcp-stdio-bridge
  resource: repo:src/py/vertebra/agent/mcp/stdio_bridge.py::PooledBridgeTransport
  title: MCP stdio-to-HTTP relay with long-read tasks/result client routing
- id: mcp-sse
  resource: repo:src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker
  title: SSE replay broker with per-frame SyncCacheStore slots and shared-log polling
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
- id: identity-sources
  resource: repo:src/py/vertebra/agent/core/identity.py::TokenInfoIdentitySource
  title: Opaque OAuth 2.0 Bearer identity source backed by TokenInfoVerifier
- id: composite-identity
  resource: repo:src/py/vertebra/agent/core/identity.py::CompositeIdentitySource
  title: Ordered multi-source identity resolver returning the first authenticated caller
- id: request-path-audience
  resource: repo:src/py/vertebra/framework/security/config.py::RequestPathAudience
  title: Strict HTTPS origin plus raw_path audience resolver
- id: mcp-routes
  resource: repo:src/py/vertebra/agent/mcp/routes.py::MCPHttpHandler
  title: MCP native, ASGI, and WSGI raw_path forwarding
- id: a2a-routes
  resource: repo:src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler
  title: A2A scope raw_path extraction and identity forwarding
- id: litestar-agent
  resource: repo:src/py/vertebra/extensions/litestar/agent.py::_scope_with_path
  title: Litestar request scope path fallback for MCP and A2A mounts
- id: agent-plugin
  resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin.mount_native
  title: Header-only native context construction without peer socket address
- id: mcp-mrtr
  resource: repo:src/py/vertebra/agent/mcp/mrtr.py::CacheMRTRStore
  title: SyncCacheStore- and AsyncCacheStore-backed MRTR continuation store
- id: mcp-skills
  resource: repo:src/py/vertebra/agent/mcp/skills.py::export_skill_zips
  title: MCP skill wire metadata, exclude_skills filtering, and bounded zip archive exporter
- id: a2a-config
  resource: repo:src/py/vertebra/agent/a2a/config.py::A2AConfig
  title: A2A configuration including enable_rest REST binding toggle
- id: acp-http-routes
  resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
  title: Opt-in ACP Streamable HTTP profile and cache_url-backed shared sessions
- id: mcp-oauth-proxy
  resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthProxy
  title: OAuthProxy memory or cache persistence and optional oauth extra for PyJWT signing
- id: gemini-live-bridge
  resource: repo:src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge
  title: GeminiLiveBridge optional acp websockets extra requirement
- id: mcp-core-service
  resource: repo:src/py/vertebra/agent/mcp/service.py::MCPCore
  title: MCPCore stream broker selection and continuation wiring
- id: cache-object-store
  resource: repo:src/py/vertebra/cache/backends.py
  title: Atomic object-store conditional create via if_not_exists and if_match
- id: mcp-tokeninfo-verifier
  resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/verifiers.py::TokenInfoVerifier
  title: Opaque OAuth 2.0 /tokeninfo and Bearer /userinfo verifier
---

# MCP Implementation Limitations

<!-- truth: start -->
- Default `MCPSessionStore`, `MCPTaskStore`, `SseStreamBroker`, and `A2ATaskStore` store state in per-process memory when `cache_url` is unset; multi-worker sharing requires `MCPConfig(cache_url=...)` (`CacheMCPSessionStore`, `CacheMCPTaskStore`, `HubStreamBroker` or `CacheSseStreamBroker`) or `A2AConfig(cache_url=...)` (`CacheA2ATaskStore`, cache-backed `PushNotificationDispatcher`, `HubStreamBroker` or `CacheSseStreamBroker`) [^mcp-sessions] [^mcp-tasks] [^a2a-task-cache] [^a2a-push] [^mcp-core-service].
- `CacheSseStreamBroker` stores each session's replay log in `SyncCacheStore` (`h:{session_id}` and `f:{session_id}:{epoch}:{seq}`), relays remote frames to open streams via an adaptive shared-log poller (`poll_interval_min_s`..`poll_interval_max_s`), and uses the `vtb-sse-replay-writer` thread for schemes outside `memory` and `shm`; native `MCPCore` mounts use `HubStreamBroker` when the ingress transport is ready, while ASGI, framework, stdio, and non-Redis `cache_url` paths use `CacheSseStreamBroker` [^mcp-sse] [^mcp-core-service].
- `CacheSseStreamBroker` writes a one-byte tombstone on refused/oversized frames (such as exceeding SHM `max_value_bytes`), full writer queues (`max_pending_writes`), or store errors, so resuming across a tombstone, evicted slot, or prior epoch triggers `SseReplayGapError` / `event: resync` / `None`; object-store cache backends reserve slots atomically via conditional `put(..., if_not_exists=True)` and `if_match=etag` reclaim [^mcp-sse] [^cache-object-store].
- Distributed cache-backed stores accept `vertebra.cache` URL schemes (`memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, object-store schemes `s3://`, `gs://`, `az://`, `r2://`, `oci://`, `file://`, and SQL schemes `sqlite(3)://`, `postgres(ql)://`, `mysql://`, `mariadb://`, `mssql://`, `oracle://`, `duckdb://`) [^mcp-sessions] [^a2a-task-cache].
- `MCPClient` defaults to stateless MCP `2026-07-28`, selecting session initialization with `mode: "session"` or through the opt-in discovery probe; the bridge owns the extra GET session relay [^mcp-ts-client].
- MCP `2025-11-25` session mode enables Tasks support when `MCPConfig.session_task_dialect` and `task_store.config.enabled` are true: `tools/list` emits `execution.taskSupport`, `tools/call` accepts top-level `params.task`, `capabilities["tasks"]` is advertised (`list`, `cancel`, and `requests.tools.call`), `TaskHandlers._task_to_dict` returns the flat `Task` shape (`taskId`, `status`, `createdAt`, `lastUpdatedAt`, `ttl`, `pollInterval`, optional `statusMessage`), tool `isError=True` maps to `"failed"`, and `tasks/result` waits for terminal completion while remaining in `SESSION_ONLY_METHODS` (`-32601` / HTTP `404` on `2026-07-28`) [^mcp-tasks-handlers] [^mcp-lifecycle] [^mcp-tools-core] [^mcp-models].
- `MCPStreamableHttpClient.get_task_result` uses a long-read client when `timeout_s` is omitted, `poll_task` accepts both `pollIntervalMs` and `2025-11-25` `pollInterval`, and `PooledBridgeTransport` switches owned clients to the long-read client for `tasks/result` [^mcp-client-http] [^mcp-stdio-bridge].
- `TokenInfoVerifier` validates opaque OAuth 2.0 tokens via `POST` `application/x-www-form-urlencoded` `/tokeninfo` (`use_bearer_header=False`) or `GET` Bearer `/userinfo` (`use_bearer_header=True`); `TokenInfoIdentitySource` adapts it to `IdentitySource` / `AsyncIdentitySource`, and `CompositeIdentitySource` chains sources in order, returning the first authenticated caller [^mcp-tokeninfo-verifier] [^identity-sources] [^composite-identity].
- `MCPHttpHandler`, `AsgiMCPApp`, `WsgiMCPApp`, `A2AHttpHandler`, and Litestar mounts (`_scope_with_path`) forward wire `raw_path` (falling back to `path`) into `IdentityRequest` so `RequestPathAudience` joins strict HTTPS origins with the request path without consulting `Host` or forwarded headers [^mcp-routes] [^a2a-routes] [^litestar-agent] [^request-path-audience].
- Native `App` routes constructed via `AgentPlugin.mount_native` build `AgentContext.from_headers` without socket peer addresses, so `MtlsIdentitySource` refuses header identity on header-only native paths [^mcp-identity] [^agent-plugin].
- When `MCPConfig.continuation` is unset and `MCPConfig.cache_url` is configured, `MCPCore` auto-wires `CacheMRTRStore` over `AsyncCacheStore` (logging a warning once and generating a process-local signing key if `MCPConfig.continuation_signing_key` is omitted); when both `continuation` and `cache_url` are unset, `MCPCore` falls back to a process-local ephemeral `MRTRManager` bounded by `MCPConfig.confirmation_timeout_seconds` (default `120.0 s`) [^mcp-mrtr] [^mcp-core-service].
- `CacheMRTRStore` supports both `SyncCacheStore` and `AsyncCacheStore` (including combined L1+L2 `AsyncCacheStore`) using atomic `add` consumption markers, while `RedisMRTRStore` requires a Redis client implementing `getdel` or `eval` [^mcp-mrtr].
- `mcp/skills.py` preserves first-defined keys with `wire.setdefault(...)`, enforces `exclude_skills` filtering on `MCPSkillsConfig` and `FilesystemSkillSource`, and bounds `export_skill_zips` archives (name `1`–`64` lowercase alphanumeric+hyphens matching `^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$`, description `<= 1024` chars, `SKILL.md <= 500_000` chars, `1`–`100` files, archive `<= 1_048_576` bytes, no symlinks); `A2AConfig.enable_rest` (default `True`) controls whether the `HTTP+JSON` REST binding is mounted and advertised [^mcp-skills] [^a2a-config].
- `ACPMount` keeps Streamable HTTP opt-in (`ACPConfig.enable_http_transport=False`, returning `426 Upgrade Required`) until the ACP Streamable HTTP RFD is finalized; setting `ACPConfig.cache_url` shares HTTP sessions (`AsyncCacheStore`) and SSE replay (`CacheSseStreamBroker`), while leaving `cache_url` unset keeps them process-local [^acp-http-routes].
- `OAuthProxy` defaults to process-local memory when neither `OAuthProxyConfig.cache_url` nor `cache_store` is supplied; JWT proxy token signing requires the optional `vertebra-core[oauth]` (`pyjwt[crypto]`) extra [^mcp-oauth-proxy].
- `GeminiLiveBridge` and `ACPClient.from_websocket` require the optional `vertebra-core[acp]` (`websockets>=15.0`) extra for outbound WebSocket connections; offline unit tests inject fake upstream transports [^gemini-live-bridge].
- `MCPCore` bounds active streams per session, propagates `request_ctx.response_status = 500` on `ToolCallOutput(isError=True)` and `outputSchema` validation failures so `SQLSpecPlugin` rolls back active transactions, honors `Last-Event-ID` replay cursors, preserves full proxy responses without truncation, avoids stdio transport deadlocks, and enforces `address_policy="public"` and path containment across `mcp/openapi.py`, `bridges/a2a.py`, `acp/service.py`, `cli/ai/models.py`, and `aistudio/exporter.py` [^mcp-core-service].
<!-- truth: end -->

## Scope & Operational Notes

- Multi-worker deployments running session `2025-03-26` / `2025-06-18` / `2025-11-25` clients without `cache_url` require sticky single-worker routing or stateless `2026-07-28` clients (`subscriptions/listen`) because default `MCPSessionStore` and `SseStreamBroker` replay buffers are process-local [^mcp-sessions].
- For verified Google Cloud proxy authentication across both native `App` and host adapters, configure `IapIdentitySource` (`vertebra-core[iap]`), which validates ES256 JWT assertions without requiring socket peer CIDR matching; plain `x-goog-authenticated-user-email` headers are never trusted [^mcp-identity].
- `TasksBinding` (2026-07-28 MCP Tasks schema) remains polling-only [^mcp-core-service]. `subscriptions/listen` acknowledges `taskIds` only when no `TasksBinding` is registered (`task_binding is None`). `MCPCore` registers a status listener on both owned and caller-supplied task stores through `MCPTaskStore.add_status_listener`, and removes it with `remove_status_listener` on `aclose()`. `MCPTaskStore._emit_status` fires once per created or committed task record, including `require_input`, and skips no-op `complete` and `fail` calls.
- On `2025-11-25` sessions, `TaskHandlers._commit_task_tool_output` maps `isError=True` tool outputs to task status `"failed"` while retaining the original result payload so `tasks/result` returns it with `io.modelcontextprotocol/related-task` metadata; on `2026-07-28`, `tasks/result` stays in `SESSION_ONLY_METHODS` and returns `-32601` (HTTP `404`) [^mcp-tasks-handlers] [^mcp-models].
- `FilesystemSkillSource` skips both dot-prefixed subdirectories (including `.well-known/`) and dot-prefixed files [^mcp-skills]. On POSIX, it uses `O_PATH` on Linux or `O_SEARCH` on macOS and BSD. Platforms with neither flag can raise `PermissionError` on execute-only `0711` ancestors when `root=None`.
- `export_skill_zips` stages and compresses all selected skills in memory before writing any `<name>.zip` atomically, so any bound violation or symlink check failure leaves the destination directory untouched; source `SKILL.md` reads are capped at `_EXPORT_SOURCE_MAX_SKILL_MD_BYTES` (`2_097_152` bytes) prior to frontmatter parsing [^mcp-skills].
- `MultiServerMCPTransport` and `ProxyDispatcher` run upstream calls in a `TaskGroup`, so two or more concurrent upstream failures raise `ExceptionGroup`. `MultiServerMCPTransport` defaults `page_size` to `None` to return all items. It keeps a bounded LRU of 32 pagination snapshots keyed by `(field, token)` with opaque `<16-hex>.<offset_cursor>` cursors. Unpaginated calls leave active snapshots intact, and snapshot insertion is skipped after `aclose()`.
- `OAuthProxy` acquires a cross-process `:refreshing` claim with a 16-byte owner token whenever both `upstream_refresh_token` and `upstream_expires_at` are set, with `claim_ttl` clamped between 1 and 60 seconds [^mcp-oauth-proxy]. It bounds the upstream refresh call with `fail_after` using a budget of `claim_ttl - min(5.0, claim_ttl * 0.25)`. Because the cache store has no atomic compare-and-delete, `OAuthProxy` deletes the claim only when the stored token still matches and before `claim_ttl - min(1.0, claim_ttl * 0.1)`. An upstream refresh failure, including HTTP 4xx, releases the claim without consuming the proxy refresh token.
- `ACPConnection` drops incoming notifications with a warning when its bounded notification queue is full instead of blocking the reader loop. `SQLSpecACPSessionIndex` supports SQLite, PostgreSQL, DuckDB, CockroachDB, and Spanner PostgreSQL only.
- `TokenInfoVerifier` lazily constructs its default `SyncHttpClient` with `address_policy="private"` (rather than `"any"`) when `allow_insecure_localhost=True` to match `_build_requester` and keep link-local metadata endpoints (`169.254.169.254`) blocked; `verify_token_sync` rejects awaitable `dns_resolver` callables, and `TokenInfoVerifier` does not yet expose a `close()` method for the lazily created native client [^mcp-tokeninfo-verifier].
- `TokenInfoVerifier._validate_document` parses numeric string `exp` values during validation without overwriting `principal.claims["exp"]`, whereas `MCPAuthPolicy._verified` calls `_expiry(principal)`, which accepts only `int`/`float` (non-`bool`) and rejects string `exp` claims with `401` [^mcp-tokeninfo-verifier].
- `validate_mcp_readiness` validates `OpaqueTokenVerifier.endpoint` through `_check_https_url` (`allow_loopback_http=False`), so `http://localhost` and `http://127.0.0.1` endpoints emit `oauth.non_https_endpoint` even when `TokenInfoVerifier(allow_insecure_localhost=True)` allows them [^mcp-tokeninfo-verifier].
- Unauthenticated `GET /v1/card` (A2A 0.3 HTTP+JSON) returns HTTP `500` (`INTERNAL_ERROR`) instead of `401`/`403` because `A2AService.get_extended_agent_card` raises `JSONRPCException(code=-32000)` [^a2a-routes].
- `httpx` / `TestClient` folds duplicate request headers into one comma-separated entry before invoking ASGI apps, so `_mount_litestar_a2a`'s `headers.duplicates` combining branch for `a2a-extensions` and `x-a2a-extensions` (and duplicate `a2a-version` rejection via `LoweredHeaders.duplicates`) requires direct ASGI scope header tuples to test; the workspace environment currently installs `litestar-mcp` `0.24.0`, so `0.26.0` `_dynamic_handlers` collision handling is verified via a subclass setting `_dynamic_handlers` [^litestar-agent].

Current protocol capabilities and extensions are documented in [Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols](mcp-and-a2a-protocol-harness.md).

## Deployment boundaries

Shared MCP continuations require a shared signing key and atomically consumed request state. The `2026-07-28` Tasks binding exposes polling, input updates, and cancellation (with `tasks/result` returning `-32601` / HTTP `404`), while `2025-11-25` session mode advertises `capabilities["tasks"]` and serves `tasks/result` long-read waiting. Events delivers authorized polls and push streams (`events/poll`, `events/subscribe`, `events/unsubscribe`, `events/stream`); in-memory push subscriptions and active SSE pumps are process-local. Configure explicit allowed authorities on local MCP listeners. Python OAuth grants use an application-configured HTTPS issuer and resource. Browser and TypeScript integrations obtain scoped bearer tokens through an injected provider.
