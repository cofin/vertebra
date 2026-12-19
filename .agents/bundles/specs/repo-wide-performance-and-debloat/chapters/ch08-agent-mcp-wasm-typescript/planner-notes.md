# Planner Notes: ch08-agent-mcp-wasm-typescript

## Files Written

- `spec.md`
- `tasks/t01-agent-workflow-and-core-hotpaths.md`
- `tasks/t02-agent-sessions-acp-live-locks-and-dedup.md`
- `tasks/t03-mcp-core-streams-lifecycle-and-routes.md`
- `tasks/t04-mcp-proxy-client-transports-and-auth.md`
- `tasks/t05-mcp-oauth-mrtr-openapi-skills-and-cleanup.md`
- `tasks/t06-python-wasm-sandbox-caching-and-abi.md`
- `tasks/t07-ts-webmcp-wasm-arrow-sse-and-transports.md`
- `tasks/t08-ts-framework-adapters-and-shared-controllers.md`
- `tasks/t09-okf-knowledge-present-tense-sync.md`
- `tasks/t10-release-and-freethreaded-benchmark-gate.md`

## Task Summaries

- `ch08:t01` — Index workflow DAG frames (`latest_by_node`) with structural sharing (+30–60%), isolate concurrent `live_room` and cancellation CAS cleanup, cache `GuardChain`/`Tool`/`MtlsIdentitySource`/`IapIdentitySource` reflection and keys, fix `SseFrame.encode` double UTF-8/`id:`, and bound/pipeline `HubStreamBroker` Redis flushes.
- `ch08:t02` — Collapse `agent/sessions/sql.py` `load_state` to 1 `SELECT` with version/hash CAS, convert `SQLSpecACPSessionIndex.put` to atomic upsert + index and `KVACPSessionIndex.put` to O(1), add lazy `ACPProxyMount`/`GeminiLiveBridge` pre-checks, add TTL eviction (`acp/routes.py`), bound `acp/connection.py` channel, shield `finally:` RPCs (`acp/service.py`, `bridges/acp.py`), add `3.14t` locks on `OrderedDict`s/lazy clients, and trim `-1,650` to `-2,050` non-MCP LOC (depends on `ch01:t08`).
- `ch08:t03` — Enforce `max_streams_per_owner` (503) and fix lazy-SSE orphan/header/redaction bugs in `mcp/_core/streams.py`, isolate per-item `AgentContext` in batch `TaskGroup` and compile middleware once in `mcp/_core/lifecycle.py`, honor `taskIds`/`resourceUris` and remove cap TOCTOU in `mcp/_core/subscriptions.py`, single-decode MCP POST routes and skip unused lazy-SSE, cache tool `di_bindings`, and deduplicate `MCPServer.as_asgi()` (depends on `ch01:t08`).
- `ch08:t04` — Parse SSE `id:` for `Last-Event-ID` and non-blocking GET SSE requests in `mcp/client/{models,http}.py`, fix 50-item local proxy truncation with `TaskGroup` fan-out, direct `_CoreProxyBackend._rpc`, and `_merge_catalog()`, resolve `transports/stdio.py` callback deadlock and `multi.py` cursor pagination, extract `_MCPTransportMethodsMixin`, and lock `MCPAuthPolicy`/`MCPTokenProvider` on `3.14t`.
- `ch08:t05` — Remove O(N) `OAuthProxy._prune_expired` under lock and redundant OS DNS offloads (`oauth_proxy/proxy.py`, `openapi.py`), offload remote sync stores and fix grant-burn order in `mrtr.py`, harden `skills.py`/`transforms.py`/`validator.py`, and eliminate pervasive `copy.deepcopy` across MCP modules to reach `-1,730` to `-2,470` total MCP LOC saved (depends on `ch01:t08`).
- `ch08:t06` — Fix Python WASM generic `return_type` crash, freeze `WASMSandboxPolicy.env_vars`, enforce `table_elements`, default WASI preopens read-only, add host lock, share `Engine` + cache `InstancePre`/configured `component.Linker` (~1.8x), add idle-grace `_EpochTicker`, add `owned-v1` core ABI parity, and deduplicate `call_json`/`call_msgpack`.
- `ch08:t07` — Switch `webmcp.ts` from `./agent/index` to `./agent/mcp` (-75 KB `dist/webmcp.js`) with additive `./agent/*` subpaths, harden `wasm.ts`, `client/client.ts`, `sse_events.ts`, `query_cache.ts`, `arrow.ts`, `acp/{http_transport,reverse_rpc,ws_transport}.ts`, `vite/index.ts`, `apex/index.ts`, `sse.ts`, and `websocket.ts`, and extract `internal/route_path.ts`.
- `ch08:t08` — Remove React 19 `useQuery` `useMemo` side effects, fix Angular `injectMutation` concurrent controller race, and extract `internal/query_controller.ts` across Vue, Svelte, and Angular (`-30–36%` locally; `-830` to `-1,100` TS LOC total; depends on `ch08:t07`).
- `ch08:t09` — Sync nine architecture, data, extensions, agent, and frontend OKF knowledge chapters from root `spec.md` §3 in present tense and validate with `flow okf validate --strict --json`.
- `ch08:t10` — Run final cross-stack release (`make build`) and `.venv-ft` (`make bench-ft` + GIL tests) benchmark verification gate against `ch01:t01` baselines, verify `dist/webmcp.js` size savings, and sync `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`.

## Root Spec Issues

- Root `spec.md` §5 ("Chapter Recovery Checkpoints", line 253) cites `cd src/ts/vertebra-client && bun run check && bun run typecheck && bun run test`, but `src/ts/vertebra-client/package.json` defines `lint` (`biome check .`), `typecheck`, `test`, and `build` with no `check` script. `ch08` uses `bun run lint && bun run typecheck && bun run test`; root `spec.md` §5 should be updated from `bun run check` to `bun run lint`.

## Open Questions

None
