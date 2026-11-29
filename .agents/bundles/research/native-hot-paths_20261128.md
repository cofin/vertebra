---
type: Research
title: Branch Hot-Path and Naming Review
description: Verified performance, Rust-boundary, correctness, and naming findings for the agent, MCP, A2A, realtime, asset, sidecar, and client changes on feat/agents-update.
status: stable
state: open
promoted_to: null
tags:
  - performance
  - rust-boundary
  - naming
  - agent
generated:
  by: flow-review
  at: "2026-11-28T00:00:00Z"
verified:
  - by: agent:performance-reviewer
    at: "2026-11-28T00:00:00Z"
    commit: dd43135e
sources:
  - id: review-range
    resource: src/py/vertebra/agent/__init__.py
    title: Agent package entry point for the reviewed range 627c6942..dd43135e
  - id: rust-sse
    resource: src/rs/vertebra-http/src/sse.rs::SseHub
    title: Rust SSE hub, topic buffer, and event encoder
  - id: rust-discovery
    resource: src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
    title: Rust well-known discovery document cache
  - id: rust-ws
    resource: src/rs/vertebra-http/src/ws_mount.rs
    title: Rust WebSocket mount and pub/sub data plane
---

# Branch Hot-Path and Naming Review

<!-- truth: start -->
The reviewed range adds agent, MCP, A2A, realtime-auth, asset-isolation, sidecar, and client features whose per-request, per-frame, and per-token paths run in Python. Rust already owns an SSE hub, a discovery cache, a WebSocket data plane, and `reqwest`, and none of them serve these features. Timings come from micro-benchmarks on a debug extension under CPython 3.12 and are relative. Findings marked SUSPECTED are not reproduced.[^review-range]
<!-- truth: end -->

## 1. Decisions That Bind Every Chapter

- Hot paths are per request, per frame, and per token. They belong in Rust, with Python holding orchestration and authorization.
- Outbound HTTP is native first. Where Python must hold a client it uses `httpx2`; `httpx` is removed.
- Names state the domain role. `legacy`, `fallback`, `compat`, and `modern` are not used for supported protocol versions.
- Renames are clean breaks with no aliases, per `PY-07`.

## 2. Naming (ch01)

| Current | Replacement |
| --- | --- |
| `MCP_FALLBACK_SESSION_VERSION` | `MCP_SESSION_PROTOCOL_VERSION` |
| `LEGACY_PROTOCOL_VERSIONS`, TS `MCP_LEGACY_VERSIONS` | `SESSION_PROTOCOL_VERSIONS`, `MCP_SESSION_VERSIONS` |
| `MCPMode` and TS `McpMode` values `"modern"`, `"legacy"` | `"stateless"`, `"session"` (`"auto"` stays) |
| `self._legacy`, TS `legacy` in MCP clients | `_session_mode`, `sessionMode` |
| `LEGACY_NAME_FIELDS`, `LEGACY_ONLY_METHODS`, TS `LEGACY_MCP_NAMES` | `SESSION_NAME_FIELDS`, `SESSION_ONLY_METHODS`, `MCP_SESSION_NAMES` |
| `decode_legacy_mcp_header_value` | `decode_session_header_value` |
| `legacy_task_dialect`, `_legacy_tasks_admitted` | `session_task_dialect`, `_session_tasks_admitted` |
| `can_read_legacy_resource`, `can_view_legacy_skill`, `_legacy_skills`, `_legacy_skill_subscribers`, `_legacy_skill_cleanup_at` | `can_read_slug_resource`, `can_view_slug_skill`, `_slug_skills`, `_session_skill_subscribers`, `_session_skill_cleanup_at` |
| `_EXTENSION_COMPAT_METHODS` | `_EXTENSION_OWNABLE_METHODS` |
| A2A dialect `"legacy"` (Python `bridges/mcp.py`, TS client) | `"0.3"` |
| A2A `legacy_path`, `_legacy_path`, `_handle_legacy`, `_legacy_message`, `legacy_card`, `a2a_legacy_only`, `compatibility=` keyword, `_LEGACY_MEDIA_TYPES`, TS `A2A_LEGACY_METHODS` | `v03_path`, `_v03_path`, `_handle_v03`, `_v03_message`, `v03_card`, `a2a_v03_only`, `v03=`, `_V03_MEDIA_TYPES`, `A2A_V03_METHODS` |
| `_LEGACY_SERVER_ENV` (`build/packaging/standalone.py`) | `_EMBEDDED_SERVER_ENV` |
| `_LEGACY_TARGETS` (`cli/build.py`) | `_SCOPE_TARGETS` |
| `legacy_cost` (`telemetry/otel.py`) | `usd_decimal`, or remove the branch when only `CostTable` remains |
| `build/_fallback.py` | `build/_vite.py` (module docstring names the Vite subprocess manager) |
| `local old`/`modern`/`legacy` wording in docstrings, error messages, tests, and `docs/**` for the above | The version or mode name |

Kept as is: `spa_fallback` and `accepts_spa_fallback` (standard term), `allow_fallbacks` (OpenRouter wire field), `OpenAICompatibleProvider` (industry term), `hyper_util::client::legacy` (upstream path).

## 3. SSE Framing and Broker (ch02)

- `agent/core/sse.py:43` `SseFrame.encode` uses `str.splitlines()`, which splits on U+2028, U+2029, U+0085, `\x0b`, `\x0c`, and `\x1c`–`\x1e`. A JSON payload holding one arrives as two `data:` lines and fails to parse. CONFIRMED, reproduced.
- `sse.py:230-239` Last-Event-ID replay pushes into a 128-slot memory stream and stops on `WouldBlock`; 499 retained frames deliver 128 with no signal. `publish` (`:183-184`) drops live frames for a full subscriber. CONFIRMED.
- Framing path is dict → JSON bytes → `str` → `SseFrame` → `splitlines` → f-strings → bytes. Bytes concatenation is about twice as fast on small frames and 16 times on a 20 KB final frame (`mcp/service.py:1353-1359`).
- `CacheSseStreamBroker.publish` (`sse.py:373-381`, `:435-449`, `:470-474`) reads, decodes, re-encodes, and writes the whole replay list per frame with synchronous cache I/O on the event loop: 114 µs at replay 10, 684 µs at 1024. The read-modify-write is not atomic across workers.
- `SseStreamBroker` mutates `_subscribers` and `_buffers` with no lock and calls `send_nowait` from whichever loop finishes the work. SUSPECTED unsafe across `EventLoopPool` loops and free-threaded builds.
- Event ids `mcp-evt-N` come from a per-process counter (`mcp/service.py:444-446`); two workers on one replay cache emit the same ids. SUSPECTED.

## 4. MCP Request Path (ch03)

Baseline `MCPCore.handle` with 40 tools: `tools/call` 59 µs, `tools/list` 110 µs, `server/discover` 35 µs.

1. `mcp/skills_binding.py:209-269` rebuilds every skill package per skills request, `skill://` read, and listener check: 0.5–3.9 ms at 20 skills × 11 files. In-memory skills re-run PyYAML per call. Cache per catalog generation through `SkillCatalog.add_listener`; parse frontmatter at load.
2. `mcp/client.py:313-315` and `agent/bridges/mcp.py:85-87` build a client per outbound call (4.7 ms before the handshake). Hold one pooled client per instance.
3. `agent/core/jsonrpc.py:252-258` runs `inspect.signature` per dispatch (6.8 µs). Same pattern at `mcp/service.py:1425`, `:2997`, `mcp/skills.py:676-691`. Compute an invoke plan at registration.
4. `mcp/service.py:1086` calls `registry.etag()` on every POST; `SchemaDigestCache.combined_etag` (`src/rs/vertebra-py/src/agent.rs:131-143`) walks the whole map: 282 µs at 2000 tools. Maintain the digest on `put`; call it only in cacheable branches.
5. `mcp/service.py:2059-2088`, `:732-739`, `:1132-1146`, `mcp/registry.py:136-145`, `:189-211`: list endpoints rebuild and encode twice, and answer 304 after building. `_combined_prompts_map` builds a closure per skill per `prompts/get`. Cache projected page bytes per visibility key; decide 304 first.
6. `mcp/tasks.py:183`, `:233`, `:510-531`, `:583-609`: task store prune scans on `create` and `list_for_owner` (314 µs at 5000 tasks); the cache store does synchronous read-modify-write of JSON id lists on the loop; `_wait_for_change` polls every 20 ms.
7. Per-request plumbing: headers lowercased up to four times (`mcp/routes.py:234`, `:281`, `core/context.py:153`, `mcp/service.py:816-822`) although Rust `Headers` are already lowercase; 3–4 `AgentContext` copies; `_enter_request_task` forces `asyncio.sleep(0)` per request (`a2a/routes.py:159`).
8. `mcp/sessions.py:108-118` prunes all sessions under an `anyio.Lock` on every session request: 339 µs at 10k sessions. `log()` (`mcp/service.py:368-378`) walks all sessions.
9. `mcp/registry.py:296-305` compiles a regex per template per call (34 µs at 30 templates).
10. `mcp/service.py:2359-2367` encodes a Struct result twice and decodes once.
11. `mcp/auth.py:282-298` verifies the token per request with no short-TTL cache; `:526-549` re-verifies the identity assertion per outbound call under one lock.
12. `mcp/bridge.py:621`, `:630`, `:475`, `:170`, `:251-257`: the stdio bridge decodes each line three times, opens a connection per message, and hops threads per SSE line.
13. `mcp/events.py:304` uses stdlib `json.dumps`; route through `vertebra.utils.serializers`.

Correctness: `_emit_list_changed` reads `task_store._tasks` (`mcp/service.py:464`), empty for the cache store. `_native_classify_jsonrpc_frame = None` (`mcp/service.py:3086`) is dead. `extensions/litestar/mcp/accelerator.py` describes a full `serde_json::Value` parse as zero-allocation.

## 5. A2A Request Path (ch04)

Baseline modern `SendMessage`: 471 µs with a small store, 11.6 ms at the default 10,000-task capacity.

1. `a2a/tasks.py:240-270` `_evict_expired`, `_make_space`, `_make_message_space` scan all tasks and messages under one `RLock`, several times per message. Use an expiry heap or ordered dict, drop nested re-eviction, add an owner index.
2. `a2a/routes.py:549-570`, `:610-613`, `:647-662`, `a2a/sdk.py:184-211`, `:418`, `:455`: JSON bodies round-trip through protobuf with pure-Python `json_format` (128 µs in, 60 µs out; `validate_proto_required_fields` alone is 84 µs). Decode into ProtoJSON-shaped msgspec structs for JSON-RPC and HTTP+JSON; keep protobuf for gRPC only.
3. `a2a/service.py:971-1008` `_follow_frames` polls every 50 ms and re-reads the replay buffer; `_await_message` (`:1126`) sleeps 25 ms and runs the evict scan. Consume the subscription queue and wake on a completion event.
4. Stream events are serialized and parsed about six times (`a2a/service.py:1530`, `:1655`, `:995`, `:821`, `:838`, `a2a/sdk.py:499`, `a2a/routes.py:667`, `:173`): 33.8 µs against 0.58 µs for one encode plus byte framing.
5. `a2a/service.py:1137`, `:1183`, `:493-541`: webhook delivery is awaited before the executor starts and after it ends, resolves DNS per event, and builds a client per delivery. Use a bounded background queue, one pooled client, and a DNS validation TTL cache.
6. No A2A code calls `close_session`; one replay buffer leaks per task.
7. `a2a/routes.py:442-454` rebuilds, signs, and hashes the agent card per GET before `If-None-Match`; `register_in_discovery_cache` (`:380`) has no caller.
8. `a2a/sdk.py:380-408` `_observe_stream` uses a zero-buffer memory stream and a producer task per stream; events cross five nested generators.
9. `a2a/service.py:873-889`, `:1611`: `list_tasks` scans, sorts, and parses ISO timestamps per call (10 ms at 10k tasks).
10. `a2a/service.py:1058`: idempotency digest canonicalizes through Python recursion (5.3 µs against 1.1 µs with a sorted-order encoder in `vertebra.utils.serializers`).
11. `a2a/routes.py:317-318`, `:416`, `:461`: an `AsgiScope` built to read four keys, headers lowercased twice, up to 24 regex matches after Rust already routed.
12. v0.3 path: body decoded twice (`a2a/routes.py:475`, `a2a/service.py:689`); `CacheA2ATaskStore.save` (`a2a/service.py:175-194`) does synchronous cache I/O with an unbounded owner list.
13. `agent/controller.py`: `_prune_streams` scans per `turns_async` and `get_turn_stream` call.

Correctness: `a2a/routes.py:497-498` mutates decoded params. `_follow_frames` with an empty cursor relies on replay ordering (`core/sse.py:74-75`, `a2a/service.py:818`).

## 6. Agent Turn Streaming and Workflows (ch05)

Measured 45 µs of client CPU per token through `stream_turn`: httpx 6.0, framing and decode 5.7, runtime plumbing about 33.

1. `agent/runtime.py:1367-1410` `_owned_stream` adds a pump task and a 16-slot memory stream, applied at `:1317` and again at `:1026`. `send_nowait` with fallback measures 49 → 20.5 µs; a deque with one wake reaches about 1 µs.
2. `providers/anthropic.py:165` and `runtime.py:366` concatenate into a dict item per delta: 266 ms at 64k deltas against 1.5 ms for list and join.
3. `runtime.py:244`, `:275` store one Gemini part per chunk as replay state (3.3× larger than merged); coalesce plain-text parts without a thought signature.
4. `agent/workflow.py:732` runs one ready step at a time (10 × 20 ms steps take 215 ms).
5. `workflow.py:699-732`, `:959-974`, `:992`, `workflow_store.py:89-106`: two loads and two full compare-and-swap writes per step, comparing whole blobs; traffic is quadratic (265 MB for 200 steps). Use an integer revision, carry the decoded checkpoint forward, and store step outputs per row. `from_bytes` (`workflow.py:99-101`, `:212-214`) decodes then converts; decode with `type=`.
6. `workflow_store.py:69-80` opens a SQLite connection and runs DDL per operation (load 217 µs, write 565 µs against 4 and 18 µs with a persistent WAL connection).
7. `runtime.py:1282-1283` and `controller.py:440`, `:156` can both save the session per turn.
8. Wire history is rebuilt per step in each provider (`chat.py:351-382`, `responses.py:155-187`, `anthropic.py:211-241`, `bedrock.py:259-302`, `ollama.py:130-156`); low priority.

Correctness: `ConfirmationGate` (`runtime.py:616-617`, `:760-766`, `:799-810`) mutates tickets with no lock; a single-use approval can be consumed twice on free-threaded builds. `WorkflowEngine._plan_notification_lock` (`workflow.py:392`) is loop-bound.

## 7. Native SSE Hub Binding (ch06)

`src/rs/vertebra-http/src/sse.rs` has `SseEvent::encode_into`, `SseTopicBuffer`, and `SseHub` with broadcast, Last-Event-ID replay, heartbeats, and `subscribe_response`, served only at `/__vertebra/sse/{topic}` (`response.rs:306-317`). `_vertebra.pyi` exposes none of it.[^rust-sse]

Boundary: Python publishes pre-encoded bytes once per event (`sse_publish(topic, id, event, data)`), and a handler returns a topic-subscription response marker with the cursor and headers after it authorizes. Rust owns framing, replay, fan-out, heartbeats, disconnect, and topic close. `SseHub` needs owner-scoped topics, a terminal-frame close signal, and topic eviction. MCP listen and progress streams, A2A task streams, and chat-controller turn streams move onto it. A shared-backend replay primitive (capped append in the cache driver) replaces the list rewrite in `CacheSseStreamBroker`.

## 8. Native Outbound HTTP and Provider Streams (ch07)

1. `providers/_http.py:23-105`: every token crosses httpx/httpcore/h11, a regex line splitter, bytes → `bytearray` → `str`, `partition`, an encode to count bytes (`:102`), and a generic dict decode. `httpx.AsyncClient` runs without HTTP/2, with a 5 s keep-alive and 100 connections; pool exhaustion surfaces as `TimeoutError` and is retried (`:35`, `:46`).
2. `providers/bedrock.py:55-56`, `:164`, `:190`: one thread hop per event (72 µs) and one pinned worker per stream from the shared 40-thread limiter; close races the abandoned reader.
3. The Gemini path pays about 17 µs per chunk of SDK validation.
4. Available in the workspace: `reqwest 0.13` with `http2`, `stream`, `rustls` (`src/rs/Cargo.toml:68`), the Tokio-to-asyncio bridge `vertebra_core::py_async`, WHATWG line splitting in `sse.rs`, and SigV4 in `vertebra-storage/src/signing.rs`.

Boundary: a pooled native async HTTP client exposed from `_vertebra`, plus a provider stream that takes url, headers, body bytes, and a dialect (`openai_chat`, `responses`, `anthropic`, `ollama_ndjson`, `bedrock_eventstream`) and returns all ready deltas per wake and one terminal summary. Python builds the request once per step. Remaining Python HTTP users (`framework/security.py`, `framework/auth/oauth.py`, `agent/a2a/service.py`, `agent/mcp/client.py`, `agent/bridges/mcp.py`, `extensions/litestar/email/backend.py`) use the native client where a plain request suffices and `httpx2` otherwise. The `httpx` extra in `pyproject.toml` becomes `httpx2`. Provider clients and locks must not be shared across event loops.

## 9. Native Realtime Authorization (ch08)

`framework/realtime_auth.py:304-393` `LiveStateTicketMount` needs an ASGI `websocket` scope. `src/rs/vertebra-py/src/asgi.rs` has no WebSocket handling and `run_asgi_websocket` has no caller, so the feature runs on a third-party ASGI server. Rust has `ws_mount.rs` (`validate_origin`, `negotiate_subprotocol`, `run_ws_connection`), `PubSubBroker` fan-out with replay (`response.rs:947-1135`), and `pubsub_publish`, with no auth hook.[^rust-ws]

Boundary: an authorized WebSocket mount in `vertebra-http`. Rust does origin match, the `vertebra.ticket.` subprotocol parse, SHA-256, one-shot ticket consume from an ingress-owned store with expiry, subprotocol selection, the expiry timer, and close 1008. Python is called once per connection to resolve the room, once per recheck interval, and for inbound action and delta frames. Publications use `pubsub_publish`. The ticket POST stays in Python and inserts the grant through `_vertebra`, which also fixes the worker-local store.

In-place items: `realtime_auth.py:383-388` decodes each outbound frame to read its opcode (11 µs on a 5 KB frame against 36 ns for the opcode byte); `:147-155` and `auth/passkeys.py:257-264` rebuild a 4096-entry dict under a `threading.Lock` on every put at capacity (178 µs); `:425-460` builds three header dicts per upgrade; `:354` closes every socket at first recheck when `resolve_room` returns a new room object.

## 10. Discovery Documents and Assets (ch09)

1. `framework/auth/associations.py:120-137` serves precomputed bodies through an async Python handler with no ETag. `discovery.rs::register_document` serves `/.well-known/*` without the GIL, with ETag and 304, fed from the `discovery` map in the offload plan (`config.rs:52`, `server.rs:276-286`, `cli/plugin_registry.py:612-625`).[^rust-discovery]
2. `mcp/routes.py:246-254`, `:267-273`, `mcp/server_card.py:103-126`: protected-resource metadata, `ai-catalog.json`, the server card, and `mcp.json` go through Python; `well_known()` re-sorts the registry per GET. `register_document` needs extra response headers and a non-`/.well-known/` path.
3. A2A agent cards: register at mount when the origin is fixed; otherwise memoize `(bytes, etag)` per origin.
4. `src/rs/vertebra-http/src/assets.rs:355-365`, `:386-396`: with `confine_to_root`, each request canonicalizes the root, the path, and a sidecar in separate blocking hops, plus synchronous `exists()` on the reactor (`:342`). Canonicalize once; build a startup index for the immutable production directory.
5. `response.rs:482-496`: with isolation on and prefix `/`, every router 404 does synchronous filesystem checks and rebuilds `index.html` and its `Link` headers (`assets.rs:487-530`). Precompute the SPA index response.
6. `assets.rs:472`: whole-file `tokio::fs::read` per 200, including multi-MB wasm. Stream, or cache fingerprinted assets.
7. `assets.rs:126-150`: custom header names inserted as `&'static str` allocate per insert; use `HeaderName::from_static` constants.
8. `assets.rs:319`: `contains("..")` rejects names like `chunk..abc.js`. `assets.rs:611-625`: the fingerprint check requires a digit, so an all-letter hash loses `immutable`. SUSPECTED.
9. `framework/auth/oauth.py:699-721`: one lock held across the discovery fetch blocks all issuers; failures are not cached; hard 300 s TTL. Use per-issuer single-flight, negative caching, and stale-while-revalidate. `oauth.py:514-522` shares one lock and client across loops.
10. `auth/passkeys.py:376-390`, `:440-446`: options round-trip through JSON (8.7–14.3 µs per ceremony); optional.

## 11. Sidecar Startup and Build Output (ch10)

1. `build/packaging/_tauri_launcher/src/main.rs:315`, `:300-312`, `:261-272`: each warm launch hashes the payload, inflates the archive, and hashes every file: 0.90 s on a 78 MB, 3,498-file tree. Emit a per-file manifest at build time, compile its digest into the launcher, and hash cached files against it without touching the payload. `verify_parents` (`:155-166`) stats each ancestor per file.
2. `_tauri_launcher/Cargo.toml:9`: `sha2` without `asm` runs in software on aarch64 (about 290 MB/s).
3. `build/packaging/standalone.py:502`, `:631-681`, `:66`, `main.rs:352`: stdlib and site-packages ship without bytecode and can never cache any (0.23 s against 0.06 s for the framework import). Compile with `unchecked-hash`. The bootstrap also imports the app before `execve`.
4. `cli/build.py:95-97` defaults to zlib and flate2 uses `miniz_oxide`; zstd is smaller and faster.
5. `build/spa.py:65-97`, `:185-203`: no `.zst`/`.br`/`.gz` output although `assets.rs` serves them. Add a parallel native post-pass and list results in the ownership manifest (`spa.py:330-346`).
6. `build/packaging/onefile.py:179-184`, `:228-242`: the payload sits in memory several times and zstd runs single-threaded (23.8 s against 12.6 s).
7. `build/_orchestrator.py:233-240`, `:260`: isolated dev mode runs the full production export per file change. SUSPECTED.
8. `_tauri_launcher/Cargo.toml:15-16`: release profile sets only `strip`.

## 12. Client Realtime and Agent SDK (ch11)

1. `src/ts/vertebra-client/src/client/retry.ts:4-8`: jitter is added before the cap, so every client retries at exactly 30 s from attempt 5, and each attempt mints a ticket (`live/index.ts:353-369`, `websocket.ts:238-244`). `reconnect.reset()` on open (`websocket.ts:280`) lets an accept-then-close server be retried at base delay forever.
2. `live/index.ts:266-296`, `:334-339`, `:244-264`: each frame spreads the whole state and notifies all listeners; `mutate` re-hashes the key; `StateOpcode.BatchPatch` is defined and dropped.
3. `live/index.ts:103-117`, `:257-261`, `:310`: the offline delta queue is unbounded and uncoalesced.
4. `agent/index.ts:337-350`, `:466-468`, `webmcp.ts:187-203`, `client/client.ts:216-244`, `:324-342`: per-request header copies, schema walks, client construction, and URL parses.
5. Correctness: `agent/index.ts:760-788` `consumeSseStream` drops the final buffered line, leaks the reader when `onEvent` throws, and ignores multi-line `data:` and CR endings; `streamChat` (`:1138-1161`) takes no `AbortSignal`; `websocket.ts:93`, `:399` never prunes `lastEventIds`; `agent/index.ts:1195-1217` `WorkflowLiveSubscriber` has no dispose; `websocket.ts:283` starts no heartbeat in binary mode (SUSPECTED); `live/index.ts:219-223` can overwrite flushed local deltas with a snapshot (SUSPECTED).

## 13. A2A gRPC on the Native Ingress (ch12)

`a2a/grpc.py:71-82` registers on a caller-managed `grpc.aio.Server` with its own listener. The ingress has gRPC framing (`Request.decode_grpc`, `decode_grpc_frames`, `pack_grpc_lpm_frame`) and routes `application/grpc` (`framework/procedures.py:485`). Whether native routes support server-streaming with trailers is not verified; that check gates the chapter.

[^review-range]: Reviewed range `627c6942..dd43135e` on `feat/agents-update`.
[^rust-sse]: [`sse.rs`](../../../src/rs/vertebra-http/src/sse.rs).
[^rust-discovery]: [`discovery.rs`](../../../src/rs/vertebra-http/src/discovery.rs).
[^rust-ws]: [`ws_mount.rs`](../../../src/rs/vertebra-http/src/ws_mount.rs).
