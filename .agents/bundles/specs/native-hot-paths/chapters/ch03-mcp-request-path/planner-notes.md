# Planner notes: ch03-mcp-request-path

## Files Written

- `chapters/ch03-mcp-request-path/spec.md`
- `chapters/ch03-mcp-request-path/tasks/t01-schema-digest-and-frame-classifier.md`
- `chapters/ch03-mcp-request-path/tasks/t02-jsonrpc-call-shapes.md`
- `chapters/ch03-mcp-request-path/tasks/t03-skill-package-index.md`
- `chapters/ch03-mcp-request-path/tasks/t04-registry-catalog-caches.md`
- `chapters/ch03-mcp-request-path/tasks/t05-cache-slot-index.md`
- `chapters/ch03-mcp-request-path/tasks/t06-session-store-expiry-and-index.md`
- `chapters/ch03-mcp-request-path/tasks/t07-task-store-async-and-indexes.md`
- `chapters/ch03-mcp-request-path/tasks/t08-cache-task-store-atomic.md`
- `chapters/ch03-mcp-request-path/tasks/t09-catalog-page-cache.md`
- `chapters/ch03-mcp-request-path/tasks/t10-request-plumbing.md`
- `chapters/ch03-mcp-request-path/tasks/t11-stream-publish-targets-and-framing.md`
- `chapters/ch03-mcp-request-path/tasks/t12-tool-output-and-callback-shapes.md`
- `chapters/ch03-mcp-request-path/tasks/t13-outbound-client-pooling.md`
- `chapters/ch03-mcp-request-path/tasks/t14-auth-verification-caches.md`
- `chapters/ch03-mcp-request-path/tasks/t15-stdio-bridge-single-decode.md`
- `chapters/ch03-mcp-request-path/tasks/t16-events-key-encoding.md`
- `chapters/ch03-mcp-request-path/planner-notes.md`

## Task Summaries

| Task | Brief items | Files | LOC | Depends on |
| --- | --- | --- | --- | --- |
| t01 Maintain the combined digest on put and skip-parse frames | 4, classifier note | `vertebra-py/src/agent.rs`, `agent/core/schema.py`, `extensions/litestar/mcp/accelerator.py`, `_vertebra.pyi` | 220 | none |
| t02 Compute JSON-RPC call shapes at registration | 3 | `agent/core/jsonrpc.py` | 110 | t01 |
| t03 Cache the skill package index per catalog change | 1, 3 | `agent/mcp/skills_binding.py`, `agent/mcp/skills.py` | 200 | t02 |
| t04 Cache registry listings and compile templates once | 3, 5, 9 | `agent/mcp/registry.py` | 170 | t02 |
| t05 Add the cache slot index | 6 | `agent/mcp/_cache_index.py` (new) | 150 | none |
| t06 Expire sessions lazily and index them atomically | 8 | `agent/mcp/sessions.py` | 240 | t05 |
| t07 Make the task store asynchronous and indexed | 6 | `agent/mcp/tasks.py`, `agent/mcp/task_binding.py`, `agent/mcp/service.py` | 320 | t04 |
| t08 Move the cache task store to atomic awaited calls | 6 | `agent/mcp/tasks.py`, `agent/mcp/service.py` | 240 | t05, t07 |
| t09 Serve list pages from cached bytes and decide 304 first | 4, 5 | `agent/mcp/_catalog_pages.py` (new), `agent/mcp/service.py` | 300 | t01, t03, t04, t08 |
| t10 Lower headers once and build one context per request | 7 | `agent/core/context.py`, `agent/mcp/routes.py`, `agent/mcp/service.py` | 260 | t02, t06, t09 |
| t11 Fix stream publish targets, log fan-out, and framing | 8, `_emit_list_changed` note, section 3 bullets in MCP files | `agent/mcp/service.py`, `agent/mcp/tasks.py`, `agent/mcp/stdio.py` | 200 | t06, t08, t10 |
| t12 Encode tool output once and store callback shapes | 3, 10, dead variable note | `agent/mcp/service.py` | 90 | t04, t11 |
| t13 Pool outbound clients on httpx2 | 2 | `agent/mcp/client.py`, `agent/bridges/mcp.py`, `pyproject.toml` | 220 | none |
| t14 Cache verified tokens and identity assertions | 11 | `agent/mcp/auth.py` | 150 | none |
| t15 Decode once and keep one connection in the stdio bridge | 12 | `agent/mcp/bridge.py` | 230 | t13 |
| t16 Encode the event key scope through serializers | 13 | `agent/mcp/events.py` | 40 | none in chapter; needs ch04 |

Tasks that edit `agent/mcp/service.py` form one chain: t07, t08, t09, t10, t11, t12. Three dependencies exist only because two tasks edit the same test file: t02 on t01, t07 on t04, t15 on t13 (the last also for the `httpx2` extra).

## Root Spec Issues

1. **Sorted-order encoder, ch04 → ch03.** t16 needs the sorted-order JSON encoder that root section 2.2 assigns to ch04. `vertebra/utils/serializers/_json.py` has no such function today. The chapter frontmatter lists `depends_on_chapters: [ch01, ch02]` as instructed. Either add `ch04-a2a-request-path` to that list, or move the encoder into ch03 t16 and let ch04 consume it.
2. **`_enter_request_task`, ch04 file.** t10 adds `enter_request_task()` to `agent/core/context.py` and `agent/mcp/routes.py` imports it from there. ch04 owns `agent/a2a/routes.py`, which still defines the private `_enter_request_task`. ch04 should delete it and import the shared one, and should keep the yield: it is required (see Open Questions 1). `agent/mcp/routes.py` also imports the private `_ResolvedIdentitySource` from `agent/a2a/routes.py`; a home in `agent/core/identity.py` would remove the cross-package private import, and no chapter lists that file.
3. **`pyproject.toml`, shared with ch07.** t13 adds the optional dependency `httpx2 = ["httpx2>=2.16"]` because `tools/scripts/check_extras.py` ties optional imports to extras. ch07 removes the `httpx` entry. Both edit the same table.
4. **`test_a2a_bridge_wire.py`, shared with ch04.** t13 edits it for `MCPToolBridge`. ch04 plausibly edits it for A2A wire changes.
5. **`agent/mcp/service.py` and `agent/mcp/tasks.py` framing sites, shared intent with ch02 and ch06.** Brief section 3 cites `mcp/service.py` for the 20 KB final frame and the `mcp-evt-N` counter. t11 plans both because the files are ch03's. If ch02 also plans them, drop them from one side. ch06 later moves these publish sites to the native hub and will edit the same functions.
6. **`agent/mcp/routes.py` and `agent/mcp/server_card.py`, shared with ch09.** t10 edits the `transport` closure, `request_context`, and `dispatch` in `routes.py`. ch09 edits discovery serving in the same file.
7. **`agent/core/schema.py`.** t01 edits `_PySchemaDigestCache` so the Python digest matches Rust. No chapter lists this file.
8. **`agent/mcp/client.py` and `agent/bridges/mcp.py`, shared with ch07.** t13 leaves one private `_http_client()` accessor per class as the swap point. The `urllib` path in `client.py` stays for ch07 to remove or keep.
9. **Cache driver batch read.** `AsyncCacheStore.get_many` issues one `GET` per key on remote drivers. `CacheSlotIndex.members` and `log_levels` would drop to one round trip with a batched read. ch06 already plans a cache-driver primitive; a batched `get_many` and native set operations belong beside it. ch04 item 12 has the same unbounded owner-list problem in `CacheA2ATaskStore.save` and can reuse `CacheSlotIndex`, which would then move from `agent/mcp/_cache_index.py` to `agent/core/`.
10. **Docs count.** The chapter documents `docs/reference/mcp.md` and `docs/reference/agent.md`, both already in the root documentation list.

## Open Questions

1. **The task yield is required; the finding is narrower than stated.** Brief item 7 says `_enter_request_task` forces `asyncio.sleep(0)` per request. It yields only when `asyncio.current_task()` is `None`, which is the native eager path. `src/rs/vertebra-py/src/asgi.rs` steps each handler with `PyIter_Send` (`step_coro_once`) outside a task and without a private `contextvars.Context`. Two things break without the yield: `anyio` primitives that need a current task (`anyio.to_thread.run_sync` in `request_context`, `anyio.create_task_group` in batch dispatch, tool timeouts), and `bind_agent_context`, which would set the caller context in the ambient context and expose it to the next stepped request through `AgentContext.current()`. t10 therefore narrows the yield to requests that reach dispatch and skips it for host, origin, version, and method rejections. Removing it for dispatched requests needs the stepper to give each coroutine its own context and pass it to the continuation task. No chapter owns `asgi.rs`. Decision needed: add that Rust change to a chapter, or accept the narrowed yield.
2. **`MCPToolBridge.from_agent_card` without a client.** t13 makes it raise `ValueError` when neither `transport` nor `client` is passed, because a classmethod that returns `list[Tool]` has no owner to close a pooled client. The alternative keeps the convenience call and leaks the client until garbage collection. Confirm the break.
3. **Asynchronous task-store API.** t07 turns `MCPTaskStore.create`, `get`, `complete`, `fail`, `require_input`, and the other state methods into coroutines. This is a public break for applications that call the store from tool code. It is the only way to keep cache I/O off the event loop without a thread hop per call.
4. **Session capacity is approximate on the cache store.** `CacheMCPSessionStore.create` can refuse up to one bucket early, one sixteenth of the session lifetime, because counters are per time bucket. The current exact count loads every session on each `initialize`.
5. **ETag text shape.** `combined_etag` returns `"W/<hex>"` with the `W/` inside the quotes, which is a strong validator whose text starts with `W/`, not an RFC 9110 weak validator. `_match_etag` accepts both forms. t01 keeps the shape. Changing it is a wire change outside the findings.
6. **Classifier strictness.** t01 makes `classify_jsonrpc_frame` reject composite or boolean ids and duplicate envelope keys with `ValueError`. Today it returns their JSON text and lets the last duplicate win. `MCPCore` does not call the classifier; only `JSONRPCFrameAccelerator` does.
7. **Brief item 3, `skills.py`.** The cited `inspect.signature` in `SkillCatalog._listener_accepts_arg` runs per catalog notification, not per request. t03 still moves it to `add_listener`.
8. **Token cache default.** t14 caches a verified token for 30 seconds by default, bounded by the token expiry. A revoked token is accepted for up to that time. Confirm the default or set it to zero and make the cache opt-in.
9. **Stdio bridge default transport.** t15 selects the pooled `httpx2` transport when the library is installed and the `urllib` transport otherwise. ch07 lists `client.py` and `bridges/mcp.py` for the native client but not `bridge.py`; say whether the bridge should move to the native client as well.
