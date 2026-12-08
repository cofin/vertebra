---
type: Research
title: "Cleanup Scout: Agent and Embeddings"
description: "Read-only scout audit of Agent and Embeddings for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Agent and Embeddings

Audit of `src/py/vertebra/agent/` and `src/py/vertebra/embeddings/` (read-only, stopped early on coordinator instruction; nothing was run except grep/AST counts). All paths below are relative to `src/py/vertebra/` unless absolute.

## 1. Scope stats

- 80 files, 39,936 LOC (agent 72 files, embeddings 8). Largest: `agent/mcp/service.py` 4,337, `agent/a2a/service.py` 2,389, `agent/core/sse.py` 1,867, `agent/runtime.py` 1,667, `agent/workflow.py` 1,300, `agent/a2a/routes.py` 1,260.
- Grep counts: `isinstance(` 700 (179 in `mcp/service.py`), `getattr(` 169 (135 with a default), `hasattr(` 44, `callable(` 62, `inspect.isawaitable` 47 across 21 files, `except Exception` 68, `except BaseException` 23, `suppress(` 41, `cast(` 71, `Any` 1,034, `assert` 27, `raise ValueError` 291, `JSONRPCError(` 81 in `mcp/service.py` and 31 in `a2a/service.py`.
- Clean already: 0 inline `#` comments, 0 `noqa`, 1 `type: ignore`, 0 function-local imports outside `TYPE_CHECKING`, and no docstring history or phase/ticket labels.
- Structure: 34 functions over 80 lines; 213 module-level private functions, 63 with a single call site; `MCPCore` is one class of about 4,040 lines and 170 methods.

## 2. Findings

| # | category | pattern | count | representative path:line | class | est. net LOC |
|---|---|---|---|---|---|---|
| 1 | over-check | Handlers typed `params: Any = None, context: Any = None`, then re-narrowed with `isinstance(context, AgentContext)`, although `_dispatch_request` always binds one | 26 signatures, 21 isinstance, 28 `context/caller is None` | `agent/mcp/service.py:2448-2486`, `:2514`, `:2789`, `:2371`, `:4081` (`caller_owner` uses `getattr(context, "identity", None)`) | equivalent if typed `AgentContext`; behavior_change if direct no-context calls are dropped (tests call `core._handle_*` directly) | -120 |
| 2 | over-check | `type(x) is dict or isinstance(x, Mapping)` on values that came from our own `decode_json` | 11 | `agent/mcp/service.py:1329`, `:1423`, `:1426`, `:1491`, `:2778`; redundant re-narrow at `:1319-1326` | equivalent | -15 |
| 3 | over-check | `getattr(obj, "method", None)` + `callable()` + `isawaitable` on our own classes | about 12 | `agent/mcp/service.py:458-468` (own stores/broker `aclose`/`close`), `:3132` (`has_subscribers` is defined on `SseStreamBroker`), `agent/a2a/service.py:2080` (`hasattr(registry, "list_specs")`), `agent/a2a/routes.py:327`, `:349`, `agent/core/guards.py:361` | equivalent | -40 |
| 4 | over-check | Own types annotated `Any` to dodge imports | 20 | `agent/mcp/service.py:263`, `agent/a2a/service.py:168-172`, `:884`, `:2062`, `agent/mcp/models.py:193-197`, `agent/mcp/tasks.py:133` | equivalent | 0 (typing only) |
| 5 | over-check | `getattr(provider, "model"/"replay_key"/"provider_name"/"operation", default)`: attributes every provider sets but `ModelProvider` does not declare | 5 | `agent/runtime.py:1139-1148`, `:1369` | behavior_change (third-party providers lacking the attributes lose the defaults) | -10 |
| 6 | over-check | Session stores guess method names and arity on untyped backends, and swallow errors | 1 file, about 14 getattr and 11 isawaitable | `agent/sessions.py:165-181` (`get_session` or `load`, `try/except TypeError` arity guess), `:253-284`, `:379-393` (`except Exception: return None`), `:400-419` | behavior_change (pick one contract per store) | -90 |
| 7 | dead | `SQLSpecSessionStore(adk_store=...)` branch; `git grep 'adk_store='` returned 0 hits, and its call shape does not match the repo's ADK stores | 3 branches | `agent/sessions.py:164-181`, `:198-207`, `:237-246` | behavior_change (public kwarg) | -45 |
| 8 | dead | Public methods with zero references repo-wide (`git grep -F` returned only the definition) | 6 | `agent/planning.py:203` `mark_failed`, `:207` `mark_skipped`, `agent/workflow.py:474` `to_checkpoint`, `agent/core/schema.py:205` `to_webmcp_dict`, `agent/mcp/skills.py:449` `resolved_paths`, `agent/mcp/controllers.py:268` `get_guard_chain` | behavior_change (public API) | -50 |
| 9 | dead | `FRAME_KIND_*` constants exist, but production uses the literals 0/1/2; the constants are referenced only by `core/__init__.py` and tests | 9 literal sites | `agent/core/jsonrpc.py:25-28` versus `agent/mcp/service.py:1298`, `:1314`, `:1352`, `:1389`, `:1526` | equivalent | 0 |
| 10 | indirection | Three hand-rolled package `__getattr__` chains, while 42 other sites use `utils/module_loader.py::lazy_exports` | 3 | `agent/__init__.py:484-597` (114 lines, 17 frozensets), `agent/mcp/__init__.py:207`, `agent/providers/__init__.py:37` | equivalent | -230 |
| 11 | duplication | The `x = f(); if inspect.isawaitable(x): x = await x` idiom, with a private `_maybe_await` already in one file | 47 | `agent/mcp/service.py:2811`, `:2828`, `:2875`, `:3093-3100`, `agent/mcp/bridge.py:302` | equivalent | -60 |
| 12 | duplication | Identity resolution (`resolve_async` if present, else worker thread) copied three times | 3 | `agent/mcp/routes.py:290-301`, `agent/a2a/routes.py:534-545`, `agent/a2a/grpc_routes.py:148-150` | equivalent | -25 |
| 13 | duplication | Stream close via `getattr(stream, "aclose")` + `suppress(BaseException)` | 5 | `agent/mcp/routes.py:545`, `:827`, `agent/plugin.py:501`, `agent/mcp/stdio.py:68`, `agent/a2a/routes.py:1204` | equivalent | -20 |
| 14 | duplication | `taskId` extraction plus "Missing 'taskId'" error repeated; `handle_tasks_resubscribe` body equals `handle_tasks_get` | 11 | `agent/a2a/service.py:1815`, `:1847`, `:1860`, `:1873`, `:2018-2050`; `agent/mcp/service.py:4136`, `:4149`, `:4163` | equivalent | -50 |
| 15 | duplication | Identical `stream_chat` flattening wrapper over `stream_chat_batches` in every provider | 6 | `agent/providers/anthropic.py:126`, `chat.py:151`, `ollama.py:71`, `responses.py:101`, `bedrock.py:139`, `agent/runtime.py:226` | equivalent (shared mixin/base) | -60 |
| 16 | duplication | `mark_native_mount` / `require_python_streams` / `_ensure_owned_sync_cache` / owned-store teardown duplicated between the two services | 2-3 each | `agent/mcp/service.py:382-427`, `agent/a2a/service.py:967-990`, `:1107`, `agent/controller.py:173-177` | equivalent | -40 |
| 17 | indirection | Pass-through wrappers and no-op handlers | about 6 | `agent/a2a/service.py:263` (`_find` returns `_load_entry`), `agent/mcp/service.py:2308` (`_is_host_allowed`), `:2497-2500` (`_ = (params, context)`), `:2525`, `:2754` (`_route_tools_call`); `:1655` repeats the version check `reject_early` did at `:1213` | equivalent | -25 |
| 18 | encapsulation | Private names imported or called across modules | 3 imports, about 25 calls | `agent/mcp/service.py:103-104`, `:129`; `agent/a2a/service.py:98` and `agent/mcp/models.py:19` (`_parse_url_scheme`); `agent/a2a/service.py:1973` (`push_dispatcher._cached_target`); `agent/a2a/routes.py:1015-1046` (`adapter._*_to_wire`, 8 calls); `agent/mcp/routes.py:386-391` and `agent/plugin.py:469-471` (`service._is_host_allowed`) | equivalent (rename to public) | 0 |
| 19 | design smell | Request state passed as stringly-typed `context.metadata["mcp_*"]` keys, including return values (`mcp_http_status`, `mcp_created_session_id`, `mcp_response_etag`) | 73 uses, 16 keys | `agent/mcp/service.py:1484-1498`, `:1571-1598`, `:2476-2486` | equivalent, but a large refactor | 0 |
| 20 | over-check | Broad swallows around our own code | about 8 | `agent/telemetry.py:393`, `:604`, `:607`, `:683` (`suppress(Exception)` around our own otel wrapper); `agent/mcp/service.py:2281`; `agent/mcp/bridge.py:329`, `:684` (`except Exception` for a JSON decode); `agent/a2a/routes.py:817` | behavior_change (errors surface or narrow to `DecodeError`) | -10 |
| 21 | layout | `__all__` placed after definitions (17 files, mostly at the file bottom) or missing (4 files); private before public (30 files) | 17 / 4 / 30 | `agent/core/sse.py:1853`, `agent/core/jsonrpc.py:374`, `agent/mcp/service.py:201` (after helpers at `:144-198`); missing in `agent/a2a/sdk.py`, `a2a/tasks.py`, `mcp/protocol.py`, `mcp/skills_binding.py`; worst ordering `agent/a2a/wire.py` (35), `a2a/models.py` (22), `core/schema.py` (12) | equivalent | 0 |
| 22 | layout | Module-level private helpers used by a single class | 63 single-call-site | `agent/mcp/bridge.py` (7), `agent/a2a/routes.py` (5), `agent/mcp/skills_binding.py` (5), `agent/a2a/service.py:2227-2320` | equivalent | 0 |
| 23 | embeddings | `Embedder.__new__` returns a `VertexEmbedder`, forcing an `_initialized` re-entry guard in four `__init__`s; `*_sync` twins go through a private portal loop | 4 guards, 3 twins | `embeddings/_base.py:77-103`, `:142`, `:159`, `:224`, `:315-357`; `embeddings/_google.py:101`, `:383`, `:699` | behavior_change (public API) | -40 |

## 3. File organization

**`agent/mcp/service.py` (4,337 lines) into a `agent/mcp/core/` package.** No other source module touches `MCPCore` privates; about 30 test sites call `core._handle_*`, so keep method names and compose `MCPCore` from mixins (or collaborators) so those tests keep working.

- `core/__init__.py`: `MCPCore.__init__`, broker resolution, `aclose`, `validate`, `register_*`, `handle`, constants (about 450 lines; current `:253-650`, `:2422-2446`).
- `core/_http.py`: `reject_early`, `_handle_http` (380 lines, to be broken into envelope parse, negotiate, header validation, cache/ETag, dispatch), `_handle_get`, header and CORS/ETag helpers (current `:1183-1726`, `:2215-2361`).
- `core/_streams.py`: SSE frames, session streams, POST progress stream, lazy SSE, server-initiated requests, `_PendingServerRequest` (`:654-770`, `:1728-1968`, `:3278-3345`, `:4299`).
- `core/_subscriptions.py`: `subscriptions/listen`, authorize, list-changed emit, `_ListenRegistration` (`:783-823`, `:1970-2213`, `:3646-3725`).
- `core/_lifecycle.py`: initialize, ping, logging, discover, capabilities, protocol negotiation, `_dispatch_request`, page cache (`:825-1181`, `:2448-2527`, `:2683`).
- `core/_tools.py`: tools list/call, confirmation and continuation, output formatting, task start/run (`:2721-3465`, `:4087-4130`).
- `core/_resources.py`: resources, prompts, completion (`:2577-2681`, `:3467-3844`, `:4216-4296`).
- `core/_skills.py`: skills and directory read (`:3846-4079`).
- `core/_tasks.py`: `tasks/*` handlers and queued execution (`:4132-4214`).

**`agent/a2a/service.py` (2,389 lines).**

- `a2a/config.py`: `A2AConfig`, error codes, `get_owner_key` (`:105-181`).
- `a2a/tasks.py` or new `a2a/task_cache.py`: `CacheA2ATaskStore` (`:183-319`) plus `_task_order` and page-token helpers (`:2295-2316`).
- `a2a/push.py`: `PushNotificationDispatcher`, `_WebhookTarget`, `_LoopDelivery` (`:321-869`, about 550 lines).
- `a2a/service.py`: `A2AService` only; fold `_scoped_owner`, `_task_view`, `_status_update`, `_ends_stream` into it as private or static methods. Group the 0.3 JSON-RPC `handle_*` methods in one block, separate from the typed 1.0 methods.

**`agent/core/sse.py` (1,867 lines).** Move `CacheSseStreamBroker`, `_WriteOp`, `_decode_slot`, `_pending_after` (`:1251-1851`) to `core/sse_cache.py`. Optionally move the readers (`_FollowReader`, `SseSubscription`, `SseByteStream`, `SseAttachStream`, `:988-1250`) to `core/sse_readers.py`.

**`agent/runtime.py` (1,667 lines).**

- `providers/google.py`: `GoogleGenAIProvider` (`:128-410`); it is the only provider outside `providers/`.
- `agent/confirmation.py`: `ConfirmationGate`, `ConfirmationTicket`, `ConfirmationCapacityError` (`:449-812`). This also removes the `mcp/registry.py` and `mcp/service.py` dependency on `runtime`.
- `runtime.py` keeps the protocols, turn models and `AgentRuntime`; split `_run_turn` (296 lines) and `_consume_model` (103).

**Other.**

- `agent/__init__.py`: replace the `__getattr__` chain with one export map and `lazy_exports`.
- Naming collision: `agent/mcp/bridge.py` (stdio-to-HTTP bridge) versus `agent/bridges/mcp.py` (A2A skills as MCP tools). Suggest renaming the former to `mcp/stdio_bridge.py`; its `_relay_stdio_session` is 322 lines of nested closures and should become a small class.
- Move `__all__` to the top in the 17 late files, add it to the 4 missing, and reorder public before private in `a2a/wire.py`, `a2a/models.py`, `core/schema.py`.

## 4. Keep list

- Wire validation in `_handle_http` (JSON-RPC envelope, `_meta`, header and param matching, `agent/mcp/service.py:1289-1483`): protocol decode boundary.
- Host-framework duck typing in `agent/mcp/routes.py:445-760`, `agent/plugin.py:267-349`, `agent/mcp/registry.py:404-575`, `agent/core/context.py:317-404`, `agent/core/guards.py:149-187`: ASGI, WSGI, Flask, Litestar and Starlette objects.
- `isinstance` density in `agent/core/schema.py` (41), `agent/mcp/protocol.py`, `agent/mcp/client.py`, `agent/core/identity.py`: JSON Schema, JWT and wire decode.
- `except Exception` in `agent/core/identity.py:306`, `:593`, `:609` and `agent/mcp/auth.py:146-791`: auth fail-closed without leaking detail.
- `except Exception` around tool, prompt, resource and listener callbacks (`agent/mcp/service.py:2966`, `:3049`, `:3823`; `agent/a2a/tasks.py:481`; `agent/core/sse.py:1245`): user-code boundary.
- `suppress(...)` and the `Exception`/`BaseException` pairs in `embeddings/_broker.py:224-383`: subprocess and shared-memory cleanup under cancellation.
- `inspect.isawaitable` on user-supplied callbacks (bindings, authorizers, `task_promoter`): sync or async is the contract. Only the repetition is slop.
- `try: from vertebra import _vertebra` in `agent/core/schema.py:37-42`: optional native extension.
- `type(request.headers) is LoweredHeaders` fast path (`agent/mcp/service.py:1223`) and `_parse_accept_header` `lru_cache`: hot path.
- `assert x is not None` after lock or optional lookups (`agent/runtime.py:622`, `:653`; `agent/workflow.py:594`, `:637`, `:1136`): 27 in total, low value to churn.
- PEP 562 `__getattr__` laziness itself (FP-PY-02); only the hand-rolled form is flagged.

## 5. Proposed tasks

Check commands are proposals, not timed; the larger test files may exceed 60s and need `-k` narrowing.

1. **Split `MCPCore` into the `agent/mcp/core/` package** (move only, no logic change). Files: `agent/mcp/service.py`, `agent/mcp/__init__.py`. About 4,400 LOC moved. Tests: `tests/unit/agent/test_mcp_core_and_plugin.py`, `test_mcp_protocol_sessions_and_sse.py`, `test_mcp_skills_and_ui_extensions.py`, `test_mcp_native_mount.py`. Check: `uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_native_mount.py -q --tb=short`.
2. **Type MCP handlers and remove re-narrowing** (findings 1, 2, 3, 9, 14, 17). Files: the new `agent/mcp/core/*`, `agent/core/jsonrpc.py`. About 400 LOC touched, about -200 net. Same tests as task 1 plus `test_mcp_tasks_wire.py`.
3. **Split `a2a/service.py` and deduplicate task-id handling** (findings 3, 4, 14, 17, 18). Files: `agent/a2a/{service,config,push,tasks}.py`, `agent/a2a/routes.py`, `agent/a2a/sdk.py`. About 2,500 LOC moved, about -80 net. Tests: `test_a2a_lifecycle.py`, `test_a2a_protocol.py`, `test_a2a_http_bindings.py`, `test_a2a_task_store.py`. Check: `uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_task_store.py -q --tb=short`.
4. **Split `runtime.py` and deduplicate providers** (findings 5, 15). Files: `agent/runtime.py`, `agent/providers/*.py`, new `agent/confirmation.py`, `agent/__init__.py`, `agent/mcp/registry.py`, `docs/reference/agent/runtime.md`. About 700 LOC moved, about -70 net. Tests: `test_runtime_and_workflows.py`, `test_provider_{chat,responses,bedrock,transport}.py`. Check: `uv run --no-sync pytest src/py/tests/unit/agent/test_provider_chat.py src/py/tests/unit/agent/test_provider_responses.py src/py/tests/unit/agent/test_provider_bedrock.py -q --tb=short`.
5. **Shared helpers** (findings 11, 12, 13, 16): one `maybe_await`, one identity resolver in `core/identity.py`, one stream-close helper, one stream-host mixin. Files: `agent/core/*`, `agent/mcp/{routes,stdio,bridge}.py`, `agent/a2a/{routes,grpc_routes}.py`, `agent/plugin.py`, `agent/controller.py`. About 300 LOC touched, about -140 net. Tests: `test_core_and_observability.py`, `test_a2a_grpc_binding.py`, `test_mcp_native_mount.py`.
6. **Session store contracts** (findings 6, 7). File: `agent/sessions.py`. About 200 LOC, about -135 net. Tests: `tests/unit/agent/test_runtime_and_workflows.py` (`:1071-1162`, `:2816-2963`). Check: `uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q --tb=short -k "session"`.
7. **Lazy exports and layout pass** (findings 10, 21, 22). Files: `agent/__init__.py`, `agent/mcp/__init__.py`, `agent/providers/__init__.py`, the 21 `__all__` files, `a2a/wire.py`, `a2a/models.py`, `core/schema.py`. About 600 LOC touched, about -230 net. Tests: `tests/unit/tools/test_docs_tooling.py`, `tests/unit/test_utils_init.py`, `test_a2a_wire.py`. Check: `uv run --no-sync python -c "import vertebra.agent as a; [getattr(a, n) for n in a.__all__]"`.
8. **Split `core/sse.py` and rename `mcp/bridge.py`**. Files: `agent/core/{sse,sse_cache,sse_readers}.py`, `agent/mcp/bridge.py`. About 900 LOC moved. Tests: `test_mcp_protocol_sessions_and_sse.py`, `test_core_and_observability.py`, `test_mcp_client_wire.py`.
9. **Dead public methods and narrowed swallows** (findings 8, 20). Files: `agent/planning.py`, `agent/workflow.py`, `agent/core/schema.py`, `agent/mcp/skills.py`, `agent/mcp/controllers.py`, `agent/telemetry.py`, `agent/mcp/bridge.py`. About -60 net. Tests: `test_workflow_planning.py`, `test_agent_telemetry.py`.
10. **Embeddings constructor cleanup** (finding 23), only with owner sign-off. Files: `embeddings/_base.py`, `_google.py`. Tests: `tests/unit/embeddings/test_google_embedders.py`, `test_embedding_broker.py`, `test_vector_views.py`. Check: `uv run --no-sync pytest src/py/tests/unit/embeddings -q --tb=short`.

## 6. Risks

- **Tests reach into privates.** About 30 call sites use `core._handle_*`, `core._listen_registrations`, `core._pages` and `service._publish_event`. Task 1 must preserve method names; task 2 changes signatures those tests call without a context.
- **Public API and docs.** `docs/reference/agent/*.md` uses mkdocstrings paths such as `vertebra.agent.runtime.ConfirmationGate` and `vertebra.agent.sessions.*`; `docs/reference/agent/a2a.md:29` lists `execute_task_flow`. Module moves need docs updates and probably re-exports. The no-alias rule means a clean break, which needs owner sign-off for `GoogleGenAIProvider`, `ConfirmationGate`, `A2AConfig` and `PushNotificationDispatcher` import paths.
- **A2A 0.3 versus 1.0.** The `handle_*` 0.3 JSON-RPC surface sits beside the typed 1.0 methods, with inconsistent docstrings ("A2A 1.0 tasks/get" on the 0.3 route). Whether 0.3 stays is an owner decision; I did not treat it as legacy.
- **Hot path.** `_handle_http`, `reject_early`, `LoweredHeaders` and `_parse_accept_header` are per-request. Keep the exact-type fast paths when removing the `Mapping` double-checks, and do not add awaits.
- **Circular imports.** A mixin split of `MCPCore`, and `ConfirmationGate` leaving `runtime.py`, change import order; `mcp/registry.py` currently imports `ConfirmationGate` under `TYPE_CHECKING` only.
- **Finding 19** (metadata-as-return-channel) is a real readability problem but too large and risky for a cleanup spec; I recommend a follow-up spec.
- **Embeddings `Embedder()` factory behaviour and `*_sync` methods** are documented public API; removal is a behaviour change.
- **Not audited:** `agent/workflow.py`, `workflow_store.py`, `planning.py`, `telemetry.py`, `mcp/{auth,skills,skills_binding,tasks,sessions,events,client,mrtr}.py`, `mcp/experimental/*`, `a2a/{sdk,wire,models,signing,grpc_routes}.py`, `core/sse_hub.py`, `embeddings/_google.py`, `_local.py`, `_remote.py` received grep-level coverage only. Test-quality review (category 5) was not performed. No test timings were measured.
