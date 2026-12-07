# Planner Notes: ch07-agent

## Files Written

- `chapters/ch07-agent/spec.md`
- `chapters/ch07-agent/tasks/t01-shared-async-helpers.md`
- `chapters/ch07-agent/tasks/t02-await-idiom-leaf-modules.md`
- `chapters/ch07-agent/tasks/t03-mcp-handler-signatures.md`
- `chapters/ch07-agent/tasks/t04-mcp-internal-rechecks.md`
- `chapters/ch07-agent/tasks/t05-a2a-service-rechecks.md`
- `chapters/ch07-agent/tasks/t06-stream-host-mixin.md`
- `chapters/ch07-agent/tasks/t07-provider-stream-mixin.md`
- `chapters/ch07-agent/tasks/t08-runtime-turn-loop-split.md`
- `chapters/ch07-agent/tasks/t09-runtime-provider-attributes.md`
- `chapters/ch07-agent/tasks/t10-stdio-bridge-relay-class.md`
- `chapters/ch07-agent/tasks/t11-audit-workflow-telemetry.md`
- `chapters/ch07-agent/tasks/t13-audit-a2a-leaf-modules.md`
- `chapters/ch07-agent/tasks/t14-audit-embeddings-leaf-modules.md`
- `chapters/ch07-agent/tasks/t15-lazy-exports.md`
- `chapters/ch07-agent/tasks/t16-mcpcore-split.md`
- `chapters/ch07-agent/tasks/t17-layout-a2a.md`
- `chapters/ch07-agent/tasks/t18-layout-mcp.md`
- `chapters/ch07-agent/tasks/t19-layout-core-and-runtime.md`
- `chapters/ch07-agent/tasks/t20-move-public-agent-classes.md`
- `chapters/ch07-agent/tasks/t21-session-contracts-dead-methods.md`
- `chapters/ch07-agent/tasks/t22-embedder-factory-and-sync-twins.md`
- `chapters/ch07-agent/tasks/t23-sse-cache-and-stdio-bridge-modules.md`
- `chapters/ch07-agent/tasks/t24-docs-and-changelog.md`

## Task Summaries

- `t01` — Add `maybe_await`, `aclose_quietly`, and `resolve_caller_identity`; replace copies in routes, plugin, stdio, and bridge; keep inline `isawaitable` on hot per-request paths (findings 11, 12, 13).
- `t02` — Replace cold/lifecycle two-step `isawaitable` idioms in 14 MCP, core, and experimental leaf modules, delete `auth._await_value`, and simplify the redundant CORS check at `auth.py:420` (finding 11).
- `t03` — Type the router-only `MCPCore._handle_*` signatures and delete context and params re-narrowing; `_handle_tools_call` and `_with_meta` keep their `current_agent_context()` fallback for public `handle_tool_call`; share task-id extraction (findings 1, 14).
- `t04` — Remove double `Mapping` checks, own-type probes, `Any` on own types (including `CacheMCPTaskStore.__init__` at `tasks.py:658`), literal frame kinds, and cross-module private calls around `MCPCore`; narrow only the confirmation-header `decode_json` call and keep `_route_tools_call` and hot-path inline `isawaitable` (findings 2, 3, 4, 9, 11, 17, 18, 20).
- `t05` — Same class of cuts in `a2a/service.py`, `a2a/routes.py`, and `a2a/sdk.py` (findings 3, 4, 14, 17, 18, 20).
- `t06` — Move duplicated stream-host members of `MCPCore`, `A2AService`, and `AgentChatController` into one mixin (finding 16).
- `t07` — Replace six identical provider `stream_chat` bodies with one mixin (finding 15).
- `t08` — Split `AgentRuntime._run_turn` and `_consume_model` into named steps over a turn-state object.
- `t09` — Deferred (PA-34 declined): bundled providers do not define `operation`, and `ModelProvider` is a documented public user-extension protocol.
- `t10` — Turn `mcp/bridge.py::_relay_stdio_session` into a private class, fold its helpers, and narrow decode handlers (findings 20, 22).
- `t11` — Collapse 4-way telemetry/timeout copy-paste in `workflow.py:697-730` and replace 4 manual `PlanNode` copies in `planning.py` with `msgspec.structs.replace` (`workflow_store.py` and `telemetry.py` audited clean).
- `t13` — Extract `_task_to_wire` in `a2a/sdk.py`, use `msgspec.structs.replace` in `a2a/signing.py`, and remove dead `get_task`/`cancel_task` pass-throughs and untyped stream close in `a2a/grpc_routes.py` (`wire.py`, `models.py`, `core/sse_hub.py` audited clean).
- `t14` — Tighten `embeddings/_google.py` `__all__`, token cache typing, and `msgspec.DecodeError` catch, and remove `_fetch_id_token` in `embeddings/_remote.py` (`_local.py` audited clean).
- `t15` — Replace three hand-rolled package `__getattr__` chains with `agent/_lazy.py::agent_lazy_exports`, a wrapper over `lazy_exports` that keeps `MissingDependencyError` (finding 10).
- `t16` — Pure move of `MCPCore` underscore methods into `agent/mcp/_core/` mixins; `MCPCore` and public methods stay in `service.py`.
- `t17` — A2A package layout: `__all__` placement, public-before-private, single-class helpers onto classes (findings 21, 22).
- `t18` — MCP package layout after the split (findings 21, 22).
- `t19` — Layout for core, sessions, bridges, providers, runtime, telemetry, planning, controller, and the Google embedder (finding 21).
- `t20` — Approved (PA-18): move `GoogleGenAIProvider`, confirmation types, `A2AConfig`, `PushNotificationDispatcher`, and `CacheA2ATaskStore` to new modules.
- `t21` — Approved (PA-19): one backend contract per session store, remove `adk_store`, preserve all six end-user public methods, and wire `webmcp.py:137` and `skills.py:516` onto their existing helpers (findings 6, 7).
- `t22` — Deferred (PA-20 declined): keep the `Embedder()` factory, `_initialized` guards, and `*_sync` methods (finding 23).
- `t23` — Approved (PA-35): move `CacheSseStreamBroker` to `core/sse_cache.py` and rename `mcp/bridge.py` to `mcp/stdio_bridge.py`.
- `t24` — Sync knowledge chapters, `docs/reference/mcp.md`, and `CHANGELOG.md` for the internal tasks.

## Root Spec Issues

- **Cross-chapter file touches.** `t23` edits `src/py/vertebra/cli/ai.py` (one import, owned here under PA-35 per the root ordering table) and `src/py/tests/unit/cli/test_mcp_cli.py` (`ch11` scope). `t03` and `t21` rewrite tests under `src/py/tests/unit/agent/` that `ch11` later reorganizes, so `ch11` must keep depending on `ch07`.
- **`_parse_url_scheme` callers.** `ch03-data-plane` renames the helper and updates `a2a/service.py` and `mcp/models.py`; ch07 leaves both imports alone.
- **`utils/module_loader.py` stays with `ch01`.** `t15` wraps `lazy_exports` in `agent/_lazy.py` instead of changing the shared helper.

## Open Questions

- `make bench-micro` has no MCP or A2A benchmark, so it does not measure the `t04` and `t16` per-request paths directly. The worksheets also compare `test_mcp_native_mount.py` wall time. Adding an MCP micro-benchmark belongs to `ch12-tooling-enforcement` if the owner wants one.
- Four agent unit tests fail on the baseline checkout because the native extensions are stale. `make dev` must run before the first Fast Chapter Gate.

## Execution Notes

- **`t05` (`CacheA2ATaskStore._find`):** `CacheA2ATaskStore` inherits from `A2ATaskStore`, whose `save`/`reserve`/`_owned` call `self._find(task_id)`. Inlined `_load_entry` into `CacheA2ATaskStore._find` and deleted `_load_entry` instead of deleting `_find`.
- **`t06` (`MCPCore` stream-host overrides):** `MCPCore.mark_native_mount` and `MCPCore.require_python_streams` retain their locked `_broker_lock` validation overrides ahead of `StreamHostMixin` because their conflict-guard bodies differ from `A2AService` and `AgentChatController`.
- **`t17` (`_scoped_owner` in `a2a/service.py`):** Retained at module level because `src/py/tests/unit/agent/test_a2a_http_bindings.py` imports `_scoped_owner` directly.
- **`t20` (`runtime.py` line count):** `runtime.py` sits at 1,187 lines after moving `GoogleGenAIProvider` and confirmation types (-643 lines) because `t08` had previously added +177 lines (`_TurnState`, `_ModelAttempt`, and extracted step helpers) relative to the pre-`t08` 1,667-line estimate. No extra classes were moved out beyond the PA-18 list.
