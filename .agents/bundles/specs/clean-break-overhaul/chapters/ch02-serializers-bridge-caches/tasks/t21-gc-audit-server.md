---
type: Task
id: "ch02:t21"
chapter_id: ch02-serializers-bridge-caches
title: "Audit explicit gc=False structs & is_struct checks across vertebra.server"
description: "Remove gc=False from all 23 cyclic-capable msgspec.Struct definitions across 14 vertebra.server modules while preserving gc=False on verified acyclic structs, and adopt msgspec.inspect.is_struct."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/server/_args.py:60-75"
  - "src/py/vertebra/server/_asgi/_queues.py:42-58"
  - "src/py/vertebra/server/_asgi/_websocket.py:24-40"
  - "src/py/vertebra/server/_dispatch.py:90-110"
  - "src/py/vertebra/server/_dispatch.py:650-662"
  - "src/py/vertebra/server/_exception_policy.py:52-75"
  - "src/py/vertebra/server/_exception_policy.py:426-445"
  - "src/py/vertebra/server/_fastpath_core.py:62-135"
  - "src/py/vertebra/server/_fastpath_core.py:222-255"
  - "src/py/vertebra/server/_guards.py:78-105"
  - "src/py/vertebra/server/_handler_spec.py:86-115"
  - "src/py/vertebra/server/_handler_spec.py:190-230"
  - "src/py/vertebra/server/_offload.py:110-124"
  - "src/py/vertebra/server/_realtime.py:50-68"
  - "src/py/vertebra/server/_realtime.py:305-315"
  - "src/py/vertebra/server/_responses.py:86-102"
  - "src/py/vertebra/server/_route_matcher.py:206-222"
  - "src/py/vertebra/server/_routing.py:110-128"
  - "src/py/vertebra/server/_websocket_routes.py:60-78"
files:
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/server/_asgi/_queues.py
  - src/py/vertebra/server/_asgi/_websocket.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_exception_policy.py
  - src/py/vertebra/server/_fastpath_core.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_offload.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_route_matcher.py
  - src/py/vertebra/server/_routing.py
  - src/py/vertebra/server/_websocket_routes.py
tests:
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
estimated_loc: 70
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: server-fastpath-core
    resource: "repo:src/py/vertebra/server/_fastpath_core.py::CompiledRouteBase"
    title: "Fastpath compiled route and handler plan structs"
  - id: server-handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::HandlerSpec"
    title: "Worker handler specification structs"
tags:
  - gc-safety
  - msgspec
  - server
completed_at: 2026-12-12T20:43:00Z
blocked_reason: null
---

## Objective & Scope Boundary

Remove explicit `gc=False` from every cyclic-capable `msgspec.Struct` in `src/py/vertebra/server/` (23 structs across 14 files, `#344`) while preserving `gc=False` on verified acyclic primitive/flat-tuple structs (for example `_AsyncErrorStub` in `src/py/vertebra/server/_responses.py`, `CompressionOffloadSpec`/`CorsOffloadSpec` in `src/py/vertebra/server/_offload.py`, and `DiscoveryMatch`/`MethodNotAllowedMatch`/`NotFoundMatch` in `src/py/vertebra/server/_route_matcher.py`), and adopt `msgspec.inspect.is_struct` in `src/py/vertebra/server/_dispatch.py` and `src/py/vertebra/server/_fastpath_core.py` (`#345`)[^server-fastpath-core][^server-handler-spec].

Audited `src/py/vertebra/server/_asgi/_ws_bridge.py` directly: it contains zero `gc=False` structs, so no edit is required there. Because `ch02` runs before `ch01-wire-routing-discovery`, auditing `ResponseContentType` (`src/py/vertebra/server/_responses.py:90`) and `_RouteEntry`/`_CatchAllEdge` (`src/py/vertebra/server/_route_matcher.py:208, 215`) directly here ensures `ch02:t26`'s AST GC guard passes with zero path exclusions before `ch01` runs its response-framing refactors and deletes `_route_matcher.py`.

Out of scope: Wire Protocol v2 framing, `Router` migration, and response-framing refactors (`ch01-wire-routing-discovery`).

## Bounded Read Manifest

Read only the targeted class headers and `isinstance(..., msgspec.Struct)` lines listed in `read_set` across the 14 `server/` modules.

## Contracts & Edge Cases

1. **Remove `gc=False` from the 23 audited cyclic-capable structs (`#344`)**:
   - `src/py/vertebra/server/_args.py:65` — `_ParamPlan` (`default: Any`)
   - `src/py/vertebra/server/_asgi/_queues.py:47` — `AsgiResponse` (`headers: list[...]`, `body: bytes | memoryview`)
   - `src/py/vertebra/server/_asgi/_websocket.py:28` — `WebSocketHandshakeResult` (`headers: list[...]`)
   - `src/py/vertebra/server/_dispatch.py:94` — `BatchDispatchPlan` (`list[tuple[...]]`)
   - `src/py/vertebra/server/_exception_policy.py:57` and `src/py/vertebra/server/_exception_policy.py:430` — `ExceptionDispatchContext`, `_PreparedExceptionDispatch`
   - `src/py/vertebra/server/_fastpath_core.py:66`, `src/py/vertebra/server/_fastpath_core.py:82`, `src/py/vertebra/server/_fastpath_core.py:225`, `src/py/vertebra/server/_fastpath_core.py:238` — `CompiledRouteBase`, `CompiledRoute`, `QueryParamSpec`, `CompiledHandlerPlan`
   - `src/py/vertebra/server/_guards.py:81` and `src/py/vertebra/server/_guards.py:93` — `_GuardArg`, `_GuardPlan`
   - `src/py/vertebra/server/_handler_spec.py:90`, `src/py/vertebra/server/_handler_spec.py:194`, `src/py/vertebra/server/_handler_spec.py:212` — `HandlerSpec`, `_ResolvedHandlerContext`, `_CompiledHandlerPlan`
   - `src/py/vertebra/server/_offload.py:113` — `OffloadPlan` (holds `static_mounts: tuple[StaticMountOffloadSpec, ...]` where `StaticMountOffloadSpec` holds `headers: dict[str, str]`; keep strictly acyclic sibling offload specs `gc=False`)
   - `src/py/vertebra/server/_realtime.py:54` and `src/py/vertebra/server/_realtime.py:307` — `RealtimeRequest` (`headers: Any`) and `_Entry` (`mount: LiveStateTicketMount`, `socket: RoomSocket`, `loop: asyncio.AbstractEventLoop`)
   - `src/py/vertebra/server/_responses.py:90` — `ResponseContentType` (`encode: BodyEncoder | None`, where `BodyEncoder` is a `Callable`; keep `_AsyncErrorStub` at line 257 `gc=False`)
   - `src/py/vertebra/server/_route_matcher.py:208` and `src/py/vertebra/server/_route_matcher.py:215` — `_RouteEntry` (`route: Route`) and `_CatchAllEdge` (`entry: _RouteEntry`; keep `DiscoveryMatch`, `MethodNotAllowedMatch`, and `NotFoundMatch` `gc=False`)
   - `src/py/vertebra/server/_routing.py:113` — `ExtractedRoute` (`param_types: dict`, `handler: Any`)
   - `src/py/vertebra/server/_websocket_routes.py:63` — `WebSocketRouteMatch` (`raw_path_params: dict`, `path_params: dict`)
2. **Adopt `msgspec.inspect.is_struct` (`#345`)**:
   - `src/py/vertebra/server/_dispatch.py:655` and `src/py/vertebra/server/_fastpath_core.py:129`: replace `isinstance(..., msgspec.Struct)` with `is_struct(...)`.
3. **Preserve verified acyclic structs**: Keep `gc=False` untouched on flat primitive/flat-tuple structs in `server/`.

## Test Matrix

- `test_dispatch_handler_spec.py`: verify `HandlerSpec`, `BatchDispatchPlan`, `CompiledRouteBase`, `ExceptionDispatchContext`, `_GuardPlan`, `OffloadPlan`, `_Entry`, `ResponseContentType`, `_RouteEntry`, and `_CatchAllEdge` report `__struct_config__.gc is True`, and verify a cyclic reference through `CompiledHandlerPlan` / `HandlerSpec` collects under `gc.collect()` (`weakref.ref` returns `None`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_args.py src/py/vertebra/server/_asgi/_queues.py src/py/vertebra/server/_asgi/_websocket.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/_exception_policy.py src/py/vertebra/server/_fastpath_core.py src/py/vertebra/server/_guards.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_offload.py src/py/vertebra/server/_realtime.py src/py/vertebra/server/_responses.py src/py/vertebra/server/_route_matcher.py src/py/vertebra/server/_routing.py src/py/vertebra/server/_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/server/_fastpath_core.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/_offload.py src/py/vertebra/server/_realtime.py src/py/vertebra/server/_responses.py src/py/vertebra/server/_route_matcher.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/server/test_dispatch.py -q --tb=short
```

## Acceptance Criteria

- All 23 audited cyclic-capable structs in `vertebra.server` run with `gc=True`.
- `server/_dispatch.py` and `server/_fastpath_core.py` use `msgspec.inspect.is_struct`.
- All ruff, mypy, and pytest checks exit `0`.
