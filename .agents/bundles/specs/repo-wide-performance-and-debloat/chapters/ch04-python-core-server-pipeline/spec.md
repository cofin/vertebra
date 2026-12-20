---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch04-python-core-server-pipeline
title: "Python Core Server and Request Pipeline"
description: "Optimize Python request parameter decoding, response coercion, JSON serialization, telemetry/zPages fast-path preservation, single-request DI scopes, worker batch dispatch, concurrency primitives, and non-breaking core runtime debloat (-5,670 to -6,730 LOC)."
status: stable
state: active
planning_status: complete
depends_on_chapters:
  - ch02-rust-ipc-http-pyo3
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: e9935926
last_reviewed_commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: root-spec
    resource: ../../spec.md
    title: "Root multi-chapter performance and debloat specification"
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: py-params-req
    resource: repo:src/py/vertebra/framework/params/request.py::RequestParams
    title: "Startup-compiled request parameter and body extractor"
  - id: py-multipart
    resource: repo:src/py/vertebra/framework/params/_multipart.py::is_multipart_upload_annotation
    title: "Multipart annotation inspection and body decoding"
  - id: py-coercion
    resource: repo:src/py/vertebra/server/responses/coercion.py::_classify_return_type
    title: "Response return-type classifier and async submission pipeline"
  - id: py-json-ser
    resource: repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer
    title: "Default msgspec JSON serializer and typed decoder cache"
  - id: py-schema-ser
    resource: repo:src/py/vertebra/utils/serializers/_schema.py::get_thread_json_encoder
    title: "Thread-local msgspec encoder pool"
  - id: py-exceptions
    resource: repo:src/py/vertebra/server/dispatch/exceptions.py::ExceptionDispatchContext
    title: "Exception dispatch context and before_send hook pipeline"
  - id: py-telemetry
    resource: repo:src/py/vertebra/framework/telemetry.py::TelemetryPlugin
    title: "TelemetryPlugin request span lifecycle and trace propagation"
  - id: py-platform
    resource: repo:src/py/vertebra/server/platform.py::ZPagesRegistry
    title: "ZPagesRegistry RPC statistics and ZPagesPlugin hooks"
  - id: py-otel
    resource: repo:src/py/vertebra/telemetry/otel.py::TraceContext
    title: "W3C TraceContext generation and DbPoolRecorder"
  - id: py-plugins
    resource: repo:src/py/vertebra/framework/plugins.py::RouteLabels
    title: "RouteLabels handler-index lookup cache"
  - id: py-di-ctx
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "Scoped DI runtime context and provider cells"
  - id: py-procedures
    resource: repo:src/py/vertebra/framework/routing/procedures.py::ProcedureRouter
    title: "Typed RPC ProcedureRouter compilation and guard enforcement"
  - id: py-dispatch-args
    resource: repo:src/py/vertebra/server/dispatch/arguments.py::_assemble_sync_fast_args
    title: "Compiled handler argument assemblers and invoker factories"
  - id: py-worker-runner
    resource: repo:src/py/vertebra/server/worker/runner.py::Worker
    title: "Worker batch loop, native fast paths, and WebSocket forwarding"
  - id: py-background
    resource: repo:src/py/vertebra/server/responses/background.py::_invoke_on_complete
    title: "Direct-submit completion callback dispatcher"
  - id: py-lifespan
    resource: repo:src/py/vertebra/server/worker/lifespan.py::_enter_shared_lifespan
    title: "Reference-counted shared application lifespan manager"
  - id: py-channels
    resource: repo:src/py/vertebra/server/channels.py::ChannelBus
    title: "In-process and bridged channel pub/sub fan-out bus"
  - id: py-loops
    resource: repo:src/py/vertebra/server/loops.py::EventLoopPool
    title: "Sharded event loop pool and shard task naming"
  - id: py-mount-mw
    resource: repo:src/py/vertebra/server/mounts/middleware.py::MiddlewareMountRunner
    title: "Root middleware runner wrapping protocol mounts"
  - id: py-pool
    resource: repo:src/py/vertebra/utils/concurrency/_pool.py::AsyncLoopShardedResource
    title: "Loop-sharded resources, SyncPool, and CapacityLimiter"
  - id: py-builtin-mw
    resource: repo:src/py/vertebra/framework/middleware/builtin.py::CORSMiddleware
    title: "Python fallback middleware implementations"
  - id: py-root-init
    resource: repo:src/py/vertebra/__init__.py
    title: "Top-level vertebra lazy export dispatch"
tags:
  - python
  - server
  - performance
  - debloat
  - params
  - serializers
  - telemetry
  - di
---

# Python Core Server and Request Pipeline

<!-- truth: start -->
- **Chapter ID**: `ch04-python-core-server-pipeline` under `repo-wide-performance-and-debloat` (`depends_on_chapters: ["ch02-rust-ipc-http-pyo3"]`).
- **Performance target**: Achieve +25–200% throughput and latency improvements across JSON/Struct routes, parameter extraction, DI scopes, Telemetry/ZPages-enabled servers, WebSocket frames, and concurrency utilities.
- **Debloat target**: Remove `-5,670` to `-6,730` production LOC across `framework/`, `server/`, `telemetry/`, `utils/`, `supervisor/`, and root `vertebra/__init__.py` with zero breaking API or typing changes.
- **Concurrency and safety fixes**: Fix `TelemetryPlugin` unindexed-route open-span leaks, `RouteLabels` and `ProcedureRouter` 3.14t races, `_notify_direct_submit_from_box` identity mismatch, `_enter_shared_lifespan` startup/shutdown race, `ChannelBus` shutdown `QueueFull` crash and cross-thread fan-in, `EventLoopPool` eager-start naming race, `MiddlewareMountRunner.spawn_batch` idle inline loop drop, and `AsyncLoopShardedResource.get` cold-start leak.
- **Task structure**: 7 strictly disjoint tasks (`ch04:t01`..`ch04:t07`); 6 tasks run independently in parallel (`t01`–`t05`, `t07`) and unblock integration task `t06`.
- **Cross-chapter contracts**: Consumes `RequestBatch.has_reserved()` and `Headers.get_last()` from `ch02` (with sequence/mapping fallbacks), exposes multi-plugin session-teardown discovery in `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` for `ch06:t06` (`AlchemyPlugin`), and preserves `ch01` 3.14t JSON encoder, lock-free `handle_sigterm`, and `LameDuckController` fixes.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

This chapter delivers Requirement R4 from the root specification (`repo-wide-performance-and-debloat`) across Vertebra's Python core runtime (`~59,365` prod LOC)[^root-spec][^repo-audit]. Primary-source inspection shows avoidable per-request reflection, bypassed caches, lock contention on free-threaded Python `3.14t`/`3.15t`, disabled Rust batch fast paths when observability plugins attach, and duplicated boilerplate across seven core subsystems[^repo-audit].

Objectives:
1. Precompute body decoding and specialize scalar parameter extraction in `framework/params/`[^py-params-req][^py-multipart].
2. Fix the `StructMeta` cache bypass in `coercion.py`, bind thread-local JSON encoders directly, share a lock-free copy-on-write bounded cache helper, and directly re-export native text/humanize functions[^py-coercion][^py-json-ser][^py-schema-ser].
3. Split `before_send` into response-mutating and observation-only hooks so `TelemetryPlugin` and `ZPagesPlugin` preserve `drive_native_batch` and batched `submit_batch_raw`, while fixing telemetry leaks, lock contention, and logging duplication[^py-exceptions][^py-telemetry][^py-platform][^py-otel][^py-plugins].
4. Optimize single-request `DIContext` scopes, specialize 0-dep/1-arg sync argument assembly, cache and lock `ProcedureRouter` plans, and share HTTP verb decorator and guard factories[^py-di-ctx][^py-procedures][^py-dispatch-args].
5. Consume `batch.has_reserved()` from `ch02`, eliminate eager WebSocket header copies on data frames, fix six worker/channel/loop/mount/concurrency bugs, add lazy checks to builtin middleware, and trim `-5,670` to `-6,730` LOC across the chapter[^py-worker-runner][^py-background][^py-lifespan][^py-channels][^py-loops][^py-mount-mw][^py-pool][^py-builtin-mw][^py-root-init].

### 1.2 Upstream Dependencies & Chapter Ordering

- **`ch02-rust-ipc-http-pyo3` dependency**: Task `ch04:t01` consumes `Headers.get_last(name: str) -> str | None` (`ch02:t07`, with `headers.get_all(name)[-1]` fallback for non-native mappings) to preserve last-wins semantics for repeated headers without list allocations, and task `ch04:t06` consumes `RequestBatch.has_reserved() -> bool` (`ch02:t07`) on `vertebra._vertebra.RequestBatch` (falling back to Python iteration only for non-`RequestBatch` test doubles)[^py-params-req][^py-worker-runner].
- **Preserved `ch01` invariants**: `ch04:t02` preserves `ch01`'s thread-local custom JSON encoder safety on `3.14t`/`3.15t`, and `ch04:t06` preserves `ch01`'s lock-free `Worker.handle_sigterm` and async-aware `LameDuckController` refcounting[^root-spec].
- **Internal concurrency**: Six tasks (`t01`, `t02`, `t03`, `t04`, `t05`, `t07`) have zero mutual dependencies and disjoint file/test ownership; only `t06` waits on `t02`, `t03`, and `t05` for shared cache, observation-hook, and loop-pool contracts.

### 1.3 Code Analysis & Subsystem Summary

| Task | Subsystem | Key Inspected Symbols | Primary Bottlenecks & Bugs |
|---|---|---|---|
| `ch04:t01` | `framework/params/` | `RequestParams._decode_body`, `is_multipart_upload_annotation` | Per-request `get_type_hints()`, duplicate `Content-Type` lookup, `get_all()` list alloc for scalar headers, duplicated `_multipart.py` helpers |
| `ch04:t02` | `utils/serializers/`, `utils/{_weak_cache,text,humanize}.py` | `JSONSerializer`, `_ThreadEncoderPool`, `get_pydantic_serializer` | Thread-local dict lookup per JSON encode, Pydantic checks on `dict`/`list`/`Struct`, dead `_encoder`, repeated CoW cache code, 19 thin native wrappers |
| `ch04:t03` | `framework/{telemetry,plugins}.py`, `server/{platform,dispatch/exceptions}.py`, `telemetry/` | `ExceptionDispatchContext`, `TelemetryPlugin`, `ZPagesRegistry`, `RouteLabels`, `TraceContext`, `DbPoolRecorder` | Observability hooks disabling native batch fast paths, open-span leak on unindexed routes, global `ZPagesRegistry._lock` RPC contention, unlocked `RouteLabels`, unbounded `DbPoolRecorder`, Python `os.urandom`/`secrets` trace IDs |
| `ch04:t04` | `framework/{di,routing,app}/`, `server/dispatch/{arguments,handlers,guards}.py` | `DIContext`, `ProcedureRouter`, `_assemble_sync_fast_args`, `get`..`http_query` | `_ProviderCell` lock/condition allocs in single-request scopes, eager `missing_seeds` set comprehension, uncached procedure bindings & unlocked `_procedures`, 15 repeated verb decorators, duplicated guard/invoker code |
| `ch04:t05` | `utils/concurrency/_pool.py`, `server/{loops,channels,worker/lifespan}.py` | `AsyncLoopShardedResource`, `SyncPool`, `CapacityLimiter`, `EventLoopPool`, `ChannelBus`, `_enter_shared_lifespan` | Cold-start factory leak, per-call `os.getpid()` + locks, eager-start task naming race & triple wrapper, shutdown `QueueFull` crash & off-loop fan-in, shared lifespan startup/shutdown race |
| `ch04:t06` | `server/{responses,worker,dispatch/batch,mounts/middleware,protocols/asgi/ws_bridge}.py` | `_classify_return_type`, `_invoke_on_complete`, `Worker._process_batch`, `MiddlewareMountRunner.spawn_batch` | `StructMeta` cache bypass on all Struct returns, `_notify_direct_submit_from_box` identity bug, Python reserved-id batch scan, eager WS header conversion on data frames, idle inline loop drop |
| `ch04:t07` | `framework/middleware/builtin.py`, `__init__.py`, `supervisor/` | `CORSMiddleware`, `ProxyHeadersMiddleware`, `CompressionMiddleware`, `RequestLoggingMiddleware`, `__getattr__` | Eager header/body materialization in fallback middleware, 16-branch lazy export scan in `__init__.py`, duplicated `supervisor/` helpers |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R4.1 — Startup-Precompiled Params & Scalar Specialization (`ch04:t01`)**: `RequestParams.__init__` precomputes `_is_multipart_target`, `_is_static_multipart_media`, `_allows_none_body`, and direct `_body_decoder`, eliminating per-request `get_type_hints()` and duplicate `Content-Type` header lookups[^py-params-req][^py-multipart]. Scalar `FromPath`/`FromQuery`/`FromHeader` extractors use `headers.get_last(wire_name)` (from `ch02:t07`, with `headers.get_all(wire_name)[-1]` fallback for non-native mappings) to preserve last-wins repeated-header semantics without list allocation and run direct coercion when unconstrained; `_multipart.py` deduplicates wrapper/union/sequence/payload/error helpers against `declaration.py` and `markers.py`.
- **R4.2 — Lock-Free CoW Caches, Direct Thread-Local JSON Encoder & Native Re-Exports (`ch04:t02`)**: Provide `CopyOnWriteBoundedCache[K, V]` in `utils/_weak_cache.py` and share it across `_json.py`, `_msgpack.py`, `pydantic.py`, and `coercion.py`[^py-json-ser]. Bind the default `msgspec.json.Encoder` directly on `_THREAD_ENCODER_POOL` in `_schema.py`, skip `get_pydantic_serializer` on `dict`/`list`/`msgspec.Struct`, remove dead `JSONSerializer._encoder`, and directly re-export signature-identical `_native_*` functions in `utils/text.py` and `utils/humanize.py`[^py-schema-ser].
- **R4.3 — Observation-Only `before_send` Split & Telemetry/ZPages Hardening (`ch04:t03`)**: Split `ExceptionDispatchContext.before_send` into `mutating_before_send` and `observation_before_send` while keeping `before_send` intact for API compatibility[^py-exceptions]. Mark `ZPagesPlugin` and `_RequestSpanHook` observation-only (adding observation marker attribute(s) to `_RequestSpanHook.__slots__` or exposing class/property attributes, and exposing ONE unified direct-submit callback on `_RequestSpanHook` that both finalizes the span and returns compact `traceparent` header bytes so default `TelemetryPlugin(propagate_trace_headers=True)` stays on `submit_batch_raw` with matching `span_id`s while preserving `set_header_if_absent` on `Response`), switch `TraceContext` to `_vertebra.new_trace_ids()`/`new_span_id()`, shard `ZPagesRegistry` RPC counters, bound `DbPoolRecorder` with `deque(maxlen=...)`, fix `TelemetryPlugin`'s unindexed-route open-span leak, lock `RouteLabels`, and deduplicate `telemetry/{logger,logging_setup,otel}.py`[^py-telemetry][^py-platform][^py-otel][^py-plugins].
- **R4.4 — Fast Request DI Scopes, Procedure Caching, Session-Teardown Discovery & Routing/Dispatch Debloat (`ch04:t04`)**: Use a plain `dict` cache in single-request `"request"`/`"handler"` `DIContext` scopes while keeping `_ProviderCell` for shared outer scopes, and skip eager `missing_seeds` set allocation when `allow_lazy_seeds=True`[^py-di-ctx]. Extend `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` to query every registered session-teardown plugin in `app_state` (both `sqlspec_plugin` and `alchemy_plugin`, or a shared session-teardown plugin protocol/registry) so `AlchemyPlugin` (`ch06:t06`) adopts ADR-011 route-scoped teardown without app-global hooks. Specialize 0-dep and 1-arg `_assemble_sync_fast_args`, cache `ProcedureRouter` bindings and lock `_procedures`/`_registry_cache`, share HTTP verb decorator factories across `router.py` and `app/core.py`, and deduplicate guard/invoker builders across `procedures.py` and `server/dispatch/`[^py-procedures][^py-dispatch-args].
- **R4.5 — Concurrency, EventLoopPool, ChannelBus & Lifespan Hardening (`ch04:t05`)**: Fix `AsyncLoopShardedResource.get` cold-start duplicate factory leak via per-loop single-flight synchronization, eliminate per-call `os.getpid()` syscalls and redundant lock acquisitions in `SyncPool`/`CapacityLimiter`, fix `EventLoopPool` eager-start naming race and collapse triple `create_task` wrappers, fix `ChannelBus` shutdown `QueueFull` crash and cross-thread fan-in, and fix `_enter_shared_lifespan` concurrent startup/shutdown race[^py-pool][^py-loops][^py-channels][^py-lifespan].
- **R4.6 — Coercion Cache Fix, Worker/Batch Fast Paths & Mount Dispatch (`ch04:t06`)**: Replace `@lru_cache` + `type(raw_type) is not type` bypass in `coercion.py` with `CopyOnWriteBoundedCache` gated by identity-safe metaclass check so `msgspec.Struct` hits O(1) cache[^py-coercion]. Consume `batch.has_reserved()` and lazy WS `OP_OPEN`-only headers in `worker/runner.py`, fix `_notify_direct_submit_from_box` identity mismatch across `background.py`/`runner.py`/`batch.py`, wire observation-only `before_send` through `runtime.py`/`runner.py`/`batch.py`/`coercion.py` preserving `drive_native_batch` and `submit_batch_raw`, and fix `MiddlewareMountRunner.spawn_batch` idle inline loop drop[^py-worker-runner][^py-background][^py-mount-mw].
- **R4.7 — Lazy Builtin Middleware & Core Debloat (`ch04:t07`)**: Add lazy short-circuit checks in `CORSMiddleware`, `ProxyHeadersMiddleware`, `CompressionMiddleware`, and `RequestLoggingMiddleware`, replace the 16-branch lazy export chain in `vertebra/__init__.py` with a flat dictionary table, and deduplicate `supervisor/` helpers[^py-builtin-mw][^py-root-init].

### Shared Contracts & Interfaces

- **`CopyOnWriteBoundedCache[K, V]` (`src/py/vertebra/utils/_weak_cache.py`)**: Lock-free `get(key)` reading an immutable-by-convention dict reference, with lock-protected copy-on-write `set(key, value)` / `get_or_compute(key, factory)` evicting the oldest entry at `maxsize` (handling unhashable keys via `TypeError` passthrough).
- **Observation-Only `before_send` Contract (`src/py/vertebra/server/dispatch/exceptions.py`)**:
  - `mark_observation_before_send(hook) -> hook` tags hooks with `__vertebra_observation_only__ = True` (slotted hook classes like `_RequestSpanHook` include `__vertebra_observation_only__` in `__slots__` or expose it as a class/property attribute to avoid `AttributeError`).
  - `ExceptionDispatchContext` exposes `mutating_before_send`, `observation_before_send`, `has_mutating_before_send`, and `has_observation_before_send`.
  - `has_custom_pipeline` is `True` only when `exception_handlers`, `after_exception`, `mutating_before_send`, `debug`, or `error_handler` is set (with `merge_route` guarded by `and not self.has_observation_before_send` so app-level observation hooks are never dropped when a route declares custom `exception_handlers`/`type_encoders`), keeping `submit_batch_raw` active on sync paths and `drive_native_batch` active on async zero-header observation hooks (`ZPagesPlugin`, `TelemetryPlugin(propagate_trace_headers=False)`) while async header-emitting observation hooks (`propagate_trace_headers=True`) submit via `_await_async_item` (`active_submit_raw` + appended compact `traceparent` bytes on plain returns, or `hook(resp, req)` on explicit `Response` objects to preserve `set_header_if_absent`).
  - `apply_observation_before_send_sync(request, status, hooks) -> bytes | None` and `apply_observation_before_send_async(request, status, hooks) -> bytes | None` invoke each hook's unified direct-submit callback (`on_direct_submit(request, status) -> bytes | None`) without allocating `Response`, finalizing the span/metric and concatenating any returned compact binary header bytes (such as `traceparent`) atomically with matching `span_id`s.
- **Multi-Plugin Session-Teardown Discovery (`src/py/vertebra/server/dispatch/handlers.py`)**: `_route_captures_response_status` queries every registered session-teardown plugin in `app_state` (both `sqlspec_plugin` and `alchemy_plugin`, or a shared session-teardown plugin protocol/registry exposing `route_requires_session_teardown(registry, direct_keys, *, has_di_context=...)`) so route-scoped status capture works uniformly for `SQLSpecPlugin` and `AlchemyPlugin` (`ch06:t06`).
- **Direct-Submit Box Helper (`src/py/vertebra/server/responses/background.py`)**: Single canonical `_notify_direct_submit_from_box(ctx, request, status_box, *, scheduler=None)` and `_set_status_box(box, status_code)` recognized by both `_invoke_on_complete` (passing `scheduler`) and `_invoke_on_complete_async` (awaiting `_notify_direct_submit_async`).
- **Native Header & Batch Contracts (`ch02:t07` -> `ch04:t01`, `ch04:t06`)**: `Headers.get_last(name: str) -> str | None` (`ch04:t01`, with `headers.get_all(name)[-1]` fallback for non-native mappings) and `RequestBatch.has_reserved() -> bool` (`ch04:t06`, falling back to sequence scanning only for Python list/tuple test doubles).
- **Caller -> Interface -> Collaborator**:
  - `RequestParams._decode_body` -> precomputed `_body_decoder` -> `TypeCodecPlan.decode_request` / `decode_multipart_body`.
  - `Worker._process_native_batch` -> `ExceptionDispatchContext.has_mutating_before_send` -> `submit_batch_raw` / `drive_native_batch` + `apply_observation_before_send_sync`.
  - `MiddlewareMountRunner.spawn_batch` -> `EventLoopPool.spawn_batch` -> idle inline `run_until_complete` or running shard task set.

### Non-Goals / Out-of-Scope

- Do not modify Rust crates (`src/rs/*`), `.pyi` stubs owned by `ch02`/`ch03`, or companion `pyproject.toml` files.
- Do not change SQLSpec, Python DB drivers (`src/py/vertebra/db/`), framework extensions (`src/py/vertebra/extensions/`), CLI, or subdomain packages (`queues`, `security`, `auth`, `frontend`, `email`, `cache`, `storage`, `embeddings`, `agent`, `wasm`).
- Do not break any public symbol name, `__all__` export, typed `__init__` parameter, overload, or exception status/payload format.
- Do not collapse specialized zero-guard/zero-DI leaf invokers into generic reflection loops.

### Failure Modes / Invariants

- **Custom metaclass safety (`coercion.py`)**: `_classify_return_type` only inserts `raw_type` into `CopyOnWriteBoundedCache` when `type(raw_type).__hash__ is type.__hash__ and type(raw_type).__eq__ is type.__eq__`, preventing arbitrary user metaclass hooks from running on response classification while still caching `type`, `msgspec.Struct` (`StructMeta`), `ABCMeta`, `EnumType`, and Pydantic models.
- **Mixed mutating + observation `before_send` ordering**: Whenever `has_mutating_before_send` is `True`, all `before_send` hooks execute in original registration order via `apply_before_send_sync`/`apply_before_send_async` so observation hooks observe mutated status codes.
- **Free-threaded `3.14t`/`3.15t` safety**: Thread-local `msgspec.json.Encoder` instances are never shared across threads (preserving `ch01`'s fix); `RouteLabels`, `ProcedureRouter`, `ZPagesRegistry`, `CopyOnWriteBoundedCache`, and `AsyncLoopShardedResource` uphold race-free reads and updates under concurrent threads.
- **Fork safety (`SyncPool`, `CapacityLimiter`)**: Replacing per-call `os.getpid()` with `os.register_at_fork(after_in_child=...)` epoch counters resets executors and semaphores immediately after `os.fork()` on POSIX platforms while falling back safely where `register_at_fork` is unavailable.
- **Lifespan serialization**: `_enter_shared_lifespan` keeps the per-app entry locked until `stack_to_close.close()` completes before allowing any new entrant to run `startup()` on the same `app_obj`.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/6 files documented]` — every OKF knowledge chapter below is owned by `ch08:t09` (cross-chapter present-tense OKF knowledge sync); `ch04` tasks do not edit `.agents/bundles/knowledge/`:

- [ ] `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` (`ch08:t09`) — Document `batch.has_reserved()` consumption, lazy WebSocket `OP_OPEN` header conversion, and observation-only `before_send` fast-path preservation.
- [ ] `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` (`ch08:t09`) — Document `RequestParams` startup precomputation, `CopyOnWriteBoundedCache`, single-request `DIContext` dict cache, and 0-dep/1-arg sync argument specialization.
- [ ] `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` (`ch08:t09`) — Document direct thread-local `Encoder` binding, `dict`/`list`/`Struct` Pydantic-check bypass, and native `text`/`humanize` re-exports.
- [ ] `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md` (`ch08:t09`) — Retire resolved `TelemetryPlugin` unindexed-route span leak, `ChannelBus` shutdown `QueueFull`, `MiddlewareMountRunner` idle inline loop drop, and `_enter_shared_lifespan` race limitations.
- [ ] `.agents/bundles/knowledge/domains/server/worker-and-protocols.md` (`ch08:t09`) — Update `coercion.py` return-type cache citation from `_cached_return_kind` to `_classify_return_type` / `CopyOnWriteBoundedCache` and document observation-only `before_send` fast paths.
- [ ] `.agents/bundles/knowledge/domains/framework/routing-and-app.md` (`ch08:t09`) — Document shared HTTP verb decorator factories and locked/cached `ProcedureRouter` execution plans.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Target Files (Disjoint) |
|---|---|---|---|
| R4.1 | `ch04:t01` | `behavior_tdd` | `framework/params/{request,_multipart,declaration,markers}.py` |
| R4.2 | `ch04:t02` | `behavior_tdd` | `utils/_weak_cache.py`, `utils/serializers/{_schema,_json,_msgpack,_zero_copy,pydantic}.py`, `utils/{text,humanize}.py` |
| R4.3 | `ch04:t03` | `regression_tdd` | `server/dispatch/exceptions.py`, `framework/{telemetry,plugins}.py`, `server/platform.py`, `telemetry/{otel,logger,logging_setup}.py` |
| R4.4 | `ch04:t04` | `behavior_tdd` | `framework/di/_context.py`, `framework/routing/{procedures,router}.py`, `framework/app/core.py`, `server/dispatch/{arguments,handlers,guards}.py` |
| R4.5 | `ch04:t05` | `regression_tdd` | `utils/concurrency/_pool.py`, `server/{loops,channels,worker/lifespan}.py` |
| R4.6 | `ch04:t06` | `regression_tdd` | `server/responses/{coercion,background}.py`, `server/worker/{runner,runtime}.py`, `server/dispatch/batch.py`, `server/protocols/asgi/ws_bridge.py`, `server/mounts/middleware.py` |
| R4.7 | `ch04:t07` | `behavior_tdd` | `framework/middleware/builtin.py`, `__init__.py`, `supervisor/{integration,_worker,_supervisor}.py` |

## 5. Implementation Plan

- [ ] `ch04:t01` — Precompute `RequestParams` body/multipart plans, specialize scalar extraction, and deduplicate `_multipart.py` (`tasks/t01-params-precompile-and-multipart-dedup.md`)
- [x] [c1b23b00] `ch04:t02` — Add `CopyOnWriteBoundedCache`, optimize thread-local JSON serialization, skip builtin Pydantic checks, and re-export native text/humanize helpers (`tasks/t02-serializers-cow-cache-and-native-utils.md`)
- [x] [194bdc6e] `ch04:t03` — Split `before_send` observation hooks, shard `ZPagesRegistry` RPC counters, use native trace IDs, bound `DbPoolRecorder`, fix `TelemetryPlugin` span leak, lock `RouteLabels`, and deduplicate telemetry logging (`tasks/t03-telemetry-zpages-and-before-send-split.md`)
- [x] [84021335] `ch04:t04` — Optimize single-request `DIContext` dict scopes, specialize sync fast args, cache/lock `ProcedureRouter`, and deduplicate HTTP verb decorators and dispatch invokers (`tasks/t04-di-scopes-procedures-and-verb-decorators.md`)
- [x] [f306a2c6] `ch04:t05` — Harden `AsyncLoopShardedResource`, `SyncPool`, `CapacityLimiter`, `EventLoopPool`, `ChannelBus`, and `_enter_shared_lifespan` (`tasks/t05-concurrency-loops-and-channels-hardening.md`)
- [ ] `ch04:t06` — Fix `coercion.py` `StructMeta` cache bypass, wire observation `before_send` and `batch.has_reserved()` into worker/batch dispatch, fix `_notify_direct_submit_from_box` and `MiddlewareMountRunner.spawn_batch`, and make WS headers lazy (`tasks/t06-coercion-worker-batch-mounts-and-direct-submit.md`)
- [x] [e9935926] `ch04:t07` — Add lazy checks to builtin fallback middleware, collapse `vertebra/__init__.py` lazy export table, and trim `supervisor/` duplication (`tasks/t07-builtin-middleware-supervisor-and-root-exports-debloat.md`)

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/vertebra/__init__.py src/py/vertebra/framework/params src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/routing/procedures.py src/py/vertebra/framework/routing/router.py src/py/vertebra/framework/app/core.py src/py/vertebra/framework/middleware/builtin.py src/py/vertebra/framework/telemetry.py src/py/vertebra/framework/plugins.py src/py/vertebra/server/responses src/py/vertebra/server/dispatch src/py/vertebra/server/worker src/py/vertebra/server/mounts/middleware.py src/py/vertebra/server/protocols/asgi/ws_bridge.py src/py/vertebra/server/channels.py src/py/vertebra/server/loops.py src/py/vertebra/server/platform.py src/py/vertebra/telemetry src/py/vertebra/utils/_weak_cache.py src/py/vertebra/utils/serializers src/py/vertebra/utils/concurrency/_pool.py src/py/vertebra/utils/text.py src/py/vertebra/utils/humanize.py src/py/vertebra/supervisor
uv run --no-sync mypy src/py/vertebra/framework/params src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/telemetry.py src/py/vertebra/framework/plugins.py src/py/vertebra/framework/middleware/builtin.py src/py/vertebra/server/responses/coercion.py src/py/vertebra/server/responses/background.py src/py/vertebra/server/dispatch/exceptions.py src/py/vertebra/server/worker/runner.py src/py/vertebra/server/worker/lifespan.py src/py/vertebra/server/channels.py src/py/vertebra/server/loops.py src/py/vertebra/server/platform.py src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/concurrency/_pool.py
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_platform.py src/py/tests/unit/telemetry/test_plugin.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/utils/test_concurrency.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `active` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_verified_checkpoint: e9935926`).
- **Progress**: `5/7` tasks completed (`t02`–`t05`, `t07`); `ch04:t01` and `ch04:t06` ready immediately after `ch02` rebuilds `EXT=core` (`Headers.get_last` and `RequestBatch.has_reserved`).
- **Next step**: Execute `ch04` tasks in parallel batches and run the Fast Chapter Gate plus `make bench-micro` against the `ch01` baseline; all 6 listed OKF knowledge chapters sync in `ch08:t09`.

[^root-spec]: `../../spec.md`
[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^py-params-req]: `src/py/vertebra/framework/params/request.py::RequestParams`
[^py-multipart]: `src/py/vertebra/framework/params/_multipart.py::is_multipart_upload_annotation`
[^py-coercion]: `src/py/vertebra/server/responses/coercion.py::_classify_return_type`
[^py-json-ser]: `src/py/vertebra/utils/serializers/_json.py::JSONSerializer`
[^py-schema-ser]: `src/py/vertebra/utils/serializers/_schema.py::get_thread_json_encoder`
[^py-exceptions]: `src/py/vertebra/server/dispatch/exceptions.py::ExceptionDispatchContext`
[^py-telemetry]: `src/py/vertebra/framework/telemetry.py::TelemetryPlugin`
[^py-platform]: `src/py/vertebra/server/platform.py::ZPagesRegistry`
[^py-otel]: `src/py/vertebra/telemetry/otel.py::TraceContext`
[^py-plugins]: `src/py/vertebra/framework/plugins.py::RouteLabels`
[^py-di-ctx]: `src/py/vertebra/framework/di/_context.py::DIContext`
[^py-procedures]: `src/py/vertebra/framework/routing/procedures.py::ProcedureRouter`
[^py-dispatch-args]: `src/py/vertebra/server/dispatch/arguments.py::_assemble_sync_fast_args`
[^py-worker-runner]: `src/py/vertebra/server/worker/runner.py::Worker`
[^py-background]: `src/py/vertebra/server/responses/background.py::_invoke_on_complete`
[^py-lifespan]: `src/py/vertebra/server/worker/lifespan.py::_enter_shared_lifespan`
[^py-channels]: `src/py/vertebra/server/channels.py::ChannelBus`
[^py-loops]: `src/py/vertebra/server/loops.py::EventLoopPool`
[^py-mount-mw]: `src/py/vertebra/server/mounts/middleware.py::MiddlewareMountRunner`
[^py-pool]: `src/py/vertebra/utils/concurrency/_pool.py::AsyncLoopShardedResource`
[^py-builtin-mw]: `src/py/vertebra/framework/middleware/builtin.py::CORSMiddleware`
[^py-root-init]: `src/py/vertebra/__init__.py`
