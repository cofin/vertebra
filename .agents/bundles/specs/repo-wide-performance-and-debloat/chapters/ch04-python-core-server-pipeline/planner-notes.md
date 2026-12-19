# Planner Notes — ch04-python-core-server-pipeline

## Files Written

- `chapters/ch04-python-core-server-pipeline/spec.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t01-params-precompile-and-multipart-dedup.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t02-serializers-cow-cache-and-native-utils.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t03-telemetry-zpages-and-before-send-split.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t04-di-scopes-procedures-and-verb-decorators.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t05-concurrency-loops-and-channels-hardening.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t06-coercion-worker-batch-mounts-and-direct-submit.md`
- `chapters/ch04-python-core-server-pipeline/tasks/t07-builtin-middleware-supervisor-and-root-exports-debloat.md`

## Task Summaries

- `ch04:t01`: Precompute `RequestParams` multipart/nullability/body-decoder plans at startup, specialize scalar `FromPath`/`FromQuery`/`FromHeader` extraction with `headers.get()`, and deduplicate `_multipart.py` helpers.
- `ch04:t02`: Introduce shared lock-free `CopyOnWriteBoundedCache` in `utils/_weak_cache.py`, bind the default `msgspec.json.Encoder` directly on `_THREAD_ENCODER_POOL`, skip `get_pydantic_serializer` on `dict`/`list`/`Struct`, remove dead `JSONSerializer._encoder`, and directly re-export signature-identical native functions in `utils/{text,humanize}.py`.
- `ch04:t03`: Split `ExceptionDispatchContext.before_send` into mutating vs observation-only hooks, wire `_vertebra.new_trace_ids()`/`new_span_id()`, shard `ZPagesRegistry` RPC counters, bound `DbPoolRecorder` with `deque(maxlen=...)`, fix `TelemetryPlugin`'s unindexed-route open-span leak, lock `RouteLabels`, and deduplicate `telemetry/{logger,logging_setup,otel}.py`.
- `ch04:t04`: Use plain `dict` caches for single-request `"request"`/`"handler"` `DIContext` scopes, skip eager `missing_seeds` allocation under `allow_lazy_seeds=True`, specialize 0-dep/1-arg `_assemble_sync_fast_args`, cache and lock `ProcedureRouter` plans, and deduplicate HTTP verb decorators (`router.py`, `app/core.py`) and dispatch guard/invoker builders.
- `ch04:t05`: Fix `AsyncLoopShardedResource.get` cold-start duplicate factory leak, replace per-call `os.getpid()`/locks in `SyncPool` and `CapacityLimiter` with fork-epoch counters and lock-free fast paths, fix `EventLoopPool` eager-start task naming and collapse triple `create_task` wrappers, fix `ChannelBus` shutdown `QueueFull` and cross-thread fan-in, and serialize `_enter_shared_lifespan` shutdown/startup transitions.
- `ch04:t06`: Replace `coercion.py`'s `@lru_cache` + `StructMeta` bypass with `CopyOnWriteBoundedCache`, wire observation-only `before_send` and `ch02`'s `batch.has_reserved()` into `worker/{runner,runtime}.py` and `dispatch/batch.py`, defer WebSocket `req.headers.asgi_items()` to `OP_OPEN`, fix `_notify_direct_submit_from_box` identity mismatch in `background.py`, and fix `MiddlewareMountRunner.spawn_batch` idle inline loop drops.
- `ch04:t07`: Add lazy short-circuit checks in `framework/middleware/builtin.py`, collapse `vertebra/__init__.py` lazy exports into a single flat dictionary table, and deduplicate `supervisor/` helpers.

## Root Spec Issues

- Cross-chapter contract to verify during `ch02` review: `ch04:t06` expects `RequestBatch.has_reserved() -> bool` on `vertebra._vertebra.RequestBatch` (documented in root `spec.md` and `ch02` scope); `new_trace_ids()` and `new_span_id()` already exist in `src/py/vertebra/_vertebra.pyi` and require no `ch02` additions.
- Cross-chapter invariant with `ch01`: `ch04:t02` and `ch04:t06` explicitly preserve `ch01`'s thread-local custom JSON encoder fix in `_json.py`, lock-free `Worker.handle_sigterm`, and async-aware `LameDuckController` refcounting. No edits to root `spec.md` are required.

## Open Questions

None
