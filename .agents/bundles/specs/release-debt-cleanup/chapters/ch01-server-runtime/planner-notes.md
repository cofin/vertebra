# Planner Notes: ch01-server-runtime

## Files Written

- `chapters/ch01-server-runtime/spec.md`
- `chapters/ch01-server-runtime/tasks/t20-micro-benchmark-cases.md`
- `chapters/ch01-server-runtime/tasks/t01-scheduler-and-batch-checks.md`
- `chapters/ch01-server-runtime/tasks/t02-partition-batch-mount-decoding.md`
- `chapters/ch01-server-runtime/tasks/t03-asgi-fastpath-checks.md`
- `chapters/ch01-server-runtime/tasks/t04-dead-private-server-symbols.md`
- `chapters/ch01-server-runtime/tasks/t06-delete-buffered-dispatch.md`
- `chapters/ch01-server-runtime/tasks/t07-remove-vr-cls.md`
- `chapters/ch01-server-runtime/tasks/t08-fold-error-handler.md`
- `chapters/ch01-server-runtime/tasks/t09-request-probes-dispatch.md`
- `chapters/ch01-server-runtime/tasks/t10-request-probes-adapters.md`
- `chapters/ch01-server-runtime/tasks/t11-collapse-invoker-ladders.md`
- `chapters/ch01-server-runtime/tasks/t12-split-dispatch-module.md`
- `chapters/ch01-server-runtime/tasks/t13-prune-unused-utils.md`
- `chapters/ch01-server-runtime/tasks/t14-cli-theme-block-registry.md`
- `chapters/ch01-server-runtime/tasks/t15-audit-remaining-server.md`
- `chapters/ch01-server-runtime/tasks/t17-worker-readability-split.md`
- `chapters/ch01-server-runtime/tasks/t18-layout-reorder.md`
- `chapters/ch01-server-runtime/tasks/t19-docs-and-knowledge.md`
- `chapters/ch01-server-runtime/tasks/t21-audit-telemetry-cli-build.md`

## Task Summaries

- `t20` (pending, first): Add seven micro-benchmark cases (`dispatch_compiled_batch` on the native batch fast path with `use_native_batch_submit = True`, `dispatch_compiled_async_batch`, `params_extract_invoke`, `di_guard_invoke`, `host_fastpath_dispatch`, `cache_memory_get_set`, `broker_lease_checkout`) to `tools/benchmarks/micro.py`, then record `pre-cleanup` baseline on a consistent build profile (R10: ch12 file).
- `t01` (pending): Type async dispatch on `EventLoopPool`, delete scheduler and adapter `hasattr` probes, hoist per-batch constants in `Worker._process_batch`, and keep the sync-native result ladder inline.
- `t02` (pending): Delete the `hid < 0` branch, per-request compile, and path-prefix scan in `partition_batch`.
- `t03` (pending): Delete always-true scope checks in `server/_fastpath.py` and share the prebuffered-body resolver.
- `t04` (pending): Delete `RouteFastPathTable` and `create_webtransport_dispatcher`.
- `t06` (pending, PA-01 approved): Delete `dispatch_batch(async_mode=False)`, its helpers, and the four test-only helpers in `server/_dispatch.py` before splitting.
- `t07` (pending, PA-01 approved): Remove `vr_cls` from `server/_dispatch.py`, `server/worker.py`, `server/_exception_policy.py`, `supervisor/_worker.py`, `framework/_exceptions.py`, and `framework/problem_details.py`.
- `t08` (pending, PA-02 approved): Make `ExceptionDispatchContext` the only carrier of the worker error handler.
- `t09` (pending, PA-04 approved): Read `Request` attributes directly and drop upload-hook and `principal` probes in `server/_dispatch.py`, `server/worker.py`, and `server/_exception_policy.py`.
- `t10` (pending, PA-04 approved): Delete `AsgiRunner._build_scope_from_stub`, rebuild `handle_path` on a native `Request`, and drop RSGI and WSGI header duck typing.
- `t11` (pending): Specialize `_invoke_sync_scoped`/`_invoke_compiled_async` by `(has_guards, has_req_scope, has_handler_scope)`, pre-merge `effective_ctx` per route once in `Worker.run` (removing `_CONTEXT_CACHE`), move `_BACKGROUND_STREAM_TASKS` onto per-loop `EventLoopPool` slots, merge `_assemble_*_args`, and keep the sync result ladder inline.
- `t12` (pending): Pure-move split of cleaned `server/_dispatch.py` into five modules, public-only `__all__`, importer updates, and `docs/reference/server.md` (ordered after `t04`, `t10`, `t11`).
- `t13` (pending, PA-03 approved): Delete `utils/deprecation.py` and 14 internal port-over symbols while explicitly preserving `utils/uuids.py`, `utils/correlation.py`, `utils/dispatch.py`, and all end-user helpers.
- `t14` (deferred, PA-29 declined): Keep `cli/theme.py` startup/shutdown block registry because it provides end-user plugin hooks rendered by `cli/banner/renderer.py`.
- `t15` (pending): Apply 12 concrete R1/R3/R4 cuts across `server/{lanes,platform,_loops,_routing,_webtransport}.py`.
- `t17` (pending): Extract the native loop from `Worker._process_batch`, shorten `Worker.run`, move mount runners to `server/_mounts.py`, and drop private names from `worker.py::__all__`.
- `t21` (pending): Apply concrete R1/R2/R3/R4 cuts across `telemetry/{otel,logger}.py`, `cli/{workers,run}.py`, `build/codegen/{procedures,protobuf,_watch}.py`, and `utils/serializers/{_json,_msgpack,_schema}.py`.
- `t18` (pending): Public-before-private reorder of 26 files and removal of remaining private `__all__` names.
- `t19` (pending): Final changelog entries and present-tense knowledge updates for the `HandlerSpec` move, `partition_batch` prefix-fallback removal, and moved module paths.

## Root Spec Issues

- **Baseline parity and Makefile alignment:** `t20` records `make bench-baseline NAME=pre-cleanup` on a consistent build profile (`make build` for release parity, or `make dev` if both baseline and check use debug) and passes `BASELINE=pre-cleanup`. `ch12:t16` aligns the `Makefile` default `BASELINE=pre-cleanup` and Criterion re-run.
- **`_runner.py` ordering with ch08:** `t10` edits `_asgi/_runner.py` before `t18` reorders it, and `ch08`'s PA-21 trailer-frame task edits `_runner.py` after `t18`.
- **R10 for tools:** `t20` edits `tools/benchmarks/micro.py` and `src/py/tests/unit/test_benchmarks_cli.py`, and `t06`–`t08` and `t12` update `micro.py` calls/imports; `ch12-tooling-enforcement` leaves all seven new benchmark cases in place.

## Open Questions

- `t10`: confirm whether `Request.from_parts` splits a `?query` suffix. If it does not, route the native constructor argument gap through `/flow:revise`.
- `t02`: confirm with `git grep -n "Request.from_parts" src/py/vertebra` before deleting the path-prefix scan in `partition_batch` that no production code builds a mount request without a mount id.
