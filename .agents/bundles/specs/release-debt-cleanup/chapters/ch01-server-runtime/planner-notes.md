# Planner Notes: ch01-server-runtime

## Files Written

- `chapters/ch01-server-runtime/spec.md`
- `chapters/ch01-server-runtime/tasks/t01-scheduler-and-batch-checks.md`
- `chapters/ch01-server-runtime/tasks/t02-partition-batch-mount-decoding.md`
- `chapters/ch01-server-runtime/tasks/t03-asgi-fastpath-checks.md`
- `chapters/ch01-server-runtime/tasks/t04-dead-private-server-symbols.md`
- `chapters/ch01-server-runtime/tasks/t05-telemetry-suppress-review.md`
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
- `chapters/ch01-server-runtime/tasks/t16-audit-cli-build-utils.md`
- `chapters/ch01-server-runtime/tasks/t17-worker-readability-split.md`
- `chapters/ch01-server-runtime/tasks/t18-layout-reorder.md`
- `chapters/ch01-server-runtime/tasks/t19-docs-and-knowledge.md`
- `chapters/ch01-server-runtime/tasks/t20-micro-benchmark-cases.md`
- `chapters/ch01-server-runtime/tasks/t21-audit-telemetry-cli-build.md`

## Task Summaries

- `t20` (pending, first): Add `dispatch_compiled_batch`, `params_extract_invoke`, `di_guard_invoke`, and `host_fastpath_dispatch` to `tools/benchmarks/micro.py`, then record the `pre-cleanup` baseline (R10: ch12 file).
- `t01` (pending): Type async dispatch on `EventLoopPool`, delete scheduler and adapter `hasattr` probes, and hoist per-batch constants in `Worker._process_batch`.
- `t02` (pending): Delete the `hid < 0` branch, per-request compile, and path-prefix scan in `partition_batch`.
- `t03` (pending): Delete always-true scope checks in `server/_fastpath.py` and share the prebuffered-body resolver.
- `t04` (pending): Delete `RouteFastPathTable` and `create_webtransport_dispatcher`.
- `t05` (pending): Keep `suppress(Exception)` in `telemetry/plugin.py` only around cleanup and OpenTelemetry SDK calls.
- `t11` (pending): Collapse the invoker ladder, `_assemble_*_args` copies, sync and async twins, and the result-coercion ladder on the current code.
- `t12` (pending): Pure-move split of `server/_dispatch.py` into five modules, public-only `__all__`, importer updates, and `docs/reference/server.md`.
- `t17` (pending): Extract the native loop from `Worker._process_batch`, shorten `Worker.run`, move mount runners to `server/_mounts.py`, and drop private names from `worker.py::__all__`.
- `t15` (pending): Audit and cut ten server modules, including `_realtime.py`, `_webtransport.py`, and `_wsgi/_frameworks.py`.
- `t16` (pending): Audit and cut `cli/run.py`, `cli/dev.py`, `build/packaging`, `build/spa.py`, `utils/serializers`, `typing.py`, and `_typing.py`.
- `t21` (pending): Audit and cut `telemetry/{otel,logger,db_propagation}.py`, `cli/{workers,inspect_cmd}.py`, `build/{_vite,_import_map}.py`, and `build/codegen/`.
- `t18` (pending): Public-before-private reorder of 26 files and removal of remaining private `__all__` names.
- `t19` (pending): Changelog entries and present-tense knowledge updates for the unblocked tasks, including the prefix-fallback and moved-path citations.
- `t06` (blocked, PA-01): Delete `dispatch_batch(async_mode=False)`, its helpers, and the four test-only helpers on the post-split paths.
- `t07` (blocked, PA-01): Remove `vr_cls` from the server modules, supervisor, `framework/_exceptions.py`, and `framework/problem_details.py`.
- `t08` (blocked, PA-02): Make `ExceptionDispatchContext` the only carrier of the worker error handler and drop `_CONTEXT_CACHE`.
- `t09` (blocked, PA-04): Read `Request` attributes directly and drop upload-hook and `principal` probes in the split dispatch modules.
- `t10` (blocked, PA-04): Delete `AsgiRunner._build_scope_from_stub`, rebuild `handle_path` on a native `Request`, and drop RSGI and WSGI header duck typing.
- `t13` (blocked, PA-03): Delete three utils modules and about 40 unused utils symbols.
- `t14` (blocked, PA-29): Delete the `cli/theme.py` block registry.

## Root Spec Issues

- **Baseline timing.** The root Verification Commands section records `make bench-baseline NAME=pre-cleanup` before the first task. `t20` must run first so the baseline includes the new cases. The root text should say the baseline is recorded at the end of `ch01-server-runtime:t20`.
- **`_runner.py` ordering with ch08.** The root row says ch08's PA-21 task runs after ch01 finishes its `_runner.py` edits. ch01's unblocked edit is `t18` (reorder only). `t10` (blocked, PA-04) also edits `_runner.py`, in the scope builder and `handle_path`, not the trailer-frame code. The row could say "after `ch01-server-runtime:t18`; whichever of ch01 `t10` and the ch08 task lands second rebases".
- **R10 for tools.** `t20` edits `tools/benchmarks/micro.py` and `src/py/tests/unit/test_benchmarks_cli.py`. `ch12-tooling-enforcement` should leave the four new cases in place. Blocked tasks `t06` to `t08` also update the `micro.py` `dispatch_batch` call.
- **Deferred dependencies.** The blocked tail chains `t06` -> `t07` -> `t08` -> `t09` -> `t10` because they edit the same files. The chapter treats a `deferred` dependency as satisfied, so a declined row does not stall later rows. The root spec could state this rule for every chapter.

## Open Questions

- `t10`: whether `Request.from_parts` splits a `?query` suffix. If it does not, `handle_path(query=...)` needs a native constructor argument or a `/flow:revise` decision.
- `t02`: the path-prefix scan in `partition_batch` is removed on the claim that every mount request carries a mount id from Rust. The worksheet makes the worker confirm this with a grep before deleting.
- No micro case drives `Worker._process_batch`; `t17` relies on the chapter-end `make bench-check` for the worker loop.
