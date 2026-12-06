---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch01-server-runtime
parent_flow: release-debt-cleanup
title: "Server Dispatch, CLI, Build, and Utilities"
description: "Remove test-only dispatch paths, hot-path over-checks, duplicated invoker ladders, and internal utils cruft, then split server/_dispatch.py and server/worker.py into readable modules."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
current_task: null
last_verified_checkpoint: 70fdff55
last_reviewed_commit: 70fdff55
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:36:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:45:00Z" }
verified:
  - by: agent:flow-executor
    at: "2026-12-06T06:36:00Z"
    commit: 70fdff55
tags:
  - cleanup
  - server
  - dispatch
  - hot-path
  - utils
  - python
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup spec with R1-R9 and the Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout audit: Server Dispatch, CLI, Build, and Utilities"
  - id: dispatch
    resource: src/py/vertebra/server/_dispatch.py
    title: "Handler compilation, batch partitioning, and dispatch"
  - id: worker
    resource: src/py/vertebra/server/worker.py
    title: "Worker batch loop and mount runners"
  - id: exception-policy
    resource: src/py/vertebra/server/_exception_policy.py
    title: "ExceptionDispatchContext and exception handling"
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native Request, RequestBatch, AsgiScope, and Response stubs"
  - id: hot-path-pattern
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: "Hot-path caching and async dispatch pattern"
  - id: utils-pattern
    resource: .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
    title: "Serialization and utilities pattern"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: server-reference
    resource: docs/reference/server.md
    title: "Server API reference paths"
  - id: micro
    resource: tools/benchmarks/micro.py
    title: "Python micro-benchmark suite run by make bench-micro"
---

# Server Dispatch, CLI, Build, and Utilities (`ch01-server-runtime`)

<!-- truth: start -->
- The request object on every server path is the native `vertebra._vertebra.Request`; `_AsyncErrorStub` is the only other request-shaped type on async error paths [^native-stub] [^root-spec].
- `Worker._process_batch` (via `Worker._process_native_batch`) and `dispatch_batch` run one async-native dispatch path typed on `EventLoopPool` and `Response`, with no buffered dispatch mode or `vr_cls` parameter [^scout].
- `partition_batch` accepts compiled `dict[int, HandlerSpec]` tables only and decodes mounts strictly via `MOUNT_HANDLER_BASE | idx` [^dispatch].
- `ExceptionDispatchContext` is the single carrier of the worker `error_handler`; `Worker.run` pre-merges per-route `HandlerSpec.exception_context` at startup and `EventLoopPool` tracks background stream tasks per loop [^exception-policy] [^worker].
- Dispatch is split cleanly across five modules all under 1,000 lines (`_handler_spec.py`, `_guards.py`, `_args.py`, `_responses.py`, `_dispatch.py`), and mount runners live in `server/_mounts.py` [^dispatch].
- `utils/deprecation.py` and 13 unused internal port-over symbols are removed (`is_dict` stays for preserved `is_schema_or_dict`); all end-user utilities (`uuids.py`, `correlation.py`, `dispatch.py`, and live helpers) and `cli/theme.py` plugin hooks (`t14` deferred) stay intact [^utils-pattern].
- `tools/benchmarks/micro.py` covers 15 micro-benchmark cases (including native sync/async batch dispatch, params, DI/guards, Starlette fast path, `SyncCacheStore`, and `LeaseBroker`), passing `baseline check --baseline pre-cleanup` [^micro].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter cleans `src/py/vertebra/{server,supervisor,cli,build,utils,telemetry,wasm}/` and the root modules [^root-spec]. A reader opening `server/_dispatch.py` today meets a test-only dispatch mode, a response-class parameter that is always `Response`, and per-request probes for attributes the native `Request` cannot have. After this chapter, the dispatch path reads as one specialized, contention-free production path split across five modules [^scout].

### 1.1 Scope & Deliverables

- Seven micro-benchmark cases measuring native sync/async batch dispatch, params, DI/guards, host fast path, `SyncCacheStore` memory hit/miss, and `LeaseBroker` checkout [^micro].
- Logic and approved public cuts in `server/_dispatch.py`, `server/worker.py`, `server/_exception_policy.py`, `server/_fastpath.py`, `server/_asgi/_runner.py`, `server/_rsgi/_adapter.py`, and `server/_wsgi/_adapter.py`.
- Removal of `vr_cls` from `framework/_exceptions.py` and `framework/problem_details.py` under PA-01.
- Deletion of `utils/deprecation.py` and 14 internal port-over symbols in `utils/` (PA-03) and dead private symbols in `server/_fastpath_core.py` and `server/_webtransport.py`.
- Specialized `(has_guards, has_req_scope, has_handler_scope)` invokers, per-route pre-merged `effective_ctx` in `Worker.run`, and per-loop `_BACKGROUND_STREAM_TASKS` tracking while keeping the sync-native result ladder inline.
- A pure-move split of the cleaned `server/_dispatch.py` into `_handler_spec.py`, `_guards.py`, `_args.py`, `_responses.py`, and `_dispatch.py`.
- Extraction of the merged native loop from `Worker._process_batch` and a move of `_AsgiMountRunner` next to `server/_mounts.py`.
- Concrete R1–R4 cuts in `server/{lanes,platform,_loops,_routing,_webtransport}.py` (`t15`) and telemetry/CLI/codegen/serializers (`t21`).
- Public-before-private ordering in 26 files, then docs, changelog, and knowledge updates.

### 1.2 Code Analysis & Seam Summary

| Area | Seam | Finding |
| --- | --- | --- |
| Buffered dispatch | `_dispatch.py::dispatch_batch` (`if not async_mode:` branch) | Test-only branch plus six helpers [^dispatch] |
| Response class | `vr_cls` in `_dispatch.py`, `_exception_policy.py`, `framework/_exceptions.py`, `framework/problem_details.py` | Always `Response` in production |
| Request probes | `_dispatch.py::_iter_request_upload_resources`, `_resolve_security_context_sync` | Attributes a frozen pyclass cannot hold |
| Mount decode | `_dispatch.py::partition_batch` | `hid < 0` branch, per-request compile, path scan |
| Scheduler typing | `_dispatch.py::_schedule_coros`, `worker.py::_instantiate_mount_runners` | `hasattr` on `EventLoopPool` |
| Error carrier | `worker.py::Worker.__init__`, `_dispatch.py::_resolve_exception_context` | `error_handler` passed beside context; `_CONTEXT_CACHE` per-request dict contention |
| Invoker ladders | `_dispatch.py::_compile_handler_spec_core`, `_BACKGROUND_STREAM_TASKS` | Guard/DI scope ladder written three times; process-global stream task set |
| ASGI fastpath | `_fastpath.py::wrap_asgi_fastpath`, `_probe_and_cache_prebuffered_body` | Always-true `hasattr` checks, body re-implementation |
| Runner stubs | `_asgi/_runner.py::AsgiRunner._build_scope_from_stub` | Duck-typed request scope builder |
| Utilities | `utils/deprecation.py` and 14 internal symbols in `config_tools.py`, `type_guards.py`, `type_converters.py`, `module_loader.py` | Unused internal/port-over cruft; end-user utilities preserved [^utils-pattern] |
| Benchmarks | `tools/benchmarks/micro.py::run_all_micro_benchmarks` | Missing native batch dispatch, async dispatch, params, DI/guards, host fast path, cache, and broker cases [^micro] |

Audit findings confirmed during refinement:

- `_asgi/_runner.py::_InlineAsgiRequest` is live (`AsgiRunner.handle_path` builds it); `t10` replaces it with native `Request.from_parts`.
- All 13 `suppress(Exception)` blocks in `telemetry/plugin.py` guard external OTel SDK and eviction cleanup boundaries and stay untouched.
- `cli/theme.py::register_startup_block` and `register_shutdown_block` are end-user plugin hooks rendered by `cli/banner/renderer.py`; PA-29 is declined (`t14` deferred).
- The CLI, build, and utils audit (`t21`) narrows to the 10 modules with concrete R1–R4 sites (`telemetry/{otel,logger}.py`, `cli/{workers,run}.py`, `build/codegen/{procedures,protobuf,_watch}.py`, `utils/serializers/{_json,_msgpack,_schema}.py`); the other audited files in those packages are clean.
- Five server modules (`_mounts.py`, `_asgi/_queues.py`, `_asgi/_ws_bridge.py`, `_realtime.py`, `_wsgi/_frameworks.py`) are clean and excluded from `t15`.
- Run `make dev` (or `make build` for release parity) before `t20` so the local `_vertebra` extension exposes `Request.state`.

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies R1 through R6, R9, and R10 from the root spec to its scope [^root-spec].

- **R1:** Delete probes on `Request`, `RequestBatch`, `EventLoopPool`, `RsgiAdapter`, `AsgiScope`, and Vertebra structs (`t01`, `t02`, `t03`, `t09`, `t10`, `t15`, `t21`).
- **R2:** Narrow broad `except Exception` sites in `cli/run.py` and `build/codegen/_watch.py` (`t21`).
- **R3:** Specialize invokers, merge `_assemble_*_args`, extract `_bind_future_task`, and deduplicate serializer fallback encoders (`t11`, `t15`, `t21`).
- **R4:** Delete buffered dispatch, `vr_cls`, `error_handler` duplication, internal utils cruft, and dead private symbols (`t04`, `t06`, `t07`, `t08`, `t13`, `t15`, `t21`).
- **R5:** Order public before private in 26 files and drop private names from `__all__` (`t12`, `t17`, `t18`).
- **R6:** Split cleaned `server/_dispatch.py` and extract the worker loop (`t12`, `t17`).
- **R9:** Update docs, changelog, and knowledge chapters (`t06`–`t10`, `t12`, `t13`, `t19`).
- **R10:** `t20` edits `tools/benchmarks/micro.py` and its test (`ch12-tooling-enforcement` owns them). `t07` edits `framework/_exceptions.py`, `framework/problem_details.py`, and their tests (assigned to ch01). `t12` updates `_dispatch` import lines in tests outside this scope.

### 2.1 Module Layout After the Split

| Module | Holds |
| --- | --- |
| `server/_handler_spec.py` | `HandlerSpec`, `compile_handler_spec`, `compile_handler_table`, specialized invoker builders, post-guard seeding |
| `server/_guards.py` | Guard plans, `_reject_sync_guard_result`, `_enforce_guards_sync`, `_enforce_guards_async`, security-context resolvers |
| `server/_args.py` | Seeds and `_assemble_*_args` |
| `server/_responses.py` | Coercion, headers, streaming, special returns, `_submit_coerced`, `_await_async_item`, `_resolve_exception_context` |
| `server/_dispatch.py` | `BatchDispatchPlan`, `partition_batch`, `dispatch_batch`, scheduling, executor |

Each module's `__all__` lists public names only. Underscore names in `__all__` are private, so removing them needs no register row [^root-spec].

### 2.2 Classification by Task

| Task | Class |
| --- | --- |
| `t20` | `equivalent` (measurement only) |
| `t01`, `t03`, `t11`, `t12`, `t17`, `t18` | `equivalent` |
| `t02`, `t04`, `t15`, `t21` | `behavior_change`, internal |
| `t06`, `t07` (PA-01), `t08` (PA-02), `t09`, `t10` (PA-04), `t13` (PA-03) | `behavior_change`, public (approved) |
| `t14` (PA-29) | `deferred` (`deferred_by: "user"`) |

### 2.3 Chapter Keep List

- `cli/plugin_registry.py`, `cli/inspect_cmd.py`, `cli/ai.py`, and `build/codegen/_metadata.py`: `getattr` probes of Litestar, FastAPI, Starlette, Flask, and Django objects.
- `server/_fastpath_core.py::serialize_litestar_http_exception`, `serialize_starlette_http_exception`, `_is_loaded_instance`, and `_LazyFastPathProvider`: framework detection and foreign exception shapes.
- `server/_fastpath.py::send_asgi_direct` probe for `send_raw_response`, because `send` may come from a foreign ASGI server.
- `server/_dispatch.py::_reject_sync_guard_result`: fail-closed security check.
- `telemetry/plugin.py`: all 13 `suppress(Exception)` calls guard external OTel SDK and eviction cleanup boundaries.
- `wasm/__init__.py` and the optional third-party version probes in `telemetry/otel.py`.
- `telemetry/db_propagation.py` probes of foreign connection objects.
- `server/_wsgi/_frameworks.py` probes of Flask and Django objects.
- `build/packaging/standalone.py` `raise ValueError` sites: user manifest validation.
- `cli/theme.py` startup/shutdown block registry (`PA-29` declined; `t14` deferred).
- End-user utilities in `utils/{uuids,correlation,dispatch}.py` and preserved helpers in `config_tools.py`, `type_guards.py`, `type_converters.py`, `module_loader.py`.
- Root `__init__.py` lazy `__getattr__` imports and `cli/js.py` click commands.
- `supervisor/`: no cuts beyond the `_coerce_response` call signature.
- `RsgiAdapter.__call__` and `WsgiAdapter.__call__` acceptance of `RequestBatch | Iterable[Request]`, which is public.

### 2.4 Non-Goals / Out-of-Scope

- Framework-side `request.principal` reads; `ch02-framework` owns the framework half of PA-04.
- The `cli/ai.py` import of the MCP stdio bridge; `ch07` owns it (PA-35).
- Trailer-frame code in `server/_asgi/_runner.py`; `ch08` owns it (PA-21) and edits `_runner.py` after `t18`.
- Test files outside the tests this chapter's cuts break; `ch11-tests-core` reorganizes them.
- `_InlineAsgiRequest` deletion as dead code; it is live and `t10` replaces it.
- New lint rules and `Makefile` default `BASELINE=pre-cleanup` alignment; `ch12-tooling-enforcement` owns them.

### 2.5 Failure Modes / Invariants

- Exact-type fast paths such as `isinstance(raw, _RAW_BUFFER_TYPES)` on handler return values stay, because handler returns are user data.
- `_AsyncErrorStub` keeps `request_id`, `method`, and `path`, so error paths can read them directly.
- Never extract `_route_sync_result(...)` as a per-request call frame inside `Worker._process_batch`'s sync-native inner loop; keep the sync result ladder inline.
- A `make bench-check BASELINE=pre-cleanup` regression beyond threshold (on the matching build profile) reverts the task commit and marks the task `blocked` with the measurement.
- Moves keep type imports under `TYPE_CHECKING` and add no function-local imports.
- `except BaseException` blocks that roll back and re-raise stay.

## 3. Documentation & OKF Knowledge Plan

`[13/13 files documented]`

| Target | Change | Task |
| --- | --- | --- |
| `docs/reference/server.md` | `HandlerSpec` path moves to `vertebra.server._handler_spec` | `t12` |
| `docs/changelog/index.md`, `CHANGELOG.md` | One entry per approved row PA-01 to PA-04 | `t06`–`t10`, `t13` |
| `docs/changelog/index.md`, `CHANGELOG.md` | `HandlerSpec` move and `partition_batch` fallback removal | `t19` |
| `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` | Drop `error_handler is None` (`t08`); drop `partition_batch` fallback, `_CONTEXT_CACHE`, and old `HandlerSpec` path (`t19`) [^hot-path-pattern] | `t08`, `t19` |
| `.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md` | Drop the boundary-safe prefix fallback | `t19` |
| `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` | Drop the prefix fallback; link moved dispatch symbols | `t19` |
| `.agents/skills/python-framework/references/routing-di-and-extensions.md` | Link moved dispatch symbols | `t19` |
| `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` | Remove `deprecation.py` and 14 deleted internal symbols [^utils-pattern] | `t13` |
| `.agents/bundles/knowledge/architecture/runtime/platform-and-lifecycle.md` | Drop buffered-batch wording (`t06`); update `_AsgiMountRunner` location (`t19`) | `t06`, `t19` |
| `.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md` | Drop `async_mode=True` from `before_send` limitation (`t06`); moved paths (`t19`) | `t06`, `t19` |
| `.agents/bundles/knowledge/domains/server/worker-and-protocols.md` | New module paths for moved dispatch and mount symbols | `t19` |
| Other knowledge chapters citing `server/_dispatch.py` | Link the module that holds each symbol | `t19` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| Hot-path measurement | `t20` |
| R1 | `t01`, `t02`, `t03`, `t09`, `t10`, `t15`, `t21` |
| R2 | `t21` |
| R3 | `t11`, `t15`, `t21` |
| R4 | `t04`, `t06`, `t07`, `t08`, `t13`, `t15`, `t21` |
| R5 | `t12`, `t17`, `t18` |
| R6 | `t12`, `t17` |
| R9 | `t06`, `t07`, `t08`, `t09`, `t10`, `t12`, `t13`, `t19` |
| R10 | `t07`, `t12`, `t20` |
| PA-01 | `t06`, `t07` |
| PA-02 | `t08` |
| PA-03 | `t13` |
| PA-04 | `t09`, `t10` |
| PA-29 (declined) | `t14` (deferred) |

## 5. Implementation Plan

`t20` runs first. All approved PA cuts (`t06`–`t10`, `t13`) run before the `server/_dispatch.py` split (`t12`), layout reorder (`t18`), and final docs pass (`t19`), with every shared file (`test_routing.py`, `test_asgi.py`, `test_rsgi_protocol.py`, `CHANGELOG.md`, `docs/changelog/index.md`) strictly serialized [^root-spec].

- **Dispatch and PA chain:** `t20` -> `t01` -> `t02` -> `t06` -> `t07` -> `t08` -> `t09` -> `t11` -> `t12` -> `t17` -> `t15` -> `t18` -> `t19`.
- **Adapters and utils PA branch:** `t09` -> `t10` -> `t13` -> `t19` (and `t12` waits on `t10` and `t04` so `test_routing.py`, `test_asgi.py`, and `test_rsgi_protocol.py` never overlap).
- **Independent tasks:** `t03` (after `t20`), `t04`, and `t21` touch disjoint files; `t15` waits on `t04` and `t17`; `t18` waits on `t03`, `t15`, and `t21`.
- **Deferred:** `t14` (PA-29 declined by user; no downstream dependents).

- [x] [4b00a0cd] ch01-server-runtime:t20 — Add micro-benchmark cases for dispatch, cache, and broker paths (tasks/t20-micro-benchmark-cases.md)
- [x] [4c83b515] ch01-server-runtime:t01 — Remove scheduler, batch, and per-batch recomputation checks (tasks/t01-scheduler-and-batch-checks.md)
- [x] [4c83b515] ch01-server-runtime:t02 — Simplify `partition_batch` mount decoding (tasks/t02-partition-batch-mount-decoding.md)
- [x] [0c245588] ch01-server-runtime:t03 — Strip ASGI fastpath over-checks (tasks/t03-asgi-fastpath-checks.md)
- [x] [3af12431] ch01-server-runtime:t04 — Delete dead private server symbols (tasks/t04-dead-private-server-symbols.md)
- [x] [805926ed] ch01-server-runtime:t06 — Delete buffered dispatch and test-only helpers (PA-01) (tasks/t06-delete-buffered-dispatch.md)
- [x] [6f299858] ch01-server-runtime:t07 — Remove `vr_cls` threading (PA-01) (tasks/t07-remove-vr-cls.md)
- [x] [6f299858] ch01-server-runtime:t08 — Fold `error_handler` into `ExceptionDispatchContext` (PA-02) (tasks/t08-fold-error-handler.md)
- [x] [69cf2691] ch01-server-runtime:t09 — Drop request attribute probes in dispatch (PA-04) (tasks/t09-request-probes-dispatch.md)
- [x] [d2b9a516] ch01-server-runtime:t10 — Drop duck-typed requests in protocol adapters (PA-04) (tasks/t10-request-probes-adapters.md)
- [x] [2d868ae1] ch01-server-runtime:t11 — Collapse invoker ladders and optimize hot-path dispatch (tasks/t11-collapse-invoker-ladders.md)
- [x] [a79e8a7b] ch01-server-runtime:t12 — Split `server/_dispatch.py` into five modules (tasks/t12-split-dispatch-module.md)
- [x] [9742d412] ch01-server-runtime:t13 — Delete internal port-over cruft in `vertebra.utils` (PA-03) (tasks/t13-prune-unused-utils.md)
- [x] [c111e2ea] ch01-server-runtime:t17 — Extract worker loop and move mount runners (tasks/t17-worker-readability-split.md)
- [x] [a8da415c] ch01-server-runtime:t15 — Cut R1, R3, and R4 sites in server lanes, platform, loops, routing, and webtransport (tasks/t15-audit-remaining-server.md)
- [x] [99d4dd5a] ch01-server-runtime:t21 — Cut R1, R2, R3, and R4 sites in telemetry, CLI, codegen, and serializers (tasks/t21-audit-telemetry-cli-build.md)
- [x] [d0435909] ch01-server-runtime:t18 — Order public before private in 26 files (tasks/t18-layout-reorder.md)
- [x] [42790b7e] ch01-server-runtime:t19 — Update docs, changelog, and knowledge (tasks/t19-docs-and-knowledge.md)
- [-] ch01-server-runtime:t14 — Delete the CLI theme block registry (PA-29) (tasks/t14-cli-theme-block-registry.md)

### Before the First Task

```bash
make build
```

Record the build profile (`make build` for release parity, or `make dev` if iterating in debug mode) and run `make bench-baseline NAME=pre-cleanup` as the last step of `t20`, then compare like-for-like with `make bench-check BASELINE=pre-cleanup`.

### Fast Chapter Gate

```bash
uv run --no-sync ruff check src/py/vertebra/server src/py/vertebra/utils src/py/vertebra/telemetry src/py/vertebra/cli src/py/vertebra/build src/py/vertebra/supervisor
uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/utils src/py/tests/unit/telemetry src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/test_utils_init.py -q --tb=short
```

The server, utils, and telemetry suites finish in about 20 seconds on the baseline build. `make bench-check BASELINE=pre-cleanup` runs at chapter end because it exceeds 60 seconds.

## 6. Current State & Remaining Plan Snapshot

All 18 active tasks in `ch01-server-runtime` are `completed` and reviewed at `70fdff55` (`t14` deferred by user under declined PA-29). Static lint (`ruff`, `mypy`, `pyright`), full `ch01` tests (`1,181 passed`), `baseline check --baseline pre-cleanup`, and dual independent reviews pass.

Provenance: [^layout-pattern], [^server-reference].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup spec with R1-R9 and the Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout audit: Server Dispatch, CLI, Build, and Utilities.
[^dispatch]: `src/py/vertebra/server/_dispatch.py` — Handler compilation, batch partitioning, and dispatch.
[^worker]: `src/py/vertebra/server/worker.py` — Worker batch loop and mount runners.
[^exception-policy]: `src/py/vertebra/server/_exception_policy.py` — ExceptionDispatchContext and exception handling.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, RequestBatch, AsgiScope, and Response stubs.
[^hot-path-pattern]: `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` — Hot-path caching and async dispatch pattern.
[^utils-pattern]: `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` — Serialization and utilities pattern.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^server-reference]: `docs/reference/server.md` — Server API reference paths.
[^micro]: `tools/benchmarks/micro.py` — Python micro-benchmark suite run by make bench-micro.
