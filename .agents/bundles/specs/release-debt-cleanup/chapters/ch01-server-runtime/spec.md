---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch01-server-runtime
parent_flow: release-debt-cleanup
title: "Server Dispatch, CLI, Build, and Utilities"
description: "Remove test-only dispatch paths, hot-path over-checks, duplicated invoker ladders, and unused utilities, then split server/_dispatch.py and server/worker.py into readable modules."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 1
plan_commit: 83450587
current_task: "ch01-server-runtime:t20"
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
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
- The request object on every server path is the native `vertebra._vertebra.Request`; `_AsyncErrorStub` is the only other request-shaped type on error paths [^native-stub] [^root-spec].
- `Worker._process_batch` and `dispatch_batch(async_mode=True)` are the production dispatch path; the buffered `async_mode=False` branch serves tests only [^scout].
- `partition_batch` receives a compiled `dict[int, HandlerSpec]`, and Rust encodes mounts as `MOUNT_HANDLER_BASE | idx` [^dispatch].
- `ExceptionDispatchContext` carries the worker error handler; the separate `error_handler` argument re-merges it through `_CONTEXT_CACHE` [^exception-policy] [^worker].
- `server/_dispatch.py` holds 3,657 lines and `_compile_handler_spec_core` holds 879 [^dispatch].
- `utils/{dispatch,correlation,deprecation}.py` and about 30 `vertebra.utils` symbols have no production caller; the knowledge chapter lists them [^utils-pattern].
- Register rows PA-01, PA-02, PA-03, PA-04, and PA-29 gate the public cuts; their tasks stay blocked until approved [^root-spec].
- Unblocked tasks run first on the current code; blocked tasks run last on the post-split module paths [^root-spec].
- `t20` adds micro-benchmark cases for dispatch, params, DI and guards, and one host fast path; hot-path tasks compare those cases before and after [^micro].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter cleans `src/py/vertebra/{server,supervisor,cli,build,utils,telemetry,wasm}/` and the root modules [^root-spec]. A reader opening `server/_dispatch.py` today meets a test-only dispatch mode, a response-class parameter that is always `Response`, and per-request probes for attributes the native `Request` cannot have. After this chapter, the dispatch path reads as one production path split across five modules [^scout].

### 1.1 Scope & Deliverables

- Micro-benchmark cases that measure the code the hot-path tasks change [^micro].
- Logic cuts in `server/_dispatch.py`, `server/worker.py`, `server/_exception_policy.py`, `server/_fastpath.py`, `server/_asgi/_runner.py`, `server/_rsgi/_adapter.py`, `server/_wsgi/_adapter.py`, and `telemetry/plugin.py`.
- Removal of `vr_cls` from `framework/_exceptions.py` and `framework/problem_details.py` under PA-01.
- Deletion of unused utilities in `utils/` and dead private symbols in `server/_fastpath_core.py` and `server/_webtransport.py`.
- A pure-move split of `server/_dispatch.py` into `_handler_spec.py`, `_guards.py`, `_args.py`, `_responses.py`, and `_dispatch.py`.
- Extraction of the merged native loop from `Worker._process_batch` and a move of `_AsgiMountRunner` next to `server/_mounts.py`.
- Audit-and-cut passes over every module in scope that the scout did not audit.
- Public-before-private ordering in 26 files, then docs, changelog, and knowledge updates.

### 1.2 Code Analysis & Seam Summary

| Area | Seam | Finding |
| --- | --- | --- |
| Buffered dispatch | `_dispatch.py::dispatch_batch` (`if not async_mode:` branch) | Test-only branch plus six helpers [^dispatch] |
| Response class | `vr_cls` in `_dispatch.py`, `_exception_policy.py`, `framework/_exceptions.py`, `framework/problem_details.py` | Always `Response` in production |
| Request probes | `_dispatch.py::_iter_request_upload_resources`, `_resolve_security_context_sync` | Attributes a frozen pyclass cannot hold |
| Mount decode | `_dispatch.py::partition_batch` | `hid < 0` branch, per-request compile, path scan |
| Scheduler typing | `_dispatch.py::_schedule_coros`, `worker.py::_instantiate_mount_runners` | `hasattr` on `EventLoopPool` |
| Error carrier | `worker.py::Worker.__init__`, `_dispatch.py::_resolve_exception_context` | `error_handler` passed beside the context |
| Invoker ladders | `_dispatch.py::_compile_handler_spec_core` | Guard and DI scope ladder written three times |
| ASGI fastpath | `_fastpath.py::wrap_asgi_fastpath`, `_probe_and_cache_prebuffered_body` | Always-true `hasattr` checks, body re-implementation |
| Runner stubs | `_asgi/_runner.py::AsgiRunner._build_scope_from_stub` | Duck-typed request scope builder |
| Utilities | `utils/config_tools.py`, `type_guards.py`, `uuids.py`, `module_loader.py`, `type_converters.py` | Symbols referenced only by tests and the knowledge chapter [^utils-pattern] |
| Benchmarks | `tools/benchmarks/micro.py::run_all_micro_benchmarks` | No case calls `partition_batch`, `dispatch_batch`, a `HandlerSpec` invoker, or a host `FastPath` [^micro] |

Scout corrections confirmed during planning:

- `_asgi/_runner.py::_InlineAsgiRequest` is not dead. `AsgiRunner.handle_path` builds it, and `test_asgi.py` and `test_fastapi_plugin.py` call `handle_path`. Task `t10` replaces it with a native `Request`.
- `cli/theme.py::register_startup_block` and `register_shutdown_block` appear in `.agents/bundles/knowledge/domains/framework/cli.md`. Their removal is public, so `t14` implements PA-29 and stays blocked.
- The local `_vertebra` build is stale: 22 server tests fail at baseline because `Request.state` is missing. Run `make dev` before the first task.

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies R1 through R6, R9, and R10 from the root spec to its scope [^root-spec].

- **R1:** Delete probes on `Request`, `RequestBatch`, `EventLoopPool`, `RsgiAdapter`, and `AsgiScope` (`t01`, `t02`, `t03`, `t09`, `t10`).
- **R2:** Remove `suppress(Exception)` around Vertebra-owned telemetry calls (`t05`).
- **R3:** Collapse the invoker ladder, `_assemble_*_args` copies, and the result-coercion ladder (`t11`).
- **R4:** Delete the buffered dispatch branch, test-only helpers, unused utilities, and dead private symbols (`t04`, `t06`, `t13`, `t14`, `t15`, `t16`, `t21`).
- **R5:** Order public before private in 26 files and drop private names from `__all__` (`t12`, `t17`, `t18`).
- **R6:** Split `server/_dispatch.py` and extract the worker loop (`t12`, `t17`).
- **R9:** Update docs, changelog, and knowledge chapters (`t19`, plus each blocked task for its own change).
- **R10:** `t20` edits `tools/benchmarks/micro.py` and its test, which `ch12-tooling-enforcement` owns. `t07` edits `framework/_exceptions.py`, `framework/problem_details.py`, and their tests, which the root ordering table assigns to ch01. `t12` updates `_dispatch` import lines in tests outside this scope.

### 2.1 Module Layout After the Split

| Module | Holds |
| --- | --- |
| `server/_handler_spec.py` | `HandlerSpec`, `compile_handler_spec`, `compile_handler_table`, invoker builders, upload-close helpers, post-guard seeding |
| `server/_guards.py` | Guard plans, `_reject_sync_guard_result`, `_enforce_guards_sync`, `_enforce_guards_async`, security-context resolvers |
| `server/_args.py` | Seeds and `_assemble_*_args` |
| `server/_responses.py` | Coercion, headers, streaming, special returns, `_submit_coerced`, `_await_async_item`, `_resolve_exception_context` |
| `server/_dispatch.py` | `BatchDispatchPlan`, `partition_batch`, `dispatch_batch`, scheduling, executor, buffered helpers until `t06` |

Each module's `__all__` lists public names only. Underscore names in `__all__` are private, so removing them needs no register row [^root-spec].

### 2.2 Classification by Task

| Task | Class |
| --- | --- |
| `t20` | `equivalent` (measurement only) |
| `t01`, `t03`, `t11`, `t12`, `t17`, `t18` | `equivalent` |
| `t02`, `t04`, `t05`, `t15`, `t16`, `t21` | `behavior_change`, internal |
| `t06`, `t07` (PA-01), `t08` (PA-02), `t09`, `t10` (PA-04), `t13` (PA-03), `t14` (PA-29) | `behavior_change`, public |

### 2.3 Chapter Keep List

- `cli/plugin_registry.py`, `cli/inspect_cmd.py`, `cli/ai.py`, and `build/codegen/_metadata.py`: `getattr` probes of Litestar, FastAPI, Starlette, Flask, and Django objects.
- `server/_fastpath_core.py::serialize_litestar_http_exception`, `serialize_starlette_http_exception`, `_is_loaded_instance`, and `_LazyFastPathProvider`: framework detection and foreign exception shapes.
- `server/_fastpath.py::send_asgi_direct` probe for `send_raw_response`, because `send` may come from a foreign ASGI server.
- `server/_dispatch.py::_reject_sync_guard_result`: fail-closed security check.
- `wasm/__init__.py` and the optional third-party version probes in `telemetry/otel.py`.
- `telemetry/db_propagation.py` probes of foreign connection objects.
- `server/_wsgi/_frameworks.py` probes of Flask and Django objects.
- `build/packaging/standalone.py` `raise ValueError` sites: user manifest validation.
- Root `__init__.py` lazy `__getattr__` imports and `cli/js.py` click commands.
- `supervisor/`: no cuts beyond the `_coerce_response` call signature.
- `RsgiAdapter.__call__` and `WsgiAdapter.__call__` acceptance of `RequestBatch | Iterable[Request]`, which is public.

### 2.4 Non-Goals / Out-of-Scope

- Framework-side `request.principal` reads; `ch02-framework` owns the framework half of PA-04.
- The `cli/ai.py` import of the MCP stdio bridge; `ch07` owns it (PA-35).
- Trailer-frame code in `server/_asgi/_runner.py`; `ch08` owns it (PA-21) and edits `_runner.py` after `t18`.
- Test files outside the tests this chapter's cuts break; `ch11-tests-core` reorganizes them.
- `_InlineAsgiRequest` deletion as dead code; it is live and `t10` replaces it.
- New lint rules; `ch12-tooling-enforcement` owns them.

### 2.5 Failure Modes / Invariants

- Exact-type fast paths such as `isinstance(raw, _RAW_BUFFER_TYPES)` on handler return values stay, because handler returns are user data.
- `_AsyncErrorStub` keeps `request_id`, `method`, and `path`, so error paths can read them directly.
- A shared helper that adds a call frame on a per-request path stays inline, and the worksheet records it.
- A `make bench-check` regression beyond threshold reverts the task commit and marks the task `blocked` with the measurement.
- Moves keep type imports under `TYPE_CHECKING` and add no function-local imports.
- `except BaseException` blocks that roll back and re-raise stay.
- A declined register row turns its task into `deferred` with `deferred_by: "user"`, and a `deferred` dependency counts as satisfied for later blocked tasks.

## 3. Documentation & OKF Knowledge Plan

`[0/14 files documented]`

| Target | Change | Task |
| --- | --- | --- |
| `docs/reference/server.md` | `HandlerSpec` path moves to `vertebra.server._handler_spec` | `t12` |
| `docs/changelog/index.md`, `CHANGELOG.md` | `HandlerSpec` move and `partition_batch` fallback removal | `t19` |
| `docs/changelog/index.md`, `CHANGELOG.md` | One entry per approved row PA-01 to PA-04 and PA-29 | `t06` to `t10`, `t13`, `t14` |
| `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` | Drop the `partition_batch` fallback and the old `HandlerSpec` path [^hot-path-pattern] | `t19` |
| Same file | Drop `error_handler is None` | `t08` |
| `.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md` | Drop the boundary-safe prefix fallback | `t19` |
| `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` | Drop the prefix fallback; link moved dispatch symbols | `t19` |
| `.agents/skills/python-framework/references/routing-di-and-extensions.md` | Link moved dispatch symbols | `t19` |
| `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` | Remove deleted utilities [^utils-pattern] | `t13` |
| `.agents/bundles/knowledge/architecture/runtime/platform-and-lifecycle.md` | `_AsgiMountRunner` location | `t19` |
| Same file | Buffered-batch wording | `t06` |
| `.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md` | Moved paths (`t19`); drop `async_mode=True` from the `before_send` limitation (`t06`) | `t19`, `t06` |
| `.agents/bundles/knowledge/domains/server/worker-and-protocols.md` | New module paths for moved dispatch and mount symbols | `t19` |
| Other knowledge chapters citing `server/_dispatch.py` | Link the module that holds each symbol | `t19` |
| `.agents/bundles/knowledge/domains/framework/cli.md` | Remove the theme block registry | `t14` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| Hot-path measurement | `t20` |
| R1 | `t01`, `t02`, `t03`, `t09`, `t10`, `t15`, `t16`, `t21` |
| R2 | `t05`, `t15`, `t16`, `t21` |
| R3 | `t11` |
| R4 | `t04`, `t06`, `t07`, `t08`, `t13`, `t14`, `t15`, `t16`, `t21` |
| R5 | `t12`, `t17`, `t18` |
| R6 | `t12`, `t17` |
| R9 | `t06` to `t10`, `t12`, `t13`, `t14`, `t19` |
| R10 | `t07`, `t12`, `t20` |

## 5. Implementation Plan

`t20` runs first. Unblocked tasks then run on the current code, and blocked tasks run last on the post-split module paths [^root-spec].

- **Dispatch chain:** `t20` -> `t01` -> `t02` -> `t11` -> `t12` -> `t17` -> `t15` -> `t18` -> `t19`.
- **Independent unblocked tasks:** `t03` (after `t20`), `t04`, `t05`, `t16`, and `t21` (after `t05`) touch disjoint files. `t15` also waits on `t04`, and `t18` waits on `t03`, `t04`, `t15`, `t16`, and `t21`.
- **Blocked tail:** `t06` -> `t07` -> `t08` -> `t09` -> `t10` after `t19`, because they edit the same dispatch modules. `t13` and `t14` also start after `t19`.
- Each blocked task adds a changelog line, so blocked tasks run one per batch.
- Later chapters may start once every unblocked task here is complete; the blocked tail does not hold them.

- [ ] ch01-server-runtime:t20 — Add micro-benchmark cases for dispatch paths (tasks/t20-micro-benchmark-cases.md)
- [ ] ch01-server-runtime:t01 — Remove scheduler, batch, and per-batch recomputation checks (tasks/t01-scheduler-and-batch-checks.md)
- [ ] ch01-server-runtime:t02 — Simplify `partition_batch` mount decoding (tasks/t02-partition-batch-mount-decoding.md)
- [ ] ch01-server-runtime:t03 — Strip ASGI fastpath over-checks (tasks/t03-asgi-fastpath-checks.md)
- [ ] ch01-server-runtime:t04 — Delete dead private server symbols (tasks/t04-dead-private-server-symbols.md)
- [ ] ch01-server-runtime:t05 — Narrow telemetry `suppress(Exception)` blocks (tasks/t05-telemetry-suppress-review.md)
- [ ] ch01-server-runtime:t11 — Collapse invoker and coercion ladders (tasks/t11-collapse-invoker-ladders.md)
- [ ] ch01-server-runtime:t12 — Split `server/_dispatch.py` into five modules (tasks/t12-split-dispatch-module.md)
- [ ] ch01-server-runtime:t17 — Extract worker loop and move mount runners (tasks/t17-worker-readability-split.md)
- [ ] ch01-server-runtime:t15 — Audit and cut remaining server modules (tasks/t15-audit-remaining-server.md)
- [ ] ch01-server-runtime:t16 — Audit and cut CLI, build, and utils internals (tasks/t16-audit-cli-build-utils.md)
- [ ] ch01-server-runtime:t21 — Audit and cut telemetry, CLI inspect, and build codegen (tasks/t21-audit-telemetry-cli-build.md)
- [ ] ch01-server-runtime:t18 — Order public before private in 26 files (tasks/t18-layout-reorder.md)
- [ ] ch01-server-runtime:t19 — Update docs, changelog, and knowledge (tasks/t19-docs-and-knowledge.md)
- [ ] ch01-server-runtime:t06 — Delete buffered dispatch and test-only helpers (PA-01) (tasks/t06-delete-buffered-dispatch.md)
- [ ] ch01-server-runtime:t07 — Remove `vr_cls` threading (PA-01) (tasks/t07-remove-vr-cls.md)
- [ ] ch01-server-runtime:t08 — Fold `error_handler` into `ExceptionDispatchContext` (PA-02) (tasks/t08-fold-error-handler.md)
- [ ] ch01-server-runtime:t09 — Drop request attribute probes in dispatch (PA-04) (tasks/t09-request-probes-dispatch.md)
- [ ] ch01-server-runtime:t10 — Drop duck-typed requests in protocol adapters (PA-04) (tasks/t10-request-probes-adapters.md)
- [ ] ch01-server-runtime:t13 — Delete unused utilities (PA-03) (tasks/t13-prune-unused-utils.md)
- [ ] ch01-server-runtime:t14 — Delete the CLI theme block registry (PA-29) (tasks/t14-cli-theme-block-registry.md)

### Before the First Task

```bash
make dev
```

`t20` records `make bench-baseline NAME=pre-cleanup` as its last step, after the new cases exist.

### Fast Chapter Gate

```bash
uv run --no-sync ruff check src/py/vertebra/server src/py/vertebra/utils src/py/vertebra/telemetry src/py/vertebra/cli src/py/vertebra/build src/py/vertebra/supervisor
uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/utils src/py/tests/unit/telemetry src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/test_utils_init.py -q --tb=short
```

The server, utils, and telemetry suites finish in about 20 seconds on the baseline build. `make bench-check` against `pre-cleanup` runs at chapter end because it exceeds 60 seconds.

## 6. Current State & Remaining Plan Snapshot

All 21 tasks are planned and none has started. Tasks `t06`, `t07`, `t08`, `t09`, `t10`, `t13`, and `t14` are blocked on owner approval and sit at the end of the chapter. No unblocked task depends on a blocked one. Work starts with `t20`, then `t01`, `t03`, `t04`, `t05`, and `t16`.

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
