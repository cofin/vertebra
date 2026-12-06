---
type: Research
title: "Cleanup Scout: Server, CLI, Build, and Utilities"
description: "Read-only scout audit of Server, CLI, Build, and Utilities for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Server, CLI, Build, and Utilities

Wrapped up early on coordinator instruction. Evidence below is only what I actually read; unreached areas are marked "not audited". All paths are under src/py/vertebra/ unless absolute.

## 1. Scope stats
- 114 files, 36,375 LOC (server 15.8K, build 6.9K, cli 5.2K, utils 4.3K, telemetry 2.2K, supervisor 0.6K, wasm 0.4K, root 0.9K).
- Grep counts: `isinstance(` 686, 3-arg `getattr(` 519, `hasattr(` 105, `callable(` 115, `except Exception` 98, `suppress(` 109, `cast(` 78, `Any` 1236, `raise ValueError` 152, runtime `assert` 2, `# type: ignore`/`noqa` 0.
- Concentration: `server/_dispatch.py` has 99 isinstance, 66 getattr, 22 `except Exception`, 14 suppress, 78 module-level private functions.
- 35 functions over 80 lines. 26 files define public symbols after private ones. 304 module-level `_helpers`, 118 of them single-use. Real function-local imports: 12 (9 in `cli/plugin_registry.py`).
- Stale wording is nearly absent (2 "legacy error_handler" mentions).

## 2. Findings

| # | category | pattern | count | representative path:line | class | est. LOC removed |
|---|---|---|---|---|---|---|
| 1 | dead / test-only | `dispatch_batch(async_mode=False)` buffered branch and its helpers (`_invoke_sync_handler`, `_invoke_async_handler`, `_coerce_async_result`, `_dispatch_wsgi_concurrent`, `_handle_unmatched_buffered`, `batch_timeout`, `_UNSET_BATCH_TIMEOUT`). The only production caller passes `async_mode=True` (server/worker.py:1252). 29 of 52 test calls use the buffered mode. | 1 branch + 6 helpers | server/_dispatch.py:1792-1908, 1440, 1460, 1481, 1723, 1753 | behavior_change (tests only; loses the synchronous result-list API) | ~260 |
| 2 | dead / test-only | `_handler_meta`, `_resolve_handler_args`, `_call_handler`, `build_error_response`: git grep finds them only in `__all__` and tests (test_runner.py, test_litestar_direct_fastpath.py, docs test_examples.py:368). | 4 | server/_dispatch.py:2210, 2216, 2227, 1159 | behavior_change (tests) | ~45 |
| 3 | over-check, hot path | `vr_cls` response-class parameter threaded everywhere, but production never passes anything except `Response`. Forces `isinstance(raw, vr_cls)`, `vr_cls is Response`, `hasattr(vr_cls, "error")` + try/except per request. | 115 uses in _dispatch, 32 in _exception_policy | server/_dispatch.py:1183, 1293, 1900, 2196; server/_exception_policy.py:258 | behavior_change (2 tests pass an alias); perf win | ~80 |
| 4 | over-check, hot path | getattr with defaults on the Rust `Request`, whose `request_id`/`method`/`path` are real properties. | 30 `request_id` + 25 method/path/etc. | server/_dispatch.py:1922, 2071, 2085; server/worker.py:1152, 1162; server/_exception_policy.py:650-657 | equivalent for real requests (breaks fake-request tests); per-request perf win | ~0 net, simpler lines |
| 5 | over-check, hot path | Probes for attributes that cannot exist: `Request` is a frozen pyclass with no `__dict__` (I ran `setattr` and it raises AttributeError). `_iter_request_upload_resources` probes `_uploads`/`uploads`/`_form_files`/`_multipart_files` plus `close_uploads`/`aclose_uploads` in a `finally` on every guarded request; git grep finds those names only in one test (test_dispatch_exceptions_and_guards.py:951). Same for 12 `getattr(request, "principal"/"security_context", None)` sites. | 6 attr names + 12 sites | server/_dispatch.py:2365-2420, 2334, 2338, 2354, 2431, 2679-2686 | behavior_change (drops hook for duck-typed requests); per-request perf win | ~110 |
| 6 | over-check, hot path | Unreachable mount decoding in `partition_batch`: `hid < 0` branch although `handler_id` is `u64` (src/rs/vertebra-py/src/request.rs:322); plus a per-request `isinstance(handler_obj, HandlerSpec) else compile_handler_spec(...)` on an already compiled table; plus a path-prefix scan documented as for synthetic/test requests. | 3 | server/_dispatch.py:1610, 1620-1625, 1633-1646 | behavior_change (test_runner.py:935 uses `handler_id=-1`) | ~30 |
| 7 | over-check, hot path | Scheduler/adapter/batch duck typing on our own types (`EventLoopPool`, `RsgiAdapter`, `RequestBatch`): `hasattr(scheduler, "spawn_batch"/"primary_loop"/"loop"/"schedule_batch"/"next_loop")`, `hasattr(adapter, "run_single"/"spawn_batch")`, `getattr(loop_pool, "size", 1)`, `isinstance(loop, AbstractEventLoop)` (14), `isinstance(batch, RequestBatch)` (4; `get_batch` only returns `RequestBatch`), unused `_ = handlers` argument. | ~35 | server/_dispatch.py:1682-1698, 1784-1789, 2124-2139; server/worker.py:393, 1096, 1116, 1221 | equivalent in production; per-batch perf win | ~60 |
| 8 | over-check, hot path | `Worker._process_batch` recomputes per batch/request what is fixed at startup: `can_use_drive_native` (1112), `_has_custom_not_found(base_ctx)` per unmatched request (1127), reserved handler id tested three times (1092, 1096, 1121). | 3 | server/worker.py:1092-1127 | equivalent; perf win | ~15 |
| 9 | indirection | Redundant "legacy" `error_handler` channel: `Worker` already folds it into `ExceptionDispatchContext` (worker.py:532) yet passes it separately, so `_resolve_exception_context` re-merges through an id-keyed `_CONTEXT_CACHE`. | 26 refs in _dispatch | server/_dispatch.py:1136-1156, 1790; server/worker.py:1262 | equivalent if the context stays the single carrier | ~40 |
| 10 | duplication | The guard/DI scope ladder is written three times inside the 879-line `_compile_handler_spec_core`, with `x(request) if x is not None else _EMPTY_PARAM_MAP` repeated about 14 times as per-request branches on compile-time constants. Four `_assemble_*_args` copies. Sync/async twins: `_resolve_security_context_*`, `_enforce_guards_*`, `_close_request_uploads_*`, `handle_exception_*`, `apply_before_send_*`. Result-coercion ladder duplicated between worker.py:1178-1212 and _dispatch.py:1930-1971, and again in `_submit_coerced` and `_await_async_item`. | 5 clusters | server/_dispatch.py:760-1128, 2451-2652, 2655-2720; server/_exception_policy.py:311-494 | equivalent | ~350 |
| 11 | test stubs in production | `_build_scope_from_stub` (docstring says "Python test stub") and non-native fallbacks in `_build_scope`/`_extract_body`. | 60 lines | server/_asgi/_runner.py:547-619, 653 | behavior_change (tests) | ~70 |
| 12 | over-check, hot path | ASGI fastpath: `hasattr(scope, "get"/"__contains__"/"__setitem__")` is always true (dict and `AsgiScope` both implement them per `_vertebra.pyi`); `callable(receive)`; `isinstance(message, dict)`. `_probe_and_cache_prebuffered_body` re-implements `extract_scope_body_fast`. | ~12 | server/_fastpath.py:69, 96, 124, 229, 421, 426-476 | equivalent; per-request perf win | ~50 |
| 13 | dead modules | `utils/dispatch.py` (66), `utils/correlation.py` (151), `utils/deprecation.py` (149): git grep shows only their own test files import them. | 3 files | utils/dispatch.py:13; utils/correlation.py:136 | behavior_change (removes importable utilities) | 366 + ~300 tests |
| 14 | dead public symbols | 27 utils symbols referenced only by tests and the knowledge chapter, e.g. `SingletonMeta`, `parse_mysql_dsn`, `get_config_val`, `uuid6`, `uuid_from_*`, `is_dict_row`, `get_msgspec_rename_config`, `module_to_os_path`. Also `RouteFastPathTable`, `create_webtransport_dispatcher`, `cli/theme.py` block registry, and `_InlineAsgiRequest` (zero references anywhere). | ~33 | utils/config_tools.py:39-296; utils/type_guards.py:204-324; utils/uuids.py:56-101; server/_fastpath_core.py:109; server/_asgi/_runner.py:69 | behavior_change | ~330 |
| 15 | layout | `__all__` exports private names (20 in _dispatch, 3 in worker). Public-after-private ordering in 26 files. | 26 files | server/_dispatch.py:88-118; server/_fastpath_core.py; telemetry/otel.py | equivalent | 0 |
| 16 | defensive suppress | 13 `suppress(Exception)` around calls into our own OTel bridge on the per-request finalize hook. | 13 | telemetry/plugin.py:261-268, 528-555 | behavior_change; partly legitimate, see Keep | ~15 |

## 3. File organization
- `server/_dispatch.py` (3,657 lines) splits naturally into: `_handler_spec.py` (structs, `compile_handler_spec`, invoker builders), `_guards.py` (guard plans and enforcement, 2751-3120), `_args.py` (seeds and argument assembly, 2256-2652), `_responses.py` (coercion, headers, streaming, special returns, 1181-1440 and 3197-3657), leaving `_dispatch.py` with `partition_batch`, `dispatch_batch` and scheduling.
- `_compile_handler_spec_core` (879 lines): split into "resolve registry and scopes", "plan parameters", and one builder per invoker.
- `server/worker.py`: `Worker.run` is 240 lines and `_process_batch` 194; extract the merged native loop and move `_AsgiMountRunner` and `_instantiate_mount_runners` next to `server/_mounts.py`.
- Reorder public-before-private in `_fastpath_core.py`, `otel.py`, `_routing.py`, `_mounts.py`, `_exception_policy.py`.
- cli, build and telemetry internals beyond grep sampling: not audited for splits.

## 4. Keep list
- `cli/plugin_registry.py`, `cli/inspect_cmd.py`, `cli/ai.py`, `build/codegen/_metadata.py`: getattr probing of Litestar/FastAPI/Starlette/Flask/Django objects is duck-typed host-framework boundary.
- `server/_fastpath_core.py:455-506, 590-631`: framework detection and foreign exception shapes.
- `send_asgi_direct` `send_raw_response` probe (server/_fastpath.py:157): `send` may belong to a foreign ASGI server.
- `_reject_sync_guard_result` (server/_dispatch.py:3010): fail-closed security check.
- `wasm/__init__.py` and `telemetry/otel.py:653-776`: optional third-party version probing.
- `telemetry/db_propagation.py:41-57`: foreign connection objects.
- `build/packaging/standalone.py` (37 `raise ValueError`): user manifest validation; individual sites not audited.
- Root `__init__.py` lazy `__getattr__` imports (suppression FP-PY-02) and `cli/js.py` click commands that look unused.
- `supervisor/`: clean, nothing to do.

## 5. Proposed tasks
1. **Delete test-only dispatch surface** (findings 1, 2, 6). Files: `server/_dispatch.py`, tests `unit/server/test_runner.py`, `test_dispatch_exceptions_and_guards.py`, `test_litestar_direct_fastpath.py`. About 350 source and 600 test lines. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short`.
2. **Remove `vr_cls` and collapse `error_handler` into `ExceptionDispatchContext`** (3, 9). Files: `server/_dispatch.py`, `server/_exception_policy.py`, `server/worker.py`, `framework/_exceptions.py`. About 200 lines. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py -q --tb=short`.
3. **Strip hot-path over-checks on `Request`, scheduler and batch** (4, 5, 7, 8). Files: `server/_dispatch.py`, `server/worker.py`, `server/_asgi/_runner.py`, `server/_rsgi/_adapter.py`, `server/_wsgi/_adapter.py`. About 250 lines. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_runner.py -q --tb=short`, then `make bench-micro`.
4. **Split `_dispatch.py` and de-duplicate the invoker ladder** (10, 15), after tasks 1-3. Pure move plus shared core, about 3K lines moved. Check: `uv run --no-sync pytest src/py/tests/unit/server -q --tb=short -x`.
5. **ASGI fastpath and runner stub cleanup** (11, 12). Files: `server/_fastpath.py`, `server/_asgi/_runner.py`. About 150 lines. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_asgi_sse.py src/py/tests/unit/server/test_zero_copy_buffer.py -q --tb=short`.
6. **Prune unused utils** (13, 14). Files: `utils/{dispatch,correlation,deprecation,config_tools,type_guards,uuids,type_converters,module_loader}.py`, `unit/utils/*`. About 700 source and 700 test lines. Check: `uv run --no-sync pytest src/py/tests/unit/utils src/py/tests/unit/test_utils_init.py -q --tb=short`.
7. **Worker readability**: split `Worker.run` and `_process_batch`, fix `__all__` and ordering in server and telemetry. About 500 lines moved. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short`.
8. **Telemetry suppress review** (16). File: `telemetry/plugin.py`. Check: `uv run --no-sync pytest src/py/tests/unit/telemetry -q --tb=short`. Internals not audited beyond the lines cited.

## 6. Risks
- **Hot path**: tasks 1-5 touch `Worker._process_batch`, `dispatch_batch` and the invoker closures. Gate with `make bench-check` against a `make bench-baseline` taken first.
- **Security semantics (owner sign-off)**: finding 5 removes `request.principal`/`security_context` fallbacks in `_resolve_security_context_*`. They are unreachable for the native `Request`. I did not find a Python request wrapper, but I did not exhaustively rule one out.
- **Public API (owner sign-off)**: `Worker(error_handler=...)` and `run_worker(error_handler=...)` are mentioned in docs/changelog/index.md:162. The utils symbols are documented in `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md`.
- **Test churn**: several server tests rely on fake request objects and buffered dispatch; tasks 1, 3 and 5 require rewriting them onto `Request.from_parts` and `async_mode=True`.
- **Knowledge chapters to update**: `patterns/python/hot-path-and-async-dispatch.md` (cites `_await_async_item(error_handler is None)`, `partition_batch` test fallback, the `HandlerSpec` snippet) and `serialization-and-utils.md`.
- **Not audited**: `server/lanes.py`, `server/platform.py`, `server/_loops.py` bodies, `server/_asgi/_queues.py` and `_ws_bridge.py`, `server/_routing.py`, `server/_mounts.py`, `cli/run.py` and `cli/dev.py` bodies, `build/packaging/*`, `build/spa.py`, `utils/serializers/*`, `typing.py`/`_typing.py` bodies. Only grep counts were taken there.
- Confidence: high for findings 1-9 and 13 (verified by grep or by running code); medium for 10-12 and 14-16.
