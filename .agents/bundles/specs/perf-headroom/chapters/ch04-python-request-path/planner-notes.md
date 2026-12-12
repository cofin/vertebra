# ch04 Planner Notes

## Files Written

- `spec.md`
- `tasks/t01-bench-middleware-compression-query.md`
- `tasks/t02-bench-struct-and-fastpath.md`
- `tasks/t03-bench-scoped-di-and-mount.md`
- `tasks/t04-query-split-fast-path.md`
- `tasks/t05-compression-backend-once.md`
- `tasks/t06-async-plain-json-guard.md`
- `tasks/t07-json-encoder-direct.md`
- `tasks/t08-plain-json-type-memo.md`
- `tasks/t09-sync-ladder-memo.md`
- `tasks/t10-middleware-path-trims.md`
- `tasks/t11-asgi-fastpath-native-send.md`
- `tasks/t12-di-fast-constructor-guarded.md`
- `tasks/t13-di-fast-constructor-unguarded.md`
- `tasks/t14-mount-single-resolve.md`
- `tasks/t15-knowledge-rows.md`
- `planner-notes.md`

## Task Summaries

- t01: Six micro cases cover app and route middleware, zstd and brotli fallback, and both query parsers (R4.10); original-tree numbers for them and five existing cases.
- t02: Four cases cover sync and async Struct batches, a `sync_to_thread` batch through an inline executor, and the wrapped ASGI fastpath, driven without an event loop when it does not suspend.
- t03: Four cases cover unguarded and guarded scoped DI, probed by a generator teardown counter, and mounted-app route hit and 404.
- t04: Query strings without `%` or `+` use a split parser, with a seeded 20,000-case equivalence test against today's function bodies (R4.2).
- t05: `CompressionMiddleware` imports nothing at construction and resolves its compressor on the first eligible response, caching "no backend" too (R4.3).
- t06: Exact `dict` and `list` skip the ladder in `_await_async_item` and `_submit_coerced`, each kept against its own case (R4.1).
- t07: `encode_json_bytes` calls the encoder directly only for an exact `JSONSerializer` default with its original `encode_bytes` (R4.5).
- t08: Capped, lock-guarded plain-JSON type memo with a type-level admission rule and an order-independent test fixture (R4.4, R4.1).
- t09: Native sync ladders check the memo first, with quoted nested annotations in `dispatch_batch` and on `_worker_endpoint` (R4.4).
- t10: Middleware endpoints build coercers only on error and skip `isawaitable`, storage resolve, and sentinel probes for plain results; the memo fixture gains `_handler_spec` (R4.6).
- t11: The wrapped ASGI fastpath calls `send_raw_response` inline, with quoted per-request nested annotations (R4.7).
- t12: `_ScopePlan`, `DIContext._compiled`, copy-on-write missing seeds, lazy seeds view, guarded invokers converted (R4.8).
- t13: Unguarded scoped invokers and the scoped argument resolver use `DIContext._compiled` (R4.8).
- t14: A private `ContextVar` carries the first resolution from `MountedAppRunner.handle` to `_dispatch_endpoint` (R4.9).
- t15: Hot-path mechanisms and the new case names and sample count (33), with no figures.

## Root Spec Issues

- A bare `TopicSubscription` or `GrpcResponseStream` returned by a sync handler on the native batch path reaches the JSON append, because `_is_potential_special_return` returns `False` for both. Tests cover these types only through the `submit=` seam. No requirement owns this correctness lead; this chapter lists it as a non-goal.
- The root ch04 check names `test_dispatch.py` and `test_params.py`. The chapter check adds `test_serializers.py` for t07 and stays under 60 s.
- `make bench-micro` has no per-case filter. The chapter uses a one-line `"$PYO3_PYTHON" -c` call per case and an interleaved before/after protocol built from scratch copies of the edited files.
- The Rust classifier and the sync predicate encode an `__aiter__` Struct as JSON, while the full ladder streams it. The memo rejects such types, so this chapter leaves the difference as it is.
- ch07:t12 sets the benchmark knowledge chapter's micro sample count to 19, the registry size after ch07:t01. t15 replaces it with the registry size after t01 to t03, 33, and checks that 19 is gone.

Lead checks against the code:

- `EmptyAwaitable.__next__` raises `StopIteration` with no other effect.
- `framework/middleware/_builtin.py` and `server/_vertebra_mount.py` lack `from __future__ import annotations`.
- `benchmark_host_fastpath_dispatch` and `benchmark_asgi_dispatch_batch` never reach `send_asgi_direct`, so t02 adds `asgi_fastpath_wrapped`.
- `benchmark_di_guard_invoke` can compile to `_invoke_sync_fast`, which builds no `DIContext`, so t03 adds scoped cases with generator providers.
- `dispatch_batch` accepts an `executor`; an inline `ThreadPoolExecutor` subclass lets t02 time the `sync_thread` loop without a thread hand-off.
- Functions defined inside per-request or per-batch functions in touched files: `dispatch_batch._dispatch_sync_item`, `_dispatch_rsgi_item`, `_dispatch_wsgi_item`; `_compile_worker_middleware_pipeline._worker_endpoint`, compiled per batch by `_build_middleware_batch_coros` when no precompiled pipeline is passed; `_fastpath_asgi_app._buffering_receive`, `_tracked_send`, `_replay_receive`; `DIContext._resolve_plan_async._factory`; `_build_custom_encoder._enc_hook`. Every other nested function in touched files sits in startup code or a per-route builder.
- Of the annotation-step cases, only `dispatch_compiled_thread_batch` creates a listed function (`_dispatch_sync_item`). `asgi_fastpath_wrapped` takes the native-send branch, `di_scoped_guarded_invoke` uses a sync generator provider, `serializers_msgpack_json` never calls `_build_custom_encoder`, and `app_middleware_request` compiles its pipeline once, so the AST check is the proof for every other listed function.
- `_json.py::_CUSTOM_ENCODERS` has a module-level annotation naming `TYPE_CHECKING`-only `Callable`; without the future import it is evaluated at import on 3.12 and 3.13, so t07 quotes it.

## Open Questions

- The memo cap is 256 verdicts, `dict` and `list` included. Applications that return more distinct Struct types fall back to the ladder for the extra types.
- t14 builds on `MountedAppRunner` as `plan_commit` has it: `handle` resolves once and `_dispatch_endpoint` resolves again for every request that is not a route hit. If `_dispatch_endpoint` no longer re-resolves, t14 stops for `/flow:revise`.
- `_dispatch.py` and `_responses.py` already lack `from __future__ import annotations` at `plan_commit`; t06 and t09 confirm rather than remove it, and t09 still quotes the four nested functions in `_dispatch.py`.
