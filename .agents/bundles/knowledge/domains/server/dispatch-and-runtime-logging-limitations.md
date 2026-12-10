---
type: Gotcha
title: Native Dispatch Guard and Exception Handling Limitations
description: Open caveats in precompiled guard bindings, before_send coverage, and exception policy routing inside native request dispatch.
status: draft
verified:
- by: agent:coordinator
  at: "2026-12-08T02:15:00Z"
  commit: 8be11953
tags:
- server
- dispatch
- guards
- exceptions
- limitations
sources:
- id: vtb-dispatch
  resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
  title: Native batch dispatch and exception policy routing
- id: vtb-handler-spec
  resource: repo:src/py/vertebra/server/_handler_spec.py::compile_handler_table
  title: Handler spec compilation and pre-merged route exception contexts
- id: vtb-guards
  resource: repo:src/py/vertebra/server/_guards.py::_GuardPlan
  title: Precompiled guard plans and security context resolution
- id: vtb-responses
  resource: repo:src/py/vertebra/server/_responses.py::_await_async_item
  title: Async response completion, _guard_native_coro, and before_send predicate
- id: vtb-worker
  resource: repo:src/py/vertebra/server/worker.py::Worker._process_native_batch
  title: Worker native batch loop and exception context wiring
- id: vtb-dispatch-tests
  resource: repo:src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  title: Guard binding and dispatch exception handling tests
- id: vtb-http-tls
  resource: repo:src/rs/vertebra-http/src/tls.rs
  title: RFC 7239 Forwarded parsing and CompiledProxyHeaders.identity_trusted isolation
- id: vtb-http-config
  resource: repo:src/rs/vertebra-http/src/config.rs
  title: CompiledAllowedHosts optional port matching and proxy header configuration
- id: vtb-http-access-log
  resource: repo:src/rs/vertebra-http/src/access_log.rs
  title: Default obfuscate_cookies set including CSRF, session binding, and inertia flash
- id: vtb-py-response
  resource: repo:src/rs/vertebra-py/src/response.rs
  title: RFC 9110 tchar and CTL-free header validation in set_header and append_header
- id: vtb-middleware-builtin
  resource: repo:src/py/vertebra/framework/middleware/_builtin.py
  title: Python Forwarded trust boundary, AllowedHostsMiddleware port matching, and RequestLoggingMiddleware
---

# Native Dispatch Guard and Exception Handling Limitations

<!-- truth: start -->
- `before_send` hooks do not run on streaming, tuple, Arrow cursor, storage, or foreign response-object results in `dispatch_batch`. Those results keep their direct submission path [^vtb-dispatch] [^vtb-responses].
- `Guard` instances resolve their `SecurityContext` through `_resolve_security_context_sync` and `_resolve_security_context_async`. The `security_ctx_di_key` and `principal_di_key` fields on `_GuardPlan` are compiled but not read per request [^vtb-guards].
- Callable guards bind their first two unmarked parameters to `request` and `route` even when annotated with an unrecognized type. A third unmarked parameter raises `DIRegistrationError` at compile time.
- A guard typed `Principal` with no default rejects an unauthenticated request with 403.
- A callable guard typed `SecurityContext` or `Principal` resolves the registered non-seed security provider through the request `DIContext`, so its route never uses the sync fast path. `SecurityPlugin` always registers a `"security_context"` provider, so this applies to every such guard in an app with that plugin.
- A guard compiled as synchronous that returns an awaitable (a plain `def` wrapper around an `async def` guard) fails the request with a `TypeError` 500. The check runs per request, not at compile time.
- A generator provider that swallows the handler exception hides it only from providers entered earlier in the same scope, which then see a clean exit. The request still fails with the original exception.
- A worker `error_handler` is called once as `(request, exc)`. A handler written as `(exc, request)` receives its arguments in the wrong positions.
- Guards that declare explicit parameter markers run after request parameter validation, so a request failing both returns 400.
- The error path still calls `inspect.signature` once per error response inside `_exception_policy._coerce_with_callback`. The success path has none.
- Routes with exception handlers, `after_exception`, `before_send`, `debug=True`, or a worker `error_handler` never use `drive_native_batch`. They go through `_await_async_item` with the real request [^vtb-responses].
- The default `drive_native_batch` path wraps each coroutine in `_guard_native_coro` and reads `request.method` and `request.path` per request. This cost is not benchmarked.
- Unmatched 404s use app-level exception handlers and hooks only when the caller passes `exception_context` to `dispatch_batch`.
- WSGI mount errors always use `handle_exception_sync`; async exception handlers there run through `asyncio.run` on the calling thread.
- `Worker` builds its `ExceptionDispatchContext` only from `Vertebra` instances. A Litestar, FastAPI, or Flask app passed as `app_obj` contributes no handlers or hooks, because its same-named attributes take different arguments.
- `Worker.run` pre-merges route exception contexts onto each `HandlerSpec.exception_context` via `compile_handler_table(..., exception_context=self._exception_context)` (`contexts_premerged=True`), so `Worker._process_native_batch` reads the merged context directly without per-request cache lookups or `merge_route` calls [^vtb-handler-spec] [^vtb-worker].
- `Worker._process_native_batch` flushes pending raw items before submitting an error response, so one batch with errors produces several `submit_batch_raw` calls.
- `before_send` hooks in the `Worker._process_native_batch` sync path skip streaming, tuple, Arrow cursor, and storage results, as in `dispatch_batch`.
- A `_guard_native_coro` wrapper that is closed before it starts leaves the inner handler coroutine unawaited. `test_worker_native_only_mixed_sync_async_bypasses_partition_batch` emits one `RuntimeWarning` for this; the real `drive_native_batch` always drives the coroutine.
- The `Worker` exception tests replace `drive_native_batch` and the submit functions with Python doubles. The Rust `drive_native_batch` handling of a `Response` returned by `_guard_native_coro` is not exercised by `test_worker_exceptions.py` [^vtb-dispatch-tests].
- `Vertebra.register(plugin)` after startup rebinds app guards on every bound route and procedure, but a handler table already built by `compile_handler_table` keeps the guards it read at compile time. Register guard-contributing plugins before the server compiles its handler table, or recompile it [^vtb-handler-spec].
<!-- truth: end -->

## Documentation verification

- The exception handling guide in `docs/usage/routing-and-handlers.md` was verified by running its examples through `dispatch_batch` with a request double, not through a live `vtb run` server.
- A `dict` returned by an exception handler is coerced to a JSON body with no `content-type` header at the Python layer. Whether the Rust response path adds the header is unverified.

## Rust access log (`vertebra-http`)

- `AccessLogger::new` writes to `stderr`. `vtb run` in a terminal now prints access lines by default; `VERTEBRA_ACCESS_LOG=0` turns them off.
- `VERTEBRA_ACCESS_LOG=1` or `true` on a terminal now resolves to the `Tty` format. It resolved to `Combined` before. Set `VERTEBRA_ACCESS_LOG=combined` or `VERTEBRA_ACCESS_LOG_FORMAT=combined` to keep the old output.
- A format name or pattern placed directly in `VERTEBRA_ACCESS_LOG` wins over `VERTEBRA_ACCESS_LOG_FORMAT` and `VERTEBRA_LOG_FORMAT`.
- `VERTEBRA_ACCESS_LOG_FORMAT=tty` on a non-terminal `stderr` emits uncolored lines. `NO_COLOR` counts as set even when empty.
- The `Tty` format renders control characters in `method` and `path` as `\xNN` escapes. The token formats (`Common`, `Combined`, `Custom`) write those fields as received.
- The `stderr` terminal detection in `ServerConfig::from_env` is covered only through `apply_access_log_env` with injected flags. No test runs the server under a real terminal.
- `vertebra-http` has no `gcp` feature. Package-scoped commands must use `--features tls,http3,compression`; `gcp` works only with `--workspace`.
- Enabling the `tracing-subscriber` `json` feature adds `tracing-serde` to `src/rs/Cargo.lock`.

## PyO3 unhandled exception logging (`vertebra-py`)

- `log_app_exception` puts `protocol`, `method`, `path`, and `request_id` on the `vertebra.server` record through `extra`. `path` is the full request path from the batch snapshot: no query string, mount prefix and `root_path` not stripped.
- Native handlers log `request_id` only. `ProtocolFinalizer::Native` and `drive_native_batch` items carry no method or path.
- A coroutine that fails after a native stream handoff (`ProtocolFinalizer::StreamDone`) logs with no request context.
- The WSGI response-submit failure in `wsgi/pool.rs` logs `request_id` only, and no test covers it. The `NativeStream` inline error and the sync-raising ASGI/RSGI call paths are also untested.
- `execute_single_wsgi_item` takes one extra `Arc::clone` of the batch snapshot per request so the error arm can read method and path. That is a refcount increment, not an allocation.
- A logging failure inside `log_app_exception` is swallowed.
- The Cargo package is `vertebra-py`; `_vertebra` is the lib name. `cargo clippy -p _vertebra` matches no package.

## Python worker logging bootstrap (`supervisor/_worker.py`)

- `supervisor._worker.main` configures logging after the app import. Records that Vertebra or user code emit during import go through whatever the root logger has at that moment, so `INFO` records from that window are dropped unless the app configures logging itself.
- When the app installs a root handler at import time, `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` are ignored in that worker, and the `starting, app=` line appears only if the app's own level allows `INFO`.
- A `WorkerStartupError` raised by `Worker.run` is no longer logged inside `server/worker.py`. A caller of `run_worker` other than `supervisor._worker.main` must log `__cause__` itself. The embedded Rust worker path logs it in `vertebra-http` `main.rs`.
- The worker now imports `vertebra.cli._logging`, which imports `rich`. The added worker import time is not measured.
- The tests call `main()` in-process with `import_app`, `resolve_worker_targets`, and `run_worker` replaced. A real forked SHM worker exiting `78` under the Rust supervisor is not exercised by this task.

## Rust `vertebra-server` tracing, embedded logging, and exit `78` (`vertebra-http/src/main.rs`)

- The default filter is `vertebra_server={lvl},vertebra_http={lvl},vertebra_core={lvl},hyper=warn,h2=warn,quinn=warn,rustls=warn,warn`. Without the `vertebra_server` directive the binary's own records (`vertebra-server starting`) fall to the trailing `warn`. `_vertebra` (`vertebra-py`) and the database crates still sit at `warn` unless `RUST_LOG` names them.
- `find_server_binary` returns `src/py/vertebra/bin/vertebra-server` before any `target/` build, and `make dev` does not refresh that git-ignored copy. A stale copy that lacks newer `_vertebra` symbols fails live-server tests at import; set `VERTEBRA_SERVER_BINARY` to the `target/debug` build or remove the stale file.
- `cargo clippy -p vertebra-http --features tls,http3,compression,gcp` fails: `vertebra-http` has no `gcp` feature. Package-scoped Clippy must use `--features tls,http3,compression`.
- Exit `78` covers an app import or attribute failure, an embedded worker `WorkerStartupError`, and an SHM worker startup failure. Other embedded worker errors still exit `1` with the Rust `Error: ...` line. Errors raised while `spawn_python_workers` prepares the app (for example `init_transport`) also exit `1`.
- `Topology::Embedded` with `workers > 1` runs `EmbeddedSupervisor`; whether the parent exits `78` when its children do is not changed or tested here.
- `configure_embedded_python_logging` runs in the server process for both topologies, after the app import. Import-time `INFO` records go through whatever the root logger has then.
- A non-JSON line can still reach `stderr` with `VERTEBRA_LOG_FORMAT=json` (for example the `Error: ...` line on a non-startup failure). The JSON test checks only the `vertebra-server starting` record.
- No test covers `preserve_user_handlers=True` keeping an app-installed root handler in the embedded path, the `err.print` fallbacks, or two free-threaded workers failing at once.

## Proxy headers, streaming middleware, and header validation

- RFC 7239 `Forwarded` trust-boundary walks isolate client-supplied values outside trusted CIDRs in both [`tls.rs`](../../../../../src/rs/vertebra-http/src/tls.rs)[^vtb-http-tls] and [`_builtin.py`](../../../../../src/py/vertebra/framework/middleware/_builtin.py)[^vtb-middleware-builtin]. `CompiledProxyHeaders.identity_trusted` is configured separately from forwarding `trusted_hosts` so proxy identity headers are accepted only from explicitly trusted identity proxies [^vtb-http-tls] [^vtb-http-config].
- `CompiledAllowedHosts` and `AllowedHostsMiddleware` accept optional `:port` suffixes on configured host patterns [^vtb-http-config] [^vtb-middleware-builtin].
- Default `obfuscate_cookies` redaction covers `vtb_csrf`, `__host-vtb-session-binding`, and `inertia_flash` in both Rust access logging and Python `RequestLoggingConfig` [^vtb-http-access-log].
- Streaming responses, `TopicSubscription`, `GrpcResponseStream`, and async `StreamingStorageResponse` pass through app and route middleware (including `BackgroundResponse` unwrapping) without collapsing into unary buffers [^vtb-responses] [^vtb-handler-spec] [^vtb-dispatch].
- `Response.set_header` and `Response.append_header` validate header names against RFC 9110 `tchar` and reject control characters in header values via shared `validate_header_pair` [^vtb-py-response].

[^vtb-dispatch]: `src/py/vertebra/server/_dispatch.py::dispatch_batch` — Native batch dispatch and exception policy routing.
[^vtb-handler-spec]: `src/py/vertebra/server/_handler_spec.py::compile_handler_table` — Handler spec compilation and pre-merged route exception contexts.
[^vtb-guards]: `src/py/vertebra/server/_guards.py::_GuardPlan` — Precompiled guard plans and security context resolution.
[^vtb-responses]: `src/py/vertebra/server/_responses.py::_await_async_item` — Async response completion, `_guard_native_coro`, and `before_send` predicate.
[^vtb-worker]: `src/py/vertebra/server/worker.py::Worker._process_native_batch` — Worker native batch loop and exception context wiring.
[^vtb-dispatch-tests]: `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py` — Guard binding and dispatch exception handling tests.
[^vtb-http-tls]: `src/rs/vertebra-http/src/tls.rs` — RFC 7239 `Forwarded` parsing and `CompiledProxyHeaders.identity_trusted` isolation.
[^vtb-http-config]: `src/rs/vertebra-http/src/config.rs` — `CompiledAllowedHosts` optional port matching and proxy header configuration.
[^vtb-http-access-log]: `src/rs/vertebra-http/src/access_log.rs` — Default `obfuscate_cookies` set including `vtb_csrf`, `__host-vtb-session-binding`, and `inertia_flash`.
[^vtb-py-response]: `src/rs/vertebra-py/src/response.rs` — RFC 9110 `tchar` and CTL-free header validation in `set_header` and `append_header`.
[^vtb-middleware-builtin]: `src/py/vertebra/framework/middleware/_builtin.py` — Python `Forwarded` trust boundary, `AllowedHostsMiddleware` port matching, and `RequestLoggingMiddleware`.
