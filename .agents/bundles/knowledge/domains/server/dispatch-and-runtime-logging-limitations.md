---
type: Gotcha
title: Native Dispatch Guard and Exception Handling Limitations
description: Open caveats in precompiled guard bindings, before_send coverage, and exception policy routing inside native request dispatch.
status: stable
verified:
- by: agent:executor
  at: "2026-12-19T18:35:00Z"
  commit: 48cc1425
- by: agent:bb-executor
  at: "2026-12-17T06:00:00Z"
  commit: 5adf4c459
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
  resource: repo:src/py/vertebra/server/dispatch/batch.py::dispatch_batch
  title: Native batch dispatch and exception policy routing
- id: vtb-handler-spec
  resource: repo:src/py/vertebra/server/dispatch/handlers.py::compile_handler_table
  title: Handler spec compilation and pre-merged route exception contexts
- id: vtb-guards
  resource: repo:src/py/vertebra/server/dispatch/guards.py::_GuardPlan
  title: Precompiled guard plans and security context resolution
- id: vtb-responses
  resource: repo:src/py/vertebra/server/responses/coercion.py::_await_async_item
  title: Async response completion and before_send predicate
- id: vtb-worker
  resource: repo:src/py/vertebra/server/worker/runner.py::Worker._process_native_batch
  title: Worker native batch loop and exception context wiring
- id: vtb-dispatch-tests
  resource: repo:src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  title: Guard binding and dispatch exception handling tests
- id: vtb-http-tls
  resource: repo:src/rs/vertebra-http/src/tls.rs
  title: RFC 7239 Forwarded parsing and CompiledProxyHeaders.identity_trusted isolation
- id: vtb-http-config
  resource: repo:src/rs/vertebra-http/src/config/mod.rs
  title: CompiledAllowedHosts optional port matching and proxy header configuration
- id: vtb-http-access-log
  resource: repo:src/rs/vertebra-http/src/access_log.rs
  title: Default obfuscate_cookies set including CSRF, session binding, and inertia flash
- id: vtb-py-response
  resource: repo:src/rs/vertebra-py/src/response.rs
  title: RFC 9110 tchar and CTL-free header validation in set_header and append_header
- id: vtb-security-guards
  resource: repo:src/py/vertebra/framework/security/guards.py::_compile_callable_guard_plan
  title: Guard parameter annotation and positional binding compilation
- id: vtb-cli-workers
  resource: repo:src/py/vertebra/cli/workers.py::execute_worker_cli
  title: Worker CLI import, lifespan, and startup error handling
- id: vtb-cli-banner
  resource: repo:src/py/vertebra/cli/banner/renderer.py::inspect_app_summary
  title: Startup banner route count and plugin inspection
- id: vtb-middleware-builtin
  resource: repo:src/py/vertebra/framework/middleware/builtin.py
  title: Python Forwarded trust boundary, AllowedHostsMiddleware port matching, and RequestLoggingMiddleware
- id: vtb-dispatch-exceptions
  resource: repo:src/py/vertebra/server/dispatch/exceptions.py::prepare_response_coercer
  title: Pre-bound response coercer validation and weak-identity arity caches
- id: vtb-weak-cache
  resource: repo:src/py/vertebra/utils/_weak_cache.py::WeakIdentityCache
  title: Cycle-free re-entrant WeakIdentityCache and callable_cache_target
- id: vtb-telemetry-logging-setup
  resource: repo:src/py/vertebra/telemetry/logging_setup.py::configure_logging_from_env
  title: Zero-dependency root logging setup (auto, plain, json, pretty)
---

# Native Dispatch Guard and Exception Handling Limitations

<!-- truth: start -->
- `before_send` hooks run on every fully buffered result (including `Response`, `RawJsonResponse`, `RawMsgPackResponse`, `bytes`, `str`, JSON payloads, non-streaming `msgspec.Struct` responses, and `BackgroundResponse` wrapping a buffered payload); streaming, tuple, Arrow cursor, `StreamingStorageResponse`, and foreign response-object results keep their direct submission path with post-completion `before_send` notification (`on_complete` / `_notify_direct_submit_async`) rather than pre-submit response replacement [^vtb-dispatch] [^vtb-responses].
- `Guard` instances resolve their `SecurityContext` through `_resolve_security_context_sync` and `_resolve_security_context_async`; `_GuardPlan` stores `security_ctx_scope_index` and `principal_scope_index` without unused DI key fields [^vtb-guards] [^vtb-security-guards].
- Callable guards bind their first two unmarked positional parameters to `request` and `route` only when unannotated or annotated as `Any` or `object`; an unrecognized type annotation at any position or a third unmarked parameter raises `DIRegistrationError` at compile time [^vtb-security-guards].
- A guard typed `Principal` with no default rejects an unauthenticated request with 403.
- A callable guard typed `SecurityContext` or `Principal` resolves the registered non-seed security provider through the request `DIContext`, so its route never uses the sync fast path. `SecurityPlugin` always registers a `"security_context"` provider, so this applies to every such guard in an app with that plugin.
- A guard compiled as synchronous that returns an awaitable (a plain `def` wrapper around an `async def` guard) fails the request with a `TypeError` 500. The check runs per request, not at compile time.
- A generator provider that swallows the handler exception hides it only from providers entered earlier in the same scope, which then see a clean exit. The request still fails with the original exception.
- A worker `error_handler` is called once as `(request, exc)`. A handler written as `(exc, request)` receives its arguments in the wrong positions.
- Guards that declare explicit parameter markers run after request parameter validation, so a request failing both returns 400.
- Custom `coerce_response` callbacks can be pre-validated via `prepare_response_coercer` (stored in `_PREPARED_COERCERS`), and unprepared callbacks are inspected once and cached in `_DIRECT_COERCER_CACHE` through cycle-free `WeakIdentityCache` (`vertebra.utils._weak_cache`, also used to cache callback arity outside error and hot paths in queue runners, storage, and session object stores); only unweakrefable unprepared callables fall back to per-error `inspect.signature` [^vtb-dispatch-exceptions] [^vtb-weak-cache].
- Routes with exception handlers, `after_exception`, `before_send`, `debug=True`, or a worker `error_handler` never use `drive_native_batch`. They go through `_await_async_item` with the real request [^vtb-responses].
- Native dispatch passes handler coroutines directly to Rust. Static route metadata supplies the method and path on error.
- Unmatched 404s use app-level exception handlers and hooks only when the caller passes `exception_context` to `dispatch_batch`.
- WSGI mount errors always use `handle_exception_sync`; async exception handlers there run through `asyncio.run` on the calling thread.
- `Worker` builds its `ExceptionDispatchContext` only from `Vertebra` instances. A Litestar, FastAPI, or Flask app passed as `app_obj` contributes no handlers or hooks, because its same-named attributes take different arguments.
- `Worker.run` pre-merges route exception contexts onto each `HandlerSpec.exception_context` via `compile_handler_table(..., exception_context=self._exception_context)` (`contexts_premerged=True`), so `Worker._process_native_batch` reads the merged context directly without per-request cache lookups or `merge_route` calls [^vtb-handler-spec] [^vtb-worker].
- `Worker._process_native_batch` flushes pending raw items before submitting an error response, so one batch with errors produces several `submit_batch_raw` calls.
- `before_send` hooks in `Worker._process_native_batch` follow the same `_runs_before_send` split as `dispatch_batch`: buffered results run `_submit_with_before_send`, while streaming, tuple, Arrow cursor, and storage results use direct submission with post-completion `before_send` notification [^vtb-worker] [^vtb-responses].
- Guard and exception tests exercise native response submission with `TestResponseSink` [^vtb-dispatch-tests].
- `Vertebra.register(plugin)` after startup rebinds app guards on every bound route and procedure, but a handler table already built by `compile_handler_table` keeps the guards it read at compile time. Register guard-contributing plugins before the server compiles its handler table, or recompile it [^vtb-handler-spec].
<!-- truth: end -->

## Documentation verification

- The exception handling guide in `docs/usage/routing-and-handlers.md` was verified by running its examples through `dispatch_batch` with a request double, not through a live `vtb run` server.
- `_default_coerce_response` sets `content-type: application/json` for coerced JSON error payloads at the Python layer (`exceptions.py`), while custom `coerce_response` callbacks remain responsible for their own headers.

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
- Native handlers given 3-tuple `(request_id, coro, status)` items without a `Request` log `request_id` only (`method=None`, `path=None`). 4-tuple items `(request_id, coro, status, req)` propagate `method`, `path`, and `request_id` through `ProtocolFinalizer::Native`, `ProtocolFinalizer::StreamDone`, `ResponseStream`, and `try_submit_native_special`.
- `ProtocolFinalizer::into_stream_done` consumes `self` by value (`clippy::wrong_self_convention`) to transfer `error_meta` without cloning. `try_submit_native_special`'s `AfterSubmit` arm accepts `error_meta: Option<(&str, &str)>`, though inline `AfterSubmit` with `Some((method, path))` is verified by code inspection while Rust unit tests pass `None` and suspended `AfterSubmit` is covered via `ProtocolFinalizer::Native::on_return`.
- Rebuilding `_vertebra` after Rust edits requires `uv run --no-sync maturin develop --uv` (using root `pyproject.toml`) rather than `-m src/rs/vertebra-py/Cargo.toml`, which installs a separate `vertebra_py` wheel outside `src/py/vertebra/`.
- The WSGI response-submit failure in `wsgi/pool.rs` logs `request_id` only, and no test covers it. The sync-raising ASGI/RSGI call paths remain untested.
- `execute_single_wsgi_item` takes one extra `Arc::clone` of the batch snapshot per request so the error arm can read method and path. That is a refcount increment, not an allocation.
- A logging failure inside `log_app_exception` is swallowed.
- The Cargo package is `vertebra-py`; `_vertebra` is the lib name. `cargo clippy -p _vertebra` matches no package.

## Python worker logging bootstrap (`supervisor/_worker.py`)

- `supervisor._worker.main` configures logging after the app import. Records that Vertebra or user code emit during import go through whatever the root logger has at that moment, so `INFO` records from that window are dropped unless the app configures logging itself.
- When the app installs a root handler at import time, `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` are ignored in that worker, and the `starting, app=` line appears only if the app's own level allows `INFO`.
- A `WorkerStartupError` raised by `Worker.run` is no longer logged inside `server/worker/runner.py`. A caller of `run_worker` other than `supervisor._worker.main` must log `__cause__` itself. The embedded Rust worker path logs it in `vertebra-http` `main.rs`.
- The worker imports zero-dependency `vertebra.telemetry.logging_setup` (`auto`, `plain`, `json`, and `pretty` formats without `rich`), avoiding Rich import overhead at worker boot [^vtb-telemetry-logging-setup].
- The tests call `main()` in-process with `import_app`, `resolve_worker_targets`, and `run_worker` replaced. A real forked SHM worker exiting `78` under the Rust supervisor is not exercised by this task.

## Rust `vertebra-server` tracing, embedded logging, and exit `78` (`vertebra-http/src/main.rs`)

- The default filter is `vertebra_server={lvl},vertebra_http={lvl},vertebra_core={lvl},hyper=warn,h2=warn,quinn=warn,rustls=warn,warn`. Without the `vertebra_server` directive the binary's own records (`vertebra-server starting`) fall to the trailing `warn`. `_vertebra` (`vertebra-py`) and the database crates still sit at `warn` unless `RUST_LOG` names them.
- `find_server_binary` returns `src/py/vertebra/bin/vertebra-server` before any `target/` build, and `make dev` does not refresh that git-ignored copy. A stale copy that lacks newer `_vertebra` symbols fails live-server tests at import; set `VERTEBRA_SERVER_BINARY` to the `target/debug` build or remove the stale file.
- `cargo clippy -p vertebra-http --features tls,http3,compression,gcp` fails: `vertebra-http` has no `gcp` feature. Package-scoped Clippy must use `--features tls,http3,compression`.
- Exit `78` covers an app import or attribute failure, an embedded worker `WorkerStartupError`, and an SHM worker startup failure. Other embedded worker errors still exit `1` with the Rust `Error: ...` line. Errors raised while `spawn_python_workers` prepares the app (for example `init_transport`) also exit `1`.
- `Topology::Embedded` with `workers > 1` runs `EmbeddedSupervisor`; whether the parent exits `78` when its children do is not changed or tested here.
- `configure_embedded_python_logging` imports `vertebra.telemetry.logging_setup` and calls `configure_logging_from_env(preserve_user_handlers=True)` in the server process for both topologies after the app import. Import-time `INFO` records go through whatever the root logger has then [^vtb-telemetry-logging-setup].
- `emit_fatal_error` in `vertebra-http/src/main.rs` logs fatal startup errors through `tracing::error!`, so `VERTEBRA_LOG_FORMAT=json` formats them as JSON; only output emitted outside Rust `tracing` (such as pre-logging Python output or panics) writes non-JSON lines, and the JSON test checks only the `vertebra-server starting` record.
- No test covers `preserve_user_handlers=True` keeping an app-installed root handler in the embedded path, the `err.print` fallbacks, or two free-threaded workers failing at once.

## Proxy headers, streaming middleware, and header validation

- RFC 7239 `Forwarded` trust-boundary walks isolate client-supplied values outside trusted CIDRs in both [`tls.rs`](../../../../../src/rs/vertebra-http/src/tls.rs)[^vtb-http-tls] and [`builtin.py`](../../../../../src/py/vertebra/framework/middleware/builtin.py)[^vtb-middleware-builtin]. `CompiledProxyHeaders.identity_trusted` is configured separately from forwarding `trusted_hosts` so proxy identity headers are accepted only from explicitly trusted identity proxies [^vtb-http-tls] [^vtb-http-config].
- `CompiledAllowedHosts` and `AllowedHostsMiddleware` accept optional `:port` suffixes on configured host patterns [^vtb-http-config] [^vtb-middleware-builtin].
- Default `obfuscate_cookies` redaction covers `vtb_csrf`, `__host-vtb-session-binding`, and `inertia_flash` in both Rust access logging and Python `RequestLoggingConfig` [^vtb-http-access-log].
- Streaming responses, `TopicSubscription`, `GrpcResponseStream`, and async `StreamingStorageResponse` pass through app and route middleware (including `BackgroundResponse` unwrapping) without collapsing into unary buffers [^vtb-responses] [^vtb-handler-spec] [^vtb-dispatch].
- `Response.set_header` and `Response.append_header` validate header names against RFC 9110 `tchar` and reject control characters in header values via shared `validate_header_pair` [^vtb-py-response].

## Worker CLI and banner summary (`cli/workers.py`, `cli/banner/renderer.py`)

- `execute_worker_cli` returns `EXIT_STARTUP_FAILURE` (`78`) on `import_app` exceptions, pre-entry `enter_app_server_lifespan` failures, and post-entry `(WorkerStartupError, ImproperConfigurationError)` errors [^vtb-cli-workers]. Invalid `WorkerRunner.parse_lanes` inputs (`ValueError`) and other post-lifespan exceptions (such as `KeyError`/`ValueError` from `WorkerRunner.run_oneshot`) still propagate, and `Worker.startup()` / native `app.startup()` failures inside `_serve_workers` that do not wrap in `WorkerStartupError` or `ImproperConfigurationError` are not converted to `78`.
- `inspect_app_summary` computes `max(len(routes), len(handlers))` across sized `routes` and `_handlers` attributes so `Vertebra` apps with handler-only routes (such as `ensure_dev_welcome_route`) include them [^vtb-cli-banner].

[^vtb-dispatch]: `src/py/vertebra/server/dispatch/batch.py::dispatch_batch` — Native batch dispatch and exception policy routing.
[^vtb-handler-spec]: `src/py/vertebra/server/dispatch/handlers.py::compile_handler_table` — Handler spec compilation and pre-merged route exception contexts.
[^vtb-guards]: `src/py/vertebra/server/dispatch/guards.py::_GuardPlan` — Precompiled guard plans and security context resolution.
[^vtb-responses]: `src/py/vertebra/server/responses/coercion.py::_await_async_item` — Async response completion and `before_send` predicate.
[^vtb-worker]: `src/py/vertebra/server/worker/runner.py::Worker._process_native_batch` — Worker native batch loop and exception context wiring.
[^vtb-dispatch-tests]: `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py` — Guard binding and dispatch exception handling tests.
[^vtb-http-tls]: `src/rs/vertebra-http/src/tls.rs` — RFC 7239 `Forwarded` parsing and `CompiledProxyHeaders.identity_trusted` isolation.
[^vtb-http-config]: `src/rs/vertebra-http/src/config/mod.rs` — `CompiledAllowedHosts` optional port matching and proxy header configuration.
[^vtb-http-access-log]: `src/rs/vertebra-http/src/access_log.rs` — Default `obfuscate_cookies` set including `vtb_csrf`, `__host-vtb-session-binding`, and `inertia_flash`.
[^vtb-py-response]: `src/rs/vertebra-py/src/response.rs` — RFC 9110 `tchar` and CTL-free header validation in `set_header` and `append_header`.
[^vtb-middleware-builtin]: `src/py/vertebra/framework/middleware/builtin.py` — Python `Forwarded` trust boundary, `AllowedHostsMiddleware` port matching, and `RequestLoggingMiddleware`.
[^vtb-security-guards]: `src/py/vertebra/framework/security/guards.py::_compile_callable_guard_plan` — Guard parameter annotation and positional binding compilation.
[^vtb-cli-workers]: `src/py/vertebra/cli/workers.py::execute_worker_cli` — Worker CLI import, lifespan, and startup error handling.
[^vtb-cli-banner]: `src/py/vertebra/cli/banner/renderer.py::inspect_app_summary` — Startup banner route count and plugin inspection.
[^vtb-dispatch-exceptions]: `src/py/vertebra/server/dispatch/exceptions.py::prepare_response_coercer` — Pre-bound response coercer validation and weak-identity arity caches.
[^vtb-weak-cache]: `src/py/vertebra/utils/_weak_cache.py::WeakIdentityCache` — Cycle-free re-entrant `WeakIdentityCache` and `callable_cache_target`.
[^vtb-telemetry-logging-setup]: `src/py/vertebra/telemetry/logging_setup.py::configure_logging_from_env` — Zero-dependency root logging setup (`auto`, `plain`, `json`, `pretty`).
