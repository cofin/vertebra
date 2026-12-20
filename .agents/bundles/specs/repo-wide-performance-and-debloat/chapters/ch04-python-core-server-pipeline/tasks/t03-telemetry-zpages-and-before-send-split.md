---
type: Task
id: "ch04:t03"
chapter_id: ch04-python-core-server-pipeline
title: "Split Observation before_send and Harden Telemetry and ZPages"
description: "Split ExceptionDispatchContext.before_send into mutating vs observation-only hooks, use native _vertebra trace ID generators, shard ZPagesRegistry RPC counters, bound DbPoolRecorder, fix TelemetryPlugin unindexed-route span leak, lock RouteLabels, and deduplicate telemetry logging."
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/server/dispatch/exceptions.py
  - src/py/vertebra/framework/telemetry.py
  - src/py/vertebra/framework/plugins.py
  - src/py/vertebra/server/platform.py
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/telemetry/logger.py
  - src/py/vertebra/telemetry/logging_setup.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/telemetry/test_plugin.py
  - src/py/tests/unit/telemetry/test_otel.py
  - src/py/tests/unit/telemetry/test_logger.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/framework/test_plugins.py
files:
  - src/py/vertebra/server/dispatch/exceptions.py
  - src/py/vertebra/framework/telemetry.py
  - src/py/vertebra/framework/plugins.py
  - src/py/vertebra/server/platform.py
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/telemetry/logger.py
  - src/py/vertebra/telemetry/logging_setup.py
tests:
  - src/py/tests/unit/telemetry/test_plugin.py
  - src/py/tests/unit/telemetry/test_otel.py
  - src/py/tests/unit/telemetry/test_logger.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/framework/test_plugins.py
estimated_loc: 680
plan_revision: 3
plan_commit: f9db7db3
commit: 194bdc6e
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: py-exceptions
    resource: repo:src/py/vertebra/server/dispatch/exceptions.py::ExceptionDispatchContext
    title: "ExceptionDispatchContext and before_send hook helpers"
  - id: py-telemetry
    resource: repo:src/py/vertebra/framework/telemetry.py::TelemetryPlugin
    title: "TelemetryPlugin span tracking and before_send hook"
  - id: py-plugins
    resource: repo:src/py/vertebra/framework/plugins.py::RouteLabels
    title: "RouteLabels handler index lookup"
  - id: py-platform
    resource: repo:src/py/vertebra/server/platform.py::ZPagesRegistry
    title: "ZPagesRegistry RPC stats and ZPagesPlugin tracker"
  - id: py-otel
    resource: repo:src/py/vertebra/telemetry/otel.py::TraceContext
    title: "TraceContext ID generation and DbPoolRecorder"
  - id: py-logger
    resource: repo:src/py/vertebra/telemetry/logger.py::LogHandler
    title: "Structured LogHandler and formatting helpers"
  - id: py-log-setup
    resource: repo:src/py/vertebra/telemetry/logging_setup.py::StructuredFormatter
    title: "Stdlib structured and JSON log formatters"
tags:
  - telemetry
  - zpages
  - observability
  - performance
  - debloat
  - python
---

# Split Observation before_send and Harden Telemetry and ZPages

## Objective & Scope Boundary

Separate response-mutating `before_send` hooks from observation-only hooks in `ExceptionDispatchContext` so `TelemetryPlugin` and `ZPagesPlugin` no longer force every request off native batch fast paths (`ch04:t06` wires worker/batch callers)[^ch-spec][^py-exceptions]. Switch `TraceContext` ID generation to native `_vertebra.new_trace_ids()` / `new_span_id()`, shard `ZPagesRegistry` RPC counters, bound `DbPoolRecorder` with `deque(maxlen=...)`, fix the `TelemetryPlugin` open-span leak on unindexed routes, lock `RouteLabels` for `3.14t` safety, and deduplicate `telemetry/{logger,logging_setup,otel}.py` (`~850–1,050` LOC saved)[^py-telemetry][^py-plugins][^py-platform][^py-otel][^py-logger][^py-log-setup].

Scope is strictly limited to the 7 listed source files and 6 listed test files. Do not edit `worker/runner.py`, `worker/runtime.py`, `dispatch/batch.py`, or `responses/coercion.py` (owned by `ch04:t06`).

## Bounded Read Manifest

- `src/py/vertebra/server/dispatch/exceptions.py` — `ExceptionDispatchContext`, `apply_before_send_{sync,async}`, and `handle_exception_{sync,async}`.
- `src/py/vertebra/framework/telemetry.py` — `TelemetryPlugin._open_request_span`, `_make_before_send_hook`, and `_RequestSpanHook`.
- `src/py/vertebra/framework/plugins.py` — `RouteLabels.bind`, `label_for`, and `_load`.
- `src/py/vertebra/server/platform.py` — `ZPagesRegistry.record_rpc`, `handle_zpage("/rpcz")`, and `ZPagesPlugin._make_rpc_tracker`.
- `src/py/vertebra/telemetry/otel.py` — `TraceContext.{generate,new_child}`, `DbPoolRecorder`, `GenAiRecorder`, and `EventLoopRecorder`.
- `src/py/vertebra/telemetry/{logger,logging_setup}.py` — Shared extra-field extraction, timestamp/plain formatting, and traceback formatting.
- `src/py/vertebra/_vertebra.pyi::new_span_id` and `src/py/vertebra/_vertebra.pyi::new_trace_ids` — Native trace and span ID generator signatures.

## Contracts & Edge Cases

- **Observation-only `before_send` contract (`server/dispatch/exceptions.py`)**:
  - Add `mark_observation_before_send(hook)` and `is_observation_before_send(hook) -> bool` using `__vertebra_observation_only__ = True` (slotted hook types expose `__vertebra_observation_only__` in `__slots__` or as a class/property attribute so marking never raises `AttributeError`)[^py-exceptions].
  - Compute `mutating_before_send`, `observation_before_send`, `has_mutating_before_send`, `has_observation_before_send`, `has_header_emitting_observation_before_send`, and `has_async_observation_before_send` in `ExceptionDispatchContext.__post_init__`.
  - Keep `has_custom_pipeline` `False` when `before_send` contains only synchronous observation hooks (and no `exception_handlers`, `after_exception`, `debug`, or `error_handler`). Guard `ExceptionDispatchContext.merge_route`'s fast-return with `and not self.has_observation_before_send` so app-level `TelemetryPlugin`/`ZPagesPlugin` observation hooks are never dropped when a route declares its own `exception_handlers` or `type_encoders`. Preserve `before_send` order intact whenever `has_mutating_before_send` is `True`.
  - Provide `apply_observation_before_send_sync(request, status, hooks) -> bytes | None` and `apply_observation_before_send_async(request, status, hooks) -> bytes | None` that invoke each hook's unified `on_direct_submit(request, status)` callback and concatenate any returned compact binary header bytes for `submit_batch_raw`.
  - Deduplicate shared exception-handling prologue/epilogue between `handle_exception_sync` and `handle_exception_async`.
- **`TelemetryPlugin` open-span leak fix, slotted observation marker & unified direct-submit callback (`framework/telemetry.py`)**:
  - In `finalize_request_span`, always pop `open_spans.pop(req_key, None)` even when `label is None` (unindexed route / unmatched path) so `_open_request_span` entries never leak until capacity eviction[^py-telemetry].
  - Add observation marker attribute(s) (e.g., `__vertebra_observation_only__`) to `_RequestSpanHook.__slots__` (or expose class/property attributes on `_RequestSpanHook`) so observation tagging never raises `AttributeError`, and mark `_RequestSpanHook` observation-only for BOTH `propagate_trace_headers=False` and default `propagate_trace_headers=True`.
  - Implement ONE unified direct-submit callback `on_direct_submit(request, status) -> bytes | None` on `_RequestSpanHook` that atomically pops/finalizes the open span and, when `propagate_trace_headers=True` (and path is not excluded), encodes the exact finalized span's `context.format()` into compact binary header bytes (`b"\x0btraceparent\x37\x00" + traceparent.encode("ascii")`), keeping default `TelemetryPlugin(propagate_trace_headers=True)` on `submit_batch_raw` with matching `span_id`s between the recorded span and emitted header while preserving `set_header_if_absent` on buffered/direct `Response` objects.
  - Deduplicate the repeated open-span capacity eviction loops in `_open_request_span`.
- **`RouteLabels` thread safety (`framework/plugins.py`)**:
  - Protect `_apps`, `_labels`, `_unindexed`, and `_handler_count` updates with a `threading.Lock`, keeping fast-path `self._labels.get(handler_id)` reads lock-free via atomic dict replacement and immutable snapshot swap[^py-plugins].
- **`ZPagesRegistry` sharded RPC counters & observation tracker (`server/platform.py`)**:
  - Mark `ZPagesPlugin._make_rpc_tracker()` observation-only and attach `on_direct_submit(request, status)` so it observes raw batch status without `Response` allocation[^py-platform].
  - Shard `ZPagesRegistry.record_rpc` across striped shard locks and dicts (keyed by `(threading.get_ident() >> 4) & 31` or per-thread shard) instead of contending on global `self._lock`; aggregate shard counts under shard locks on `/rpcz` snapshot reads.
- **Native trace IDs, bounded `DbPoolRecorder`, and logging dedup (`telemetry/{otel,logger,logging_setup}.py`)**:
  - Replace `os.urandom(24).hex()` in `TraceContext.generate()` with `new_trace_ids()` and `secrets.token_hex(8)` in `TraceContext.new_child()` with `new_span_id()` from `vertebra._vertebra`[^py-otel].
  - Change `DbPoolRecorder.__init__(self, *, max_samples: int = 1024)` to store `deque(maxlen=max(1, max_samples))`, preserving zero-arg construction and exact `samples`/`record_sample`/`drain_samples` APIs[^py-otel].
  - Unify duplicated extra-field extraction, timestamp formatting, plain-text rendering, and traceback formatting across `logger.py` and `logging_setup.py`[^py-logger][^py-log-setup].

## Test Matrix

- **Observation-only `ExceptionDispatchContext` & slotted `_RequestSpanHook`**: Verify `has_custom_pipeline is False` and `has_mutating_before_send is False` with `ZPagesPlugin`, `TelemetryPlugin()` (default `propagate_trace_headers=True`, setting `has_header_emitting_observation_before_send is True`), and `TelemetryPlugin(TelemetryConfig(propagate_trace_headers=False))`, verifying zero `AttributeError` on `_RequestSpanHook.__slots__`, identical `span_id` between the recorded span and compact `traceparent` bytes returned by `on_direct_submit(request, status)`, `set_header_if_absent` preservation on `Response`, `merge_route` preserving app-level observation hooks when merged with a route-level `exception_handlers`/`type_encoders` context (`test_dispatch_exceptions_and_guards.py`), and full registration order when a user mutating hook is added.
- **Unindexed-route span leak regression**: Open a request span on an unindexed handler ID (`label is None`), finalize it, and assert `len(plugin._open_spans) == 0` with zero evictions over `open_span_capacity + 10` requests.
- **Concurrent `RouteLabels` & sharded `ZPagesRegistry.record_rpc`**: Stress concurrent `bind`/`label_for` and multi-thread `record_rpc` calls, asserting exact total counts and error counts on `/rpcz`.
- **Native trace IDs & bounded `DbPoolRecorder`**: Verify `TraceContext.generate()` and `new_child()` produce valid 32-hex/16-hex W3C IDs via `_vertebra`, and verify `DbPoolRecorder` retains at most `max_samples` newest entries.
- **Logging dedup parity**: Verify `LogHandler` (JSON and plain), `DevFormatter`, `StructuredFormatter`, and `JsonFormatter` preserve exact output formatting, trace context fields, and cyclic-value fallback.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/dispatch/exceptions.py src/py/vertebra/framework/telemetry.py src/py/vertebra/framework/plugins.py src/py/vertebra/server/platform.py src/py/vertebra/telemetry
uv run --no-sync mypy src/py/vertebra/server/dispatch/exceptions.py src/py/vertebra/framework/telemetry.py src/py/vertebra/framework/plugins.py src/py/vertebra/server/platform.py src/py/vertebra/telemetry
uv run --no-sync pytest src/py/tests/unit/telemetry/test_plugin.py src/py/tests/unit/telemetry/test_otel.py src/py/tests/unit/telemetry/test_logger.py src/py/tests/unit/server/test_platform.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/framework/test_plugins.py -q --tb=short
```

## Acceptance Criteria

- [ ] `ExceptionDispatchContext` cleanly separates mutating vs observation-only `before_send` hooks while preserving full backward compatibility and mixed-hook ordering, and `_RequestSpanHook` supports observation markers on its `__slots__` with ONE unified `on_direct_submit` callback returning matching compact `traceparent` bytes for default `propagate_trace_headers=True`.
- [ ] `TelemetryPlugin` no longer leaks open spans on unindexed routes, `RouteLabels` is lock-protected, `ZPagesRegistry.record_rpc` uses sharded counters, `DbPoolRecorder` is bounded with `deque(maxlen=...)`, and `TraceContext` calls `_vertebra.new_trace_ids()` / `new_span_id()`.
- [ ] Shared formatting and extra-field helpers across `telemetry/{logger,logging_setup,otel}.py` are deduplicated without changing emitted log formats.
- [ ] All targeted `ruff`, `mypy`, and `pytest` checks pass.

[^ch-spec]: `../spec.md`
[^py-exceptions]: `src/py/vertebra/server/dispatch/exceptions.py::ExceptionDispatchContext`
[^py-telemetry]: `src/py/vertebra/framework/telemetry.py::TelemetryPlugin`
[^py-plugins]: `src/py/vertebra/framework/plugins.py::RouteLabels`
[^py-platform]: `src/py/vertebra/server/platform.py::ZPagesRegistry`
[^py-otel]: `src/py/vertebra/telemetry/otel.py::TraceContext`
[^py-logger]: `src/py/vertebra/telemetry/logger.py::LogHandler`
[^py-log-setup]: `src/py/vertebra/telemetry/logging_setup.py::StructuredFormatter`
