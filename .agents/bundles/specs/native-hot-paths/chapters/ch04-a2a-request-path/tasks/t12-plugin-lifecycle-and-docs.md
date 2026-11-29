---
type: Task
id: "native-hot-paths:ch04:t12"
chapter_id: ch04-a2a-request-path
title: Plugin lifecycle and documentation
description: Close the A2A service on native app shutdown so queued webhooks drain and stream buffers are released, pass normalized headers from the Litestar mount, and document the chapter's behavior changes.
status: draft
state: pending
priority: medium
verification_strategy: native-and-litestar-mount-tests
worksheet_format: compact
depends_on: ["native-hot-paths:ch04:t06", "native-hot-paths:ch04:t11"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/framework/_app.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - docs/usage/a2a-and-workflows.md
  - docs/reference/agent.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
files:
  - src/py/vertebra/agent/plugin.py
  - docs/usage/a2a-and-workflows.md
  - docs/reference/agent.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests:
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 110
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 2.9 and 3
tags: [a2a, plugin, lifecycle, docs]
---
# Plugin lifecycle and documentation

## Objective & Scope Boundary

Wire the A2A lifecycle into `AgentPlugin` and write the documentation of chapter spec section 3. [^chapter-spec] Covers the lifecycle half of brief items 5 and 6. In `agent/plugin.py` edit only `mount_native` and `_mount_litestar_a2a`. Do not register the agent card in the Rust discovery cache; ch09 does that. Do not edit the MCP mount code.

## Bounded Read Manifest

In `plugin.py` read `__init__`, `mount_native`, `_build_a2a_handler`, and `_mount_litestar_a2a`. In `framework/_app.py` read `on_shutdown` and how shutdown hooks are awaited. In `service.py` read `close` and `aclose` after t05 and t06. In `routes.py` read `handle_request` and `dispatch` after t09.

## Contracts & Edge Cases

- `mount_native` calls `app.on_shutdown(self.a2a_service.aclose)` once when `a2a_service` is not `None`. Mounting twice on one app does not register twice; track the app in `self._a2a_shutdown_apps`, a `weakref.WeakSet`.
- `A2AService.aclose` then stops running tasks, drains and closes a dispatcher the service built, and releases stream buffers, as t05 and t06 define.
- The Litestar mount keeps appending `service.aclose` to `on_shutdown`.
- The Litestar endpoint builds its header `dict` once with lowercase keys and calls the handler's `dispatch`. It no longer goes through the lowercasing in `handle_request`.
- `_mount_litestar_a2a` keeps every route-collision check and error message.
- A dispatcher passed in by the application through `A2AConfig.push_dispatcher` is not closed by the service. The usage doc tells the application to `await dispatcher.aclose()`.

| Case | Behavior |
| --- | --- |
| Native app shuts down with webhooks queued | Delivered within the 5 s drain window, then clients close |
| Native app shuts down with a running task | Task is cancelled and settled as `failed`, as `aclose` does today |
| A2A disabled | No shutdown hook is registered |
| Shutdown hook runs twice | Second `aclose` is a no-op |

Documentation:

- `docs/usage/a2a-and-workflows.md`: webhook delivery is queued, ordered per task, bounded, and best-effort; `drain`, `aclose`, `dropped`, `max_pending`, `delivery_shards`, and `dns_ttl_seconds`; transports and clients are `httpx2` types.
- `docs/reference/agent.md`: `encode_json_sorted`; the `A2ATaskStore` attributes `blocking_io` and `settlement_notifications`; `watch_settlement`, `add_eviction_listener`, and `task_page`; `A2AService.handle_decoded`.
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`: A2A 1.0 JSON decodes into `agent/a2a/wire.py` structs with protobuf for gRPC and non-canonical input; streams are event-driven with a poll only for `CacheSseStreamBroker`; the `_enter_request_task` rule of section 2.11; replay buffers close on task eviction. Add a `verified` entry and keep sources and footnotes matched.
- Write present-tense prose with no history notes and no standalone `---` rules.

## Test Matrix

Add to `test_a2a_http_bindings.py`:

| Test | Asserts |
| --- | --- |
| `test_native_app_shutdown_closes_the_a2a_service` | After the app's shutdown hooks run, a queued webhook was delivered, the dispatcher's built clients are closed, and no replay buffer remains |
| `test_native_mount_registers_one_shutdown_hook` | Mounting twice leaves one `aclose` hook |
| `test_litestar_mount_dispatches_with_normalized_headers` | With `handle_request` patched to fail, a Litestar request succeeds; skipped when Litestar is not installed |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/plugin.py
uv run --no-sync mypy src/py/vertebra/agent/plugin.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q
```

Run `make docs` only at `/flow:finish`; it is outside the 60-second gate.

## Acceptance Criteria

- The new tests pass; the HTTP binding and plugin suites pass.
- The three documents describe current behavior and name no removed symbol: `git grep -nE "_observe_stream|_ordered_json|_canonicalize_value" docs .agents/bundles/knowledge` returns nothing.
- Chapter spec section 3 reads `[3/3 files documented]`.
- Measurement, recorded here: time for the app's shutdown hooks to finish with 100 queued webhooks to a 1 ms mock endpoint. It completes under the 5 s drain window with zero dropped events.

## Notes & Discoveries

Done:

- `AgentPlugin.mount_native` registers `a2a_service.aclose` with `app.on_shutdown` once per app. `App` defines `__slots__` without `__weakref__`, so the worksheet's `weakref.WeakSet` raises `TypeError`; `_a2a_shutdown_apps` is a plain list checked by identity (a plugin mounts on one app in practice).
- `A2AService.aclose` and `close` are idempotent through `_closed`, so a second shutdown hook run does nothing.
- The Litestar A2A endpoint lowercases header keys once and calls `A2AHttpHandler.dispatch`; route-collision checks and the `on_shutdown` append are unchanged.
- Documentation: `docs/usage/a2a-and-workflows.md` gains "Webhook delivery" (queued, ordered per task, bounded, best-effort; `drain`, `aclose`, `dropped`, `max_pending`, `delivery_shards`, `dns_ttl_seconds`; `httpx2` transport). `docs/reference/agent.md` documents `handle_decoded`, the `A2ATaskStore` attributes and hooks, `PushNotificationDispatcher`, and `encode_json_sorted`. `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` section 4 gains the A2A request path, task store and streams, and request-task rule bullets, with `a2a-wire` and `a2a-tasks` sources and footnotes and a `verified` entry.

Not done here: chapter spec section 3 still reads `[0/3 files documented]`; the executor brief limits Flow Markdown edits to this chapter's worksheets, so the coordinator updates it to `[3/3 files documented]`.

Verification: ruff and mypy pass on `plugin.py`; `test_a2a_http_bindings.py` and `test_mcp_core_and_plugin.py` pass (116 tests) with the three new tests (the Litestar test runs; Litestar is installed). `git grep -nE "_observe_stream|_ordered_json|_canonicalize_value" docs .agents/bundles/knowledge` returns nothing. The docs viewport-width and inline-comment checks in `test_examples.py` pass. `make docs` is left for `/flow:finish`.

Measurement (`t12_bench.py` scratch script, load average 13): app shutdown with 100 queued webhooks to a 1 ms mock endpoint finishes in 0.157 s with 100 delivered and 0 dropped.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.9 and 3.
