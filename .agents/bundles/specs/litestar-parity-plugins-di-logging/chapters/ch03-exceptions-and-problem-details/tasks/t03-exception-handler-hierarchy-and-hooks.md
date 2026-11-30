---
type: Task
id: "ch03-exceptions-and-problem-details:t03"
chapter_id: ch03-exceptions-and-problem-details
title: "Hierarchical exception_handlers, after_exception, and before_send on routing and Vertebra"
description: "Propagate exception_handlers inner-over-outer across Route, Controller, Router, and Vertebra, and bind AppConfig exception_handlers, after_exception, before_send, and debug metadata onto registered handlers."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-exceptions-and-problem-details:t01"
read_set:
  - "src/py/vertebra/framework/_router.py:49-160"
  - "src/py/vertebra/framework/_router.py:197-320"
  - "src/py/vertebra/framework/_router.py:420-456"
  - "src/py/vertebra/framework/_app.py:98-180"
  - "src/py/vertebra/framework/_app.py:270-320"
  - "src/py/vertebra/framework/_config.py::AppConfig"
files:
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/_app.py
tests:
  - src/py/tests/unit/framework/test_exception_handlers_hierarchy.py
estimated_loc: 180
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
sources:
  - id: vtb-router
    resource: "src/py/vertebra/framework/_router.py::Route"
    title: "Route, Controller, and Router layer composition"
  - id: vtb-app
    resource: "src/py/vertebra/framework/_app.py::App"
    title: "Vertebra container initialization and add_route"
tags:
  - exception-handlers
  - hooks
  - router
  - app
commit: 713518f2
---

# Hierarchical exception_handlers, after_exception, and before_send on routing and Vertebra

## Objective & Scope Boundary

Wire Litestar-compatible hierarchical `exception_handlers` across `Route`, `Controller`, `Router`, HTTP route decorators, and `Vertebra`, and store finalized `exception_handlers`, `after_exception`, and `before_send` hooks from `AppConfig` onto `Vertebra` and each bound handler wrapper.

**Out of scope**:
- Exception class definitions and `ProblemDetailsPlugin` (owned by `t01`, `t02`).
- Runtime dispatch invocation and guard compilation (owned by `t04`, `t05`, `t06`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_router.py:49-160` — `Route`, `Route.with_context`, and `Controller.get_routes`.
- `src/py/vertebra/framework/_router.py:197-320` — `Router` and standalone `@get`/`@post`/`@put`/`@delete`/`@patch` decorators.
- `src/py/vertebra/framework/_router.py:420-456` — `_route` decorator builder.
- `src/py/vertebra/framework/_app.py:98-180` — `Vertebra.__slots__` and `Vertebra.__init__` (from `ch01`).
- `src/py/vertebra/framework/_app.py:270-320` — `Vertebra.add_route` and handler wrapper metadata attachment.
- `src/py/vertebra/framework/_config.py::AppConfig` — `exception_handlers`, `after_exception`, `before_send`, and `type_encoders` fields from `ch01`.

## Contracts & Edge Cases

- **`Route` (`src/py/vertebra/framework/_router.py`)**:
  - Add field `exception_handlers: dict[int | type[Exception], ExceptionHandler] = msgspec.field(default_factory=dict)`.
  - Update `Route.with_context(..., exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None) -> Route` to merge `merged_exc = dict(exception_handlers) if exception_handlers else {}; merged_exc.update(self.exception_handlers)` (inner layer overrides outer layer).
- **`Controller`, `Router`, and HTTP decorators (`src/py/vertebra/framework/_router.py`)**:
  - Add `exception_handlers: ClassVar[Mapping[int | type[Exception], ExceptionHandler]] = {}` on `Controller` and pass `exception_handlers=cls.exception_handlers` in `Controller.get_routes`.
  - Add `exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None` to `Router.__init__` (`__slots__` updated) and pass `exception_handlers=self.exception_handlers` in `Router.register` for every target type (`Route`, nested `Router`, `Controller`, decorated callable).
  - Add `exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None` to `get`, `post`, `put`, `delete`, `patch`, and `_route`.
- **`Vertebra` (`src/py/vertebra/framework/_app.py`)**:
  - Build on the `AppConfig` fields already frozen onto `Vertebra` by `ch01:t02`: `self._exception_handlers: dict[int | type[Exception], ExceptionHandler]`, `self._after_exception: tuple[AfterExceptionHookHandler, ...]`, `self._before_send: tuple[BeforeSendHookHandler, ...]`, and `self._type_encoders: dict[Any, Callable[[Any], Any]]`.
  - Keep `app.exception_handlers` returning a defensive shallow copy `dict(self._exception_handlers)` (`dict[int | type[Exception], ExceptionHandler]`), matching `ch01:t02` and `app.dependencies`. Expose `app.after_exception` and `app.before_send` as immutable tuples.
  - Accept `exception_handlers` on app-bound decorators `Vertebra.get/post/put/delete/patch` and `_route`.
  - In `Vertebra.add_route(route)`:
    - Preserve the route's own pre-app `exception_handlers` as `__vertebra_route_exception_handlers__ = dict(route.exception_handlers)` on the bound handler wrapper `handler_fn`.
    - Merge `self._exception_handlers` into `effective_route` via `route.with_context(..., exception_handlers=self._exception_handlers)`.
    - Attach app hook/debug metadata (`__vertebra_app_hooks__ = (self._after_exception, self._before_send, self._debug, self._type_encoders)`) onto `handler_fn` without mutating the original user function.
  - In `Vertebra.register(plugin)` (imperative plugin registration after `__init__`):
    - Whenever an imperatively registered plugin mutates `exception_handlers`, `after_exception`, `before_send`, or `type_encoders`, call `self._refresh_bound_route_exception_metadata()`.
    - `_refresh_bound_route_exception_metadata()` updates every already-registered wrapper in `self._handlers.values()` and corresponding `self._routes` entry: re-merges `self._exception_handlers` under `__vertebra_route_exception_handlers__` (preserving route-level overrides) and refreshes `__vertebra_app_hooks__`.
- **Edge cases**:
  - Reusing the same `@get` handler or `Controller` class across two `Vertebra` instances with different `exception_handlers` keeps each app's merged handlers isolated on its own wrapper.
  - Child plugin mutations to `app_config.exception_handlers`, `app_config.after_exception`, or `app_config.before_send` during `on_app_init` apply to routes registered during `Vertebra.__init__`.
  - Imperative `app.register(plugin)` called after `@app.get(...)` refreshes previously registered routes without clobbering route-level `exception_handlers` overrides.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Full layer cascade precedence | App `{404: h_app, 400: h_app400}` -> outer `Router` `{404: h_outer}` -> inner `Router` `{404: h_inner}` -> `Controller` `{404: h_ctrl}` -> `@get` `{404: h_route}` | Route resolves `404 -> h_route` and inherits `400 -> h_app400` |
| Plugin mutation capture | `InitPlugin.on_app_init` inserts handler into `app_config.exception_handlers`, appends `after_exception` and `before_send` hooks | `app.exception_handlers`, `app.after_exception`, `app.before_send`, and bound route wrapper all carry the plugin entries |
| Imperative post-route plugin registration | Register `@app.get("/x", exception_handlers={400: h_route})` first, then call `app.register(plugin)` adding `{400: h_plugin, 404: h_plugin404}`, `after_exception`, and `before_send` | Bound wrapper receives `404 -> h_plugin404`, `after_exception`, and `before_send` while preserving `400 -> h_route` |
| Defensive shallow-copy app property | Mutate `copied = app.exception_handlers; copied[500] = fn` | `isinstance(copied, dict)` is `True` and `500 not in app.exception_handlers` |
| Multi-app handler reuse | Same `@get("/x")` registered on `app_a` (`{404: h_a}`) and `app_b` (`{404: h_b}`) | Each app's bound route keeps its own handler without cross-app leakage |
| App-bound decorator `exception_handlers` | `@app.get("/y", exception_handlers={ValueError: h_val})` | Bound route merges app handlers with `{ValueError: h_val}` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_exception_handlers_hierarchy.py -q` fails before `_router.py` and `_app.py` accept `exception_handlers`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_exception_handlers_hierarchy.py src/py/tests/unit/framework/test_app.py -q && make lint-py` exits `0`.

## Acceptance Criteria

- [ ] Maps to `CH03-R3` (`REQ-08`).
- [ ] `Route`, `Controller`, `Router`, route decorators, and `Vertebra` support `exception_handlers` with inner-overrides-outer precedence.
- [ ] `Vertebra` exposes shallow-copy `exception_handlers` (matching `ch01:t02`), attaches per-app hook metadata onto registered handler wrappers, and refreshes existing routes when `register(plugin)` mutates handlers or hooks.
- [ ] Tests pass and `make lint-py` is clean.
