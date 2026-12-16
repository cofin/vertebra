---
type: Task
id: "ch01:t07"
chapter_id: ch01-cli-and-logging
title: "Handle worker CLI import failures and startup route counts (#440)"
description: "Catch app import and startup errors in execute_worker_cli with EXIT_STARTUP_FAILURE (78) and count handler-only routes accurately in inspect_app_summary."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch01:t06"
read_set:
  - "src/py/vertebra/cli/workers.py:27-60"
  - "src/py/vertebra/cli/workers.py:140-156"
  - "src/py/vertebra/cli/banner/renderer.py:51-71"
  - "src/py/tests/unit/cli/test_cli_banner.py:268-327"
  - "src/py/tests/unit/cli/test_cli_commands.py:606-680"
files:
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/cli/banner/renderer.py
tests:
  - src/py/tests/unit/cli/test_cli_banner.py
  - src/py/tests/unit/cli/test_cli_commands.py
estimated_loc: 100
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: cli-workers
    resource: "repo:src/py/vertebra/cli/workers.py::execute_worker_cli"
    title: "Worker-only and oneshot CLI execution"
  - id: cli-banner
    resource: "repo:src/py/vertebra/cli/banner/renderer.py::inspect_app_summary"
    title: "StartupSummary route and plugin inspection"
tags:
  - cli
  - banner
  - workers
  - issue-440
completed_at: 2026-12-16T01:37:42Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve part 2 of GitHub issue `#440` across worker execution and banner inspection. Catch application import, factory, and `WorkerStartupError` / `ImproperConfigurationError` failures in `execute_worker_cli` with concise root-cause logging and `EXIT_STARTUP_FAILURE` (`78`), and update `inspect_app_summary` so `Vertebra` apps with handler-only routes report accurate route counts.

Scope boundaries:
- Do not modify `cli/run.py` or `cli/plugin_registry.py` (handled in `ch01:t06`).

## Bounded Read Manifest

- `src/py/vertebra/cli/workers.py:27-60,140-156` — `execute_worker_cli` app import and lifespan error handling[^cli-workers]
- `src/py/vertebra/cli/banner/renderer.py:51-71` — `inspect_app_summary`[^cli-banner]
- `src/py/tests/unit/cli/test_cli_banner.py:268-327` — `inspect_app_summary` and `StartupSummary` tests
- `src/py/tests/unit/cli/test_cli_commands.py:606-680` — worker startup failure and exit code 78 tests

## Symbol & Signature Contracts

1. **`execute_worker_cli` (`src/py/vertebra/cli/workers.py`)**:
   - Import `EXIT_STARTUP_FAILURE` from `vertebra.cli.errors` and `ImproperConfigurationError` from `vertebra.typing`.
   - Wrap `app = import_app(app_path)` in `try/except Exception as exc`: log `"Worker startup failed during import of %r: %s"` with `exc_info=True` and return `EXIT_STARTUP_FAILURE` (`78`).
   - Around both `with enter_app_server_lifespan(app, app_path=app_path):` blocks (`src/py/vertebra/cli/workers.py:49` and `src/py/vertebra/cli/workers.py:141`), track `lifespan_entered = False` and set `lifespan_entered = True` upon entering the `with` body. Catch `Exception as exc` when `not lifespan_entered` (covering arbitrary plugin `server_lifespan` startup exceptions such as `RuntimeError`), log `"Worker startup failed during lifespan startup for %r: %s"` with `exc_info=True`, and return `EXIT_STARTUP_FAILURE` (`78`).
   - Wrap `WorkerRunner.run_oneshot` / `_serve_workers` `WorkerStartupError` and `ImproperConfigurationError` so `execute_worker_cli` logs a concise root-cause message (`exc.__cause__ or exc`) and returns `EXIT_STARTUP_FAILURE` (`78`) instead of crashing with an uncaught traceback.
2. **`inspect_app_summary` (`src/py/vertebra/cli/banner/renderer.py`)**:
   - Inspect `routes = getattr(app, "routes", None)` and `handlers = getattr(app, "_handlers", None)`.
   - When `isinstance(routes, Sized)` and `isinstance(handlers, Sized)`: compute `route_count = max(len(routes), len(handlers))` (so a `Vertebra` app with `ensure_dev_welcome_route()` registered in `_handlers` includes that route in `route_count`, while normal apps with `routes` keep exact `len(routes)` when `_handlers` matches or is smaller).
   - Keep fallback to `handlers` when `routes is None` and safe `None`/`()` behavior for unsized foreign objects.

## Edge Cases & Error Semantics

- **Existing `test_queues_cli.py` / `test_run_with_workers.py` errors**: Check if any test in `test_queues_cli.py` or `test_run_with_workers.py` expects `execute_worker_cli` to raise `ImproperConfigurationError` or `KeyError` vs returning `EXIT_STARTUP_FAILURE`; if a test asserts a specific exception for `run_oneshot` unknown job name, keep `KeyError`/`ValueError` propagation for missing job names in `--oneshot-job` while catching `import_app` and `WorkerStartupError` to return `78`.
- **Non-sized `routes` or non-iterable `plugins`**: Continue returning `None` and `()` without raising `TypeError`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/cli/test_cli_commands.py`**:
  - Add parametrized test calling `execute_worker_cli` with a missing module, missing attribute, failing factory, failing plugin `server_lifespan` (`RuntimeError` from `enter_app_server_lifespan`), and `WorkerStartupError`, asserting return code `EXIT_STARTUP_FAILURE == 78` and concise single error log record.
- **`src/py/tests/unit/cli/test_cli_banner.py`**:
  - Add test where `app = Vertebra()` has `app.ensure_dev_welcome_route(force_dev=True)` called and verify `inspect_app_summary(app)[0] == 1` (and `StartupSummary` reflects the active `host`, `port`, `topology`, `workers`, and `route_count`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/cli/workers.py src/py/vertebra/cli/banner/renderer.py src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/cli/test_cli_commands.py`
- `uv run --no-sync mypy src/py/vertebra/cli/workers.py src/py/vertebra/cli/banner/renderer.py`
- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/cli/test_queues_cli.py -q --tb=short`

## Acceptance Criteria

- `execute_worker_cli` returns `78` (`EXIT_STARTUP_FAILURE`) with concise root-cause logging when app import or worker startup fails.
- `inspect_app_summary` accurately includes handler-only routes such as the dev welcome route.
- Targeted unit tests, Ruff, and Mypy pass.

## Notes & Discoveries

- Remember `logging-limitations.md` lines 67 and 74 noted both `inspect_app_summary` excluding the dev welcome route and `execute_worker_cli` lacking parent lifespan import handling.
- Extracted `_run_with_worker_lifespan` in `src/py/vertebra/cli/workers.py` to share lifespan entry and `(WorkerStartupError, ImproperConfigurationError)` root-cause logging across oneshot and serve paths while preserving post-lifespan exception propagation.
- Whole-repo `make lint-py` failed only on an unrelated pre-existing formatting diff in `src/py/tests/unit/db/adapters/postgres/test_cancel.py`; `make lint` was not run to avoid mutating concurrent Rust/TS files outside owned scope.
- `test_run_with_workers.py` passed (`48 passed`) on re-run after one transient port-bind collision (`Errno 98` on `127.0.0.1:39795`) in `test_vtb_run_worker_only_omits_loop_telemetry_when_disabled[false]`.
