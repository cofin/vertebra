---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t04"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Bootstrap Python worker logging and deduplicate startup failure diagnostics"
description: "Configure Python logging in supervisor/_worker.py without clobbering user root handlers and emit a single plain root-cause traceback on import or lifespan startup failure."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch04-vtb-run-logging-and-runtime:t01"
  - "ch04-vtb-run-logging-and-runtime:t03"
read_set:
  - "src/py/vertebra/supervisor/_worker.py:25-115"
  - "src/py/vertebra/server/worker.py:340-360"
  - "src/py/vertebra/server/worker.py:525-598"
  - "src/py/tests/unit/cli/test_cli_commands.py:490-520"
files:
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/cli/test_cli_commands.py
estimated_loc: 110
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
commit: 448f508d
sources:
  - id: vtb-sup-worker
    resource: src/py/vertebra/supervisor/_worker.py::main
    title: "SHM/inprocess Python worker subprocess entrypoint"
  - id: vtb-server-worker
    resource: src/py/vertebra/server/worker.py::Worker
    title: "Worker mount import and lifespan startup error handling"
tags:
  - worker
  - supervisor
  - logging
---

# Bootstrap Python Worker Logging and Deduplicate Startup Failure Diagnostics

## Objective & Scope Boundary

Initialize Python logging in SHM/inprocess worker subprocesses (`src/py/vertebra/supervisor/_worker.py`) without overriding user-configured root handlers, and eliminate duplicate tracebacks when mount import, RSGI init, or ASGI lifespan raises `WorkerStartupError`.[^vtb-sup-worker][^vtb-server-worker]

Out of scope: Embedded Rust worker bootstrap and Rust exit-code-78 wrapper handling (handled by `t06`); request hot-path catch blocks in `worker.py` (handled by `ch03`).

## Bounded Read Manifest

- `src/py/vertebra/supervisor/_worker.py:25-115`
- `src/py/vertebra/server/worker.py:340-360`
- `src/py/vertebra/server/worker.py:525-598`
- `src/py/tests/unit/cli/test_cli_commands.py:490-520`

## Contracts & Edge Cases

- `src/py/vertebra/server/worker.py`:
  - Remove all three pre-raise `logger.exception(...)` calls immediately preceding `WorkerStartupError`:
    - line 349 (`raise WorkerStartupError(prefix, "rsgi_init") from exc`),
    - line 532 (`raise WorkerStartupError(prefix, "import") from exc`), and
    - line 591 (`raise WorkerStartupError(_prefix, "lifespan") from exc`).
  - Keep `WorkerStartupError(prefix, phase)` chaining the underlying exception via `from exc` so the single boundary logger in `supervisor/_worker.py` or embedded `main.rs` logs the root cause once.
- `src/py/vertebra/supervisor/_worker.py`:
  - Import `EXIT_STARTUP_FAILURE` from `vertebra.cli.errors` (keeping it re-exported in `__all__`) instead of duplicating `EXIT_STARTUP_FAILURE = 78`.
- `src/py/vertebra/supervisor/_worker.py::main`:
  - Set `os.environ.setdefault("VERTEBRA_SERVER_ACTIVE", "1")` and snapshot `before_extensions`.
  - Import the application and resolve worker targets inside a `try ... except Exception as exc:` block BEFORE calling `configure_logging_from_env(preserve_user_handlers=True)`:
    - Why: if the user's module executes `logging.basicConfig(...)`, attaches root handlers, or configures `structlog` at import time, running `import_app` first guarantees user handlers win and `preserve_user_handlers=True` keeps them untouched.
    - If `import_app` or `resolve_worker_targets` raises: call `configure_logging_from_env(preserve_user_handlers=True)`, log `logger.error("Worker startup failed during import of %r: %s", app_path, exc, exc_info=(type(exc), exc, exc.__traceback__))` once, and call `sys.exit(EXIT_STARTUP_FAILURE)`.
  - After `import_app` succeeds: call `configure_logging_from_env(preserve_user_handlers=True)` and emit `logger.info("starting, app=%r, mode=%s", app_path, transport_mode)`.
  - Around `run_worker(...)`: catch `WorkerStartupError as exc`:
    - Unwrap root cause `cause = exc.__cause__ if exc.__cause__ is not None else exc`.
    - Emit one log record: `logger.error("Worker startup failed (%s for %r): %s", exc.phase, exc.prefix, cause, exc_info=(type(cause), cause, cause.__traceback__))`.
    - Call `sys.exit(EXIT_STARTUP_FAILURE)`.
- Note: `ch01` has already renamed `App` to `Vertebra` in `_worker.py`; keep all `Vertebra` references intact.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Worker startup with default logging | `VERTEBRA_LOG_LEVEL=info`, app installs no root handlers | `configure_logging_from_env` installs handler and `"starting, app="` INFO record is emitted |
| Worker startup preserves user root handler | App import attaches a custom `StreamHandler` at `ERROR` on root logger | Custom handler remains sole handler on root logger; level is not clobbered |
| Worker `import_app` raises `ImportError` | `import_app` raises `ModuleNotFoundError("no_such_mod")` | Emits exactly one ERROR log record with `exc_info` and exits with code `78` |
| Worker `run_worker` raises `WorkerStartupError` with `__cause__` | `WorkerStartupError("/api", "lifespan")` chained from `RuntimeError("db down")` | Emits exactly one ERROR log record whose message contains `"Worker startup failed"` and `"db down"`, with `exc_info` pointing to `RuntimeError`, and exits with code `78` |
| `Worker.run` mount lifespan failure | Lifespan raises `RuntimeError("boom")` | Raises `WorkerStartupError` with `__cause__` set and emits zero pre-raise duplicate error records inside `worker.py` |
| `_instantiate_mount_runners` RSGI `__rsgi_init__` failure | RSGI mount `__rsgi_init__` raises `RuntimeError("rsgi init boom")` | Raises `WorkerStartupError(prefix, "rsgi_init")` with `__cause__` set and emits zero pre-raise error records inside `worker.py` |

## Verification

- Initial: Add worker logging bootstrap, user-handler preservation, import failure, and single-pass `WorkerStartupError` assertions to `src/py/tests/unit/cli/test_cli_commands.py`; run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_commands.py -k "supervisor_worker" -q` and confirm failure before edits.
- Final: Run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_runner.py -k "worker or startup or lifespan or mount" -q` and `uv run --no-sync ruff check src/py/vertebra/supervisor/_worker.py src/py/vertebra/server/worker.py src/py/tests/unit/cli/test_cli_commands.py` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R4 (`REQ-10`).
- [ ] SHM/inprocess workers initialize Python logging from `VERTEBRA_LOG_*` env vars while preserving any user-configured root handlers.
- [ ] Import and lifespan startup failures emit one root-cause traceback and exit with code `78`.

[^vtb-sup-worker]: `src/py/vertebra/supervisor/_worker.py::main`
[^vtb-server-worker]: `src/py/vertebra/server/worker.py::Worker`

## Notes & Discoveries

- Red run: all 9 new `supervisor_worker` cases failed before the production edits.
- Green run: the worksheet's final pytest command gives 70 passed. Ruff check, Ruff format check, Mypy, and Pyright pass on both owned files and the test file.
- `uv run` could not lock its read-only cache, so pytest, Ruff, Mypy, and Pyright ran from `.venv/bin`. `make lint` was not run, because it auto-fixes files across the repository that other workers are editing.
- The worksheet's line numbers for `server/worker.py` (349, 532, 591) had drifted; the three `logger.exception` calls were at 356, 560, and 619 and were matched by text.
- Pytest attaches its capture handlers to the root logger for the call phase, after fixture setup. The tests therefore empty the root logger inside the test body with `_isolated_worker_logging()`; a fixture cannot do it.
- The `Worker.run` no-duplicate-log test also covers the lazy mount `import` phase, which the test matrix does not list. The RSGI case goes through `Worker.run` instead of calling `_instantiate_mount_runners` directly.
- `raw_native` and `interface` are read before the import so `import_app` and `resolve_worker_targets` share one `try` block.
- Caveats are recorded in `knowledge/domains/server/limitations.md` under "Python worker logging bootstrap".
