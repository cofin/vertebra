---
type: Task
id: "ch01:t06"
chapter_id: ch01-cli-and-logging
title: "Surface parent CLI import errors and standardize exit codes (#440)"
description: "Propagate target app import and factory errors out of enter_app_server_lifespan, convert --config failures to CLIError(EXIT_CONFIG_ERROR), and keep run/dev exit codes consistent."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t02"
read_set:
  - "src/py/vertebra/cli/plugin_registry.py:433-479"
  - "src/py/vertebra/cli/plugin_registry.py:636-658"
  - "src/py/vertebra/cli/run.py:193-202"
  - "src/py/vertebra/cli/run.py:303-319"
  - "src/py/vertebra/cli/run.py:367-434"
  - "src/py/vertebra/cli/run.py:620-648"
  - "src/py/vertebra/cli/dev.py:65-80"
  - "src/py/vertebra/cli/dev.py:134-207"
  - "src/py/tests/unit/cli/test_cli.py:63-220"
  - "src/py/tests/unit/cli/test_cli.py:527-572"
  - "src/py/tests/unit/cli/test_cli_dev.py:64-175"
  - "src/py/tests/unit/cli/test_run_with_workers.py:45-106"
  - "src/py/tests/unit/cli/test_run_with_workers.py:154-168"
  - "src/py/tests/unit/cli/test_run_with_workers.py:485-506"
  - "src/py/tests/unit/cli/test_cli_commands.py:165-227"
  - "src/py/tests/unit/cli/test_cli_commands.py:1497-1522"
files:
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/dev.py
tests:
  - src/py/tests/unit/cli/test_cli.py
  - src/py/tests/unit/cli/test_cli_dev.py
  - src/py/tests/unit/cli/test_run_with_workers.py
  - src/py/tests/unit/cli/test_cli_commands.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: cli-plugin-registry
    resource: "repo:src/py/vertebra/cli/plugin_registry.py::enter_app_server_lifespan"
    title: "Parent-process lifespan and app import resolution"
  - id: cli-run
    resource: "repo:src/py/vertebra/cli/run.py::run"
    title: "vtb run startup, config loading, and error exit handling"
  - id: cli-dev
    resource: "repo:src/py/vertebra/cli/dev.py::dev"
    title: "vtb dev startup and error exit handling"
tags:
  - cli
  - diagnostics
  - exit-codes
  - issue-440
completed_at: 2026-12-16T01:29:21Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve part 1 of GitHub issue `#440` so target application import and factory failures surface concise root-cause diagnostics with `EXIT_STARTUP_FAILURE` (`78`) in `vtb run` and `vtb dev`, `--config` parsing errors map cleanly to `EXIT_CONFIG_ERROR` (`2`), and `--worker-only` renders a populated `StartupSummary`.

Scope boundaries:
- Do not modify `src/py/vertebra/cli/workers.py` or `src/py/vertebra/cli/banner/renderer.py` (handled in `ch01:t07`).
- Preserve existing behavior where errors raised AFTER `lifespan_entered = True` (for example supervisor crashes or teardown errors) are not mislabeled as `"Application startup failed"`.

## Bounded Read Manifest

- `src/py/vertebra/cli/plugin_registry.py:433-479,636-658` — `enter_app_server_lifespan`, `_require_context_env`[^cli-plugin-registry]
- `src/py/vertebra/cli/run.py:193-202,303-319,367-434,620-648` — logging option setup, `--worker-only` banner call, `--config` loading, lifespan failure handler, and `_execute_stdio_mode`[^cli-run]
- `src/py/vertebra/cli/dev.py:65-80,134-207` — logging option setup, `enter_app_server_lifespan`, and failure exit handler[^cli-dev]
- `src/py/tests/unit/cli/test_cli.py:63-220,527-572` — topology/logging/startup failure tests
- `src/py/tests/unit/cli/test_cli_dev.py:64-175` — `dev_launch` fixture and tests
- `src/py/tests/unit/cli/test_run_with_workers.py:45-106,154-168,485-506` — `sample_app:app` and `demo:app` CLI launch tests
- `src/py/tests/unit/cli/test_cli_commands.py:165-227,1497-1522` — `vtb run demo:app` env, JIT, and shutdown-timeout tests

## Symbol & Signature Contracts

1. **`enter_app_server_lifespan` (`src/py/vertebra/cli/plugin_registry.py`)**:
   - Remove the blanket `with contextlib.suppress(Exception):` around `resolve_app(app_or_path)` so `ModuleNotFoundError`, `ImportError`, `AttributeError`, `SyntaxError`, `ValueError`, and app-factory exceptions propagate with root cause intact.
   - Add explicit helper or clean error formatting in `VertebraExtensionGroup.get_command` and `_require_context_env` so subcommand import errors report concise `CLIError(f"Failed to load application {target!r}: {exc}", exit_code=EXIT_CONFIG_ERROR)`.
2. **`run` and `dev` error & summary handling (`src/py/vertebra/cli/run.py`, `src/py/vertebra/cli/dev.py`)**:
   - In `src/py/vertebra/cli/run.py:193-201` and `src/py/vertebra/cli/dev.py:65-79`, wrap `resolve_logging_options(...)` and `configure_logging(...)` in `try/except ValueError as exc: raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc` so invalid `VERTEBRA_LOG_LEVEL`, `VERTEBRA_LOG_FORMAT`, or traceback env values exit with `EXIT_CONFIG_ERROR` (`2`) instead of an unhandled traceback.
   - In `run.py`, wrap `load_config(Path(config_path))` in `try/except (FileNotFoundError, OSError, ValueError, tomllib.TOMLDecodeError, msgspec.DecodeError) as exc` -> `raise CLIError(f"Invalid config file {config_path!r}: {exc}", exit_code=EXIT_CONFIG_ERROR) from exc`.
   - In `_execute_stdio_mode` (`src/py/vertebra/cli/run.py:629-639`), track `lifespan_entered = False` around `with enter_app_server_lifespan(app_path, ...):`, set `lifespan_entered = True` upon entering the `with` body, and catch `Exception as exc` when `not lifespan_entered` (excluding `CLIError`) to log a concise root-cause error and raise `CLIError(f"Failed to load application {app_path!r}: {exc}", exit_code=EXIT_STARTUP_FAILURE) from exc` so `vtb run broken:app --stdio` exits `78` instead of crashing with an unhandled import traceback.
   - In `run.py` `--worker-only` branch (lines 308-310), construct and pass a `StartupSummary`:
     ```python
     worker_summary = StartupSummary(
         app_path=resolved_app,
         url=f"http://{probe_host}:{probe_port}",
         mode="worker",
         topology="worker",
         workers=1,
         threads=1,
         interface="worker",
         loop="auto",
     )
     render_banner(mode="worker", host=probe_host, port=probe_port, workers=1, summary=worker_summary, log_level=effective_log_level)
     ```
   - In `run.py` and `dev.py`, when `enter_app_server_lifespan` raises an import, attribute, or factory error before `lifespan_entered = True`, log a concise single-traceback `"Application startup failed: %s"` error and exit with `EXIT_STARTUP_FAILURE` (`78`).
   - In `run.py` / `dev.py` `finally` or `except SystemExit` blocks, ensure `sys.exit(exit_code)` propagates non-zero exit codes consistently.
3. **Update existing mocked-supervisor test fixtures (`test_cli.py`, `test_cli_dev.py`, `test_run_with_workers.py`, `test_cli_commands.py`)**:
   - Provide a real minimal `sample_app` module (via `monkeypatch.setitem(sys.modules, "sample_app", ...)` with `app = Vertebra()`) inside the mocked-supervisor test fixtures (`launch` in `test_cli.py`, `test_run_sets_topology_env`, `test_dev_sets_vertebra_dev_env`, `dev_launch` in `test_cli_dev.py`, and the 3 `sample_app:app` tests in `test_run_with_workers.py`).
   - Provide a real minimal `demo` module (via `monkeypatch.setitem(sys.modules, "demo", ...)` with `app = Vertebra()`) for the 7 `vtb run demo:app` calls that reach `enter_app_server_lifespan`: `test_pyproject_tool_vertebra_workers_config_resolution` (`src/py/tests/unit/cli/test_run_with_workers.py:163`), `test_vtb_run_preserves_env_workers_topology_and_threads` (`src/py/tests/unit/cli/test_cli_commands.py:184,191`), `test_vtb_run_jit_flag_sets_python_jit_on_gil_and_skips_freethreaded` (`src/py/tests/unit/cli/test_cli_commands.py:214,218,224`), and `test_vtb_run_and_litestar_run_shutdown_timeout_resolution_and_errors` (`src/py/tests/unit/cli/test_cli_commands.py:1511`). This ensures valid mocked-supervisor tests have an importable target while missing/broken app imports fail `78` as designed.

## Edge Cases & Error Semantics

- **Import error vs factory error vs lifespan error**: All three occur before `lifespan_entered = True` and exit `78` (`EXIT_STARTUP_FAILURE`) with one concise root-cause message; errors in `run_supervisor` or post-lifespan teardown do NOT exit `78`.
- **`--config` invalid TOML/JSON**: Exits with `EXIT_CONFIG_ERROR` (`2`) and a `CLIError` message rather than an uncaught traceback.
- **`vtb info` / `vtb routes` / `vtb schema` with broken app**: Continues exiting with `EXIT_CONFIG_ERROR` (`2`) and concise root-cause message via `_require_context_env`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/cli/test_cli.py`**:
  - Parametrize over `("run", "dev")` and failure modes (`missing-module`, `missing-attr`, `factory-raises`, `bad-syntax`) verifying `exit_code == 78`, banner omitted, `run_supervisor` not called, and concise root-cause message logged once.
  - Verify `vtb run broken:app --stdio` exits `78` (`EXIT_STARTUP_FAILURE`) with a concise error message instead of an unhandled import traceback.
  - Verify invalid `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` env vars in `vtb run` exit `2` (`EXIT_CONFIG_ERROR`) with a `CLIError` message.
  - Verify `vtb run --config` with invalid TOML/JSON exits `2` (`EXIT_CONFIG_ERROR`).
  - Verify `vtb run --worker-only` passes a populated `StartupSummary` (`mode="worker"`, `url=f"http://{host}:{port}"`) to `render_banner`.
- **`src/py/tests/unit/cli/test_cli_dev.py`**:
  - Register `sample_app` in `dev_launch`, add test verifying failed app import in `vtb dev` exits `78` with root-cause message, and add negative test verifying invalid `VERTEBRA_LOG_LEVEL` / `VERTEBRA_LOG_FORMAT` env vars in `vtb dev` exit `2` (`EXIT_CONFIG_ERROR`).
- **`src/py/tests/unit/cli/test_run_with_workers.py`**:
  - Register stub `sample_app` in the 3 mocked-supervisor tests using `sample_app:app` and stub `demo` in `test_pyproject_tool_vertebra_workers_config_resolution` (line 163).
- **`src/py/tests/unit/cli/test_cli_commands.py`**:
  - Register stub `demo` (`demo:app`) in `test_vtb_run_preserves_env_workers_topology_and_threads` (lines 184, 191), `test_vtb_run_jit_flag_sets_python_jit_on_gil_and_skips_freethreaded` (lines 214, 218, 224), and `test_vtb_run_and_litestar_run_shutdown_timeout_resolution_and_errors` (line 1511).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/cli/plugin_registry.py src/py/vertebra/cli/run.py src/py/vertebra/cli/dev.py src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/cli/test_run_with_workers.py src/py/tests/unit/cli/test_cli_commands.py`
- `uv run --no-sync mypy src/py/vertebra/cli/plugin_registry.py src/py/vertebra/cli/run.py src/py/vertebra/cli/dev.py`
- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/cli/test_run_with_workers.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/cli/test_plugin_registry.py -q --tb=short`

## Acceptance Criteria

- Failed app imports (`ModuleNotFoundError`, `AttributeError`, failing factory) exit `78` in `vtb run`, `vtb run --stdio`, and `vtb dev` with a concise single-traceback diagnostic.
- Invalid logging env/pyproject options (`VERTEBRA_LOG_LEVEL`, `VERTEBRA_LOG_FORMAT`) and invalid `--config` files exit `2` (`EXIT_CONFIG_ERROR`) with `CLIError`.
- `--worker-only` renders a populated `StartupSummary`.
- All existing and new CLI tests pass.

## Notes & Discoveries

- Inspection of `test_cli.py`, `test_cli_dev.py`, `test_run_with_workers.py`, and `test_cli_commands.py` revealed they previously relied on `enter_app_server_lifespan` silently swallowing `ModuleNotFoundError` for `"sample_app:app"` and `"demo:app"`. Registering stub `sample_app` and `demo` modules in those fixtures resolves that dependency cleanly, and `ch01:t07` depends on `ch01:t06` so `test_cli_commands.py` remains single-writer.
- `test_run_with_workers.py` tests with `--with-workers` / `enabled_in_run = true` now resolve `sample_app`/`demo` and enter `preflight_colocated_workers`, so their stub modules provide an in-memory `QueueService` DI provider.
- `enter_app_server_lifespan` ensures `Path.cwd().resolve()` is in `sys.path` before calling `resolve_app` so local `module:attr` imports work consistently with `VertebraEnv.from_env` and `workers.py`.
- `--config` uses `click.Path(exists=True)`, so nonexistent config paths exit `2` in Click option validation before `load_config`; malformed TOML/JSON and unsupported suffixes raise `CLIError(..., exit_code=EXIT_CONFIG_ERROR)` from the `load_config` handler.
- During verification, `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` (260 passed) all passed on all `ch01:t06` files; `make lint-py` flagged `src/py/tests/unit/cli/test_cli_logging.py` formatting (owned by `ch01:t05`, left untouched).
