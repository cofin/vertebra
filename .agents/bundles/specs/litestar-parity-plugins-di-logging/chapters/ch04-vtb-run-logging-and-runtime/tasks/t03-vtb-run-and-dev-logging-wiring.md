---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t03"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Wire CLI logging flags, pyproject overrides, and startup summary in vtb run and vtb dev"
description: "Add --log-format, --access-log/--no-access-log, and --access-log-format options to vtb run and vtb dev, merge [tool.vertebra.logging] overrides, pass StartupSummary to render_banner, and format parent lifespan startup failures once."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-vtb-run-logging-and-runtime:t01"
  - "ch04-vtb-run-logging-and-runtime:t02"
read_set:
  - "src/py/vertebra/cli/errors.py:10-30"
  - "src/py/vertebra/cli/plugin_registry.py:354-395"
  - "src/py/vertebra/cli/run.py:40-288"
  - "src/py/vertebra/cli/dev.py:30-169"
  - "src/py/tests/unit/cli/test_cli.py:37-125"
  - "src/py/tests/unit/cli/test_cli_dev.py:1-50"
files:
  - src/py/vertebra/cli/errors.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/dev.py
tests:
  - src/py/tests/unit/cli/test_cli.py
  - src/py/tests/unit/cli/test_cli_dev.py
estimated_loc: 210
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
  - id: vtb-cli-run
    resource: src/py/vertebra/cli/run.py::run
    title: "vtb run Click command"
  - id: vtb-cli-dev
    resource: src/py/vertebra/cli/dev.py::dev
    title: "vtb dev Click command"
tags:
  - cli
  - logging
  - run
  - dev
---

# Wire CLI Logging Flags, `pyproject.toml` Overrides, and Startup Summary in `vtb run` and `vtb dev`

## Objective & Scope Boundary

Expose `--log-format`, `--access-log`/`--no-access-log`, and `--access-log-format` on `vtb run` and `vtb dev`, resolve precedence across CLI flags, `[tool.vertebra.logging]`, and defaults, pass `StartupSummary` to `render_banner`, and emit single-pass plain Python diagnostics if parent server lifespan fails.[^vtb-cli-run][^vtb-cli-dev]

Out of scope: Worker subprocess logging (`t04`) and Rust server option parsing (`t05`, `t06`).

## Bounded Read Manifest

- `src/py/vertebra/cli/errors.py:10-30`
- `src/py/vertebra/cli/plugin_registry.py:354-395`
- `src/py/vertebra/cli/run.py:40-288`
- `src/py/vertebra/cli/dev.py:30-169`
- `src/py/tests/unit/cli/test_cli.py:37-125`
- `src/py/tests/unit/cli/test_cli_dev.py:1-50`

## Contracts & Edge Cases

- `src/py/vertebra/cli/errors.py`:
  - Define `EXIT_STARTUP_FAILURE = 78` alongside `EXIT_CONFIG_ERROR` and export it in `__all__`. Import it in `run.py` and `dev.py` without touching `supervisor/_worker.py`.
- `src/py/vertebra/cli/plugin_registry.py`:
  - Add optional keyword-only `on_app_resolved: Callable[[Any], None] | None = None` to `enter_app_server_lifespan`.
  - Invoke `on_app_resolved(resolved_app)` once `resolved_app` is resolved and `_enter_framework_lifespans` succeeds, immediately before yielding `offload_json`.
- Click options and env precedence on `vtb run` (`run.py`) and `vtb dev` (`dev.py`):
  - `--log-level` (default `None`), resolved as: CLI flag -> `pyproject_logging.get("level")` -> `os.environ.get("VERTEBRA_LOG_LEVEL")` -> `"info"`.
  - `--log-format` (`click.Choice(["auto", "plain", "json", "rich"], case_sensitive=False)`, default `None`), resolved as: CLI flag -> `pyproject_logging.get("log_format")` -> `os.environ.get("VERTEBRA_LOG_FORMAT")` -> `"auto"`.
  - `--access-log / --no-access-log` (`default=None`), resolved as: CLI flag -> `pyproject_logging["access_log_enabled"]` when explicitly present -> `None` (so inherited `VERTEBRA_ACCESS_LOG` or Rust TTY defaults apply).
  - `--access-log-format` (`default=None`), resolved as: CLI flag -> `pyproject_logging.get("access_log_format")` -> `None`.
- Interactive TUI access-log default in `dev.py`:
  - Compute `use_tui = sys.stderr.isatty() and not no_tui` before constructing `ServerLaunchEnv`.
  - When `use_tui` is `True` and `effective_access_log is None` and `not os.environ.get("VERTEBRA_ACCESS_LOG")`: set `effective_access_log = True`.
  - When `use_tui` is `True` and `effective_access_log is True` and `effective_access_log_format is None` and `not os.environ.get("VERTEBRA_ACCESS_LOG_FORMAT")` and `effective_log_format != "json"`: default `effective_access_log_format = "tty"` so `t05` selects `AccessLogFormat::Tty { color: false }` over the TUI `stderr` pipe.
- Parent logging setup and worker-only banner suppression:
  - Call `configure_logging(level=effective_log_level, mode="prod", log_format=effective_log_format)` in `run.py`.
  - Call `configure_logging(level=effective_log_level, mode="dev", log_format=effective_log_format, rich_tracebacks=verbose, tracebacks_show_locals=verbose)` in `dev.py` so `--verbose` keeps local-variable tracebacks.
  - On `run.py:202` (`--worker-only` path): pass `log_level=effective_log_level` to `render_banner(mode="worker", host=host, port=port, workers=1, log_level=effective_log_level)`.
- `ServerLaunchEnv` wiring:
  - Pass `log_level=effective_log_level`, `log_format=effective_log_format`, `access_log=effective_access_log`, and `access_log_format=effective_access_log_format` to `ServerLaunchEnv`.
- Post-lifespan `StartupSummary` banner and single-pass startup errors:
  - Wrap `with enter_app_server_lifespan(..., on_app_resolved=resolved_holder.append) as offload_json:` in `try ... except Exception as exc:` (excluding `CLIError` and `SystemExit`).
  - Inside the `with` block after lifespan succeeds and before `run_supervisor`: when `not no_banner`, inspect `resolved_holder[0]` via `inspect_app_summary(resolved_app)` when log level allows banner output. Build `StartupSummary` (using `https` for TLS and bracketed IPv6 hosts) and call `render_banner(..., summary=summary, log_level=effective_log_level)`.
  - On parent lifespan failure: skip banner output, log `logger.error("Application startup failed: %s", exc, exc_info=True)` once, and call `sys.exit(EXIT_STARTUP_FAILURE)`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `vtb run --help` and `vtb dev --help` | Invoke `--help` | Lists `--log-format`, `--access-log`, `--no-access-log`, and `--access-log-format` |
| CLI flag overrides `[tool.vertebra.logging]` | `pyproject.toml` sets `level = "warning"`, `format = "json"`, `access_log_enabled = false`; CLI passes `--log-level debug --log-format plain --access-log` | Launch env has `VERTEBRA_LOG_LEVEL=debug`, `VERTEBRA_LOG_FORMAT=plain`, `VERTEBRA_ACCESS_LOG=1` |
| `[tool.vertebra.logging]` applies over inherited env | Inherited `VERTEBRA_LOG_LEVEL=error`, `pyproject.toml` sets `level = "debug"`, `format = "json"`, `access_log_enabled = false`, `access_log_format = "json"` | Launch env receives `VERTEBRA_LOG_LEVEL=debug`, `VERTEBRA_LOG_FORMAT=json`, `VERTEBRA_ACCESS_LOG=0`, `VERTEBRA_ACCESS_LOG_FORMAT=json` |
| Inherited `VERTEBRA_LOG_*` env preserved | Inherited `VERTEBRA_LOG_LEVEL=debug`, `VERTEBRA_LOG_FORMAT=json`; no CLI flags or `[tool.vertebra.logging]` | Launch env keeps `VERTEBRA_LOG_LEVEL=debug` and `VERTEBRA_LOG_FORMAT=json` |
| `vtb dev` with `use_tui=True` | TTY `stderr` (`no_tui=False`): default vs `--no-access-log` | Default sets `VERTEBRA_ACCESS_LOG=1` and `VERTEBRA_ACCESS_LOG_FORMAT=tty`; `--no-access-log` sets `VERTEBRA_ACCESS_LOG=0` |
| `vtb dev --verbose` | Invoke `vtb dev --verbose` | `configure_logging` receives `rich_tracebacks=True` and `tracebacks_show_locals=True` |
| `--no-access-log` on `vtb run` and `vtb dev` | Invoke with `--no-access-log` | Launch env sets `VERTEBRA_ACCESS_LOG=0` |
| Banner skipped at `--log-level warning` | Invoke `vtb run` (and `--worker-only`) with `--log-level warning` | `render_banner` receives `log_level="warning"` and prints nothing |
| Real `Vertebra` parent lifespan exception | Temp module defining `Vertebra` app whose `on_startup` / `lifespan` raises `RuntimeError("db unreachable")` (no `enter_app_server_lifespan` monkeypatch) | Skips banner, logs `"Application startup failed: db unreachable"` once with `exc_info`, and exits with code `78` |

## Verification

- Initial: Add option, env-precedence, TUI access-log, `--verbose`, worker-only banner, and real lifespan-error tests to `src/py/tests/unit/cli/test_cli.py` and `src/py/tests/unit/cli/test_cli_dev.py`; run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py -q` and confirm failure before edits.
- Final: Run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py -q` and `uv run --no-sync ruff check src/py/vertebra/cli/errors.py src/py/vertebra/cli/plugin_registry.py src/py/vertebra/cli/run.py src/py/vertebra/cli/dev.py src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R3 (`REQ-10`).
- [ ] `vtb run` and `vtb dev` wire `--log-format`, `--access-log/--no-access-log`, `--access-log-format`, and `[tool.vertebra.logging]` cleanly into `ServerLaunchEnv`.
- [ ] Startup banner renders `StartupSummary` metadata and parent lifespan errors emit one traceback and exit `78`.

[^vtb-cli-run]: `src/py/vertebra/cli/run.py::run`
[^vtb-cli-dev]: `src/py/vertebra/cli/dev.py::dev`


## Notes & Discoveries

- Red run: 34 of the new tests failed before the production edits (missing options, missing `VERTEBRA_ACCESS_LOG` wiring, exit code `1` instead of `78`).
- Green run: `test_cli.py` and `test_cli_dev.py` give 73 passed. Ruff check, Ruff format check, Mypy, and Pyright pass on the four owned files and both test files.
- `uv run` could not lock its read-only cache, so pytest, Ruff, Mypy, and Pyright ran from `.venv/bin`. `make lint` was not run, because it auto-fixes files across the repository that other workers are editing.
- A wider run over `src/py/tests/unit/cli` gives 378 passed, 5 failed. The 5 failures are the pooled-transport tests in `test_mcp_cli.py` that `t02` also reported. Their cause was not investigated. `test_runtime_tuning.py` and `test_lazy_mounts.py` pass.
- Deviation: the startup failure handler covers only exceptions raised while entering the lifespan. The worksheet wraps the whole `with` block, which would also relabel supervisor, frontend, and teardown errors as startup failures. A `lifespan_entered` flag re-raises those unchanged, and a test covers it.
- Deviation: the real-app failure test raises from a plugin `server_lifespan`. `Vertebra.lifespan()` does not run `on_startup` hooks in the parent, so the `on_startup` variant in the test matrix cannot reach exit `78` from `run.py` or `dev.py`.
- Deviation: the app is inspected for the summary at every log level. The quiet-level set is private to `banner/renderer.py`, and the inspection is two attribute reads.
- `resolve_logging_options` and `build_startup_summary` live in `run.py` and are imported by `dev.py`, so both commands share one precedence rule and one summary builder.
- The banner in `vtb run` and `vtb dev` now renders after the lifespan is entered instead of before it.
- Caveats are recorded in `.agents/bundles/knowledge/domains/telemetry/limitations.md`.
