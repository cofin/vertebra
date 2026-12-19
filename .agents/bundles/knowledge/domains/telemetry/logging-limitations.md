---
type: Gotcha
title: Logging Formatter and Telemetry Handler Limitations
description: Open caveats in CLI logging formatters, root logger setup, logging option resolution, launch environment export, the startup banner, and telemetry LogHandler payloads.
status: stable
tags:
- telemetry
- logging
- cli
- limitations
generated:
  by: flow/0.39.0
  at: "2026-12-11T18:54:15Z"
verified:
- by: agent:executor
  at: "2026-12-19T18:35:00Z"
  commit: 48cc1425
- by: agent:bb-executor
  at: "2026-12-17T01:45:00Z"
  commit: 5adf4c459
- by: agent:flow-learn
  at: "2026-12-11T18:54:15Z"
  commit: 7f7970d5b
sources:
- id: vtb-cli-logging
  resource: repo:src/py/vertebra/telemetry/logging_setup.py::configure_logging
  title: Zero-dependency logging formatters (auto, plain, json, pretty) and root logger setup
- id: vtb-telemetry-logger
  resource: repo:src/py/vertebra/telemetry/logger.py::LogHandler
  title: Telemetry LogHandler and LoggingConfig
- id: vtb-cli-logging-tests
  resource: repo:src/py/tests/unit/cli/test_cli_logging.py
  title: CLI logging formatter and configuration tests
- id: vtb-cli-launch
  resource: repo:src/py/vertebra/cli/launch.py::ServerLaunchEnv
  title: Launch environment export and pyproject logging overrides
- id: vtb-cli-run
  resource: repo:src/py/vertebra/cli/run.py::resolve_logging_options
  title: vtb run logging resolution, startup summary, and startup failure handling
- id: vtb-cli-dev
  resource: repo:src/py/vertebra/cli/dev.py::dev
  title: vtb dev logging, TTY access-log defaults, and startup failure handling
- id: vtb-cli-banner
  resource: repo:src/py/vertebra/cli/banner/renderer.py::render_banner
  title: Startup banner and summary rendering
- id: vtb-cli-plugin-registry
  resource: repo:src/py/vertebra/supervisor/integration.py::enter_app_server_lifespan
  title: Parent-process server lifespan entry in vertebra.supervisor.integration
- id: vtb-framework-app
  resource: repo:src/py/vertebra/framework/app/core.py::Vertebra
  title: Vertebra lifespan, routes, and dev welcome route
- id: vtb-cli-workers
  resource: repo:src/py/vertebra/cli/workers.py::execute_worker_cli
  title: Worker-only CLI execution
---

# Logging Formatter and Telemetry Handler Limitations

<!-- truth: start -->
- `StructuredFormatter` and `DevFormatter` cache the formatted traceback on `record.exc_text`, as the standard library formatter does, so a later handler on the same record reuses that text; both `extract_extra_fields` and `LogHandler._extract_extra_fields` skip `None` values, underscore-prefixed keys, and formatter-reserved keys.[^vtb-cli-logging][^vtb-telemetry-logger]
- `LoggingConfig` accepts `VALID_LOG_FORMATS = {"auto", "plain", "json", "pretty"}` and defaults `json_format` to `True` and `log_format` to `"auto"` when neither key is given, so `resolved_log_format()` selects `"json"` unless `format` is `"plain"` or `"pretty"` or `json_format` is `False`; `LogHandler` normalizes `"plain"`, `"text"`, and `"pretty"` to `"plain"` rather than emitting ANSI escapes off-GIL, and `configure_logging_from_env` reads `VERTEBRA_TRACEBACKS_SHOW_LOCALS` (default `False`).[^vtb-cli-logging][^vtb-telemetry-logger]
- `ServerLaunchEnv.log_level` and `log_format` default to `None`; `to_environ` keeps an inherited `VERTEBRA_LOG_LEVEL` or `VERTEBRA_LOG_FORMAT`, falls back to `info` or `auto`, and lowercases and trims both values.[^vtb-cli-launch]
- `ServerLaunchEnv.to_environ` never removes an inherited `VERTEBRA_ACCESS_LOG` or `VERTEBRA_ACCESS_LOG_FORMAT`; `access_log=None` and a blank `access_log_format` leave inherited values in place.[^vtb-cli-launch]
- `load_logging_pyproject_config` reads only `<project_dir>/pyproject.toml` and does not search parent directories.[^vtb-cli-launch]
- `render_banner` treats `warning`, `warn`, `error`, and `critical` as quiet levels; it takes `log_level` explicitly and does not read `VERTEBRA_LOG_LEVEL`.[^vtb-cli-banner]
- `render_startup_summary` writes one ` | `-separated plain line via `target.raw(...)` when the console is not a TTY and has no log-level check of its own; only `render_banner` suppresses output.[^vtb-cli-banner]
- `inspect_app_summary` computes `max(len(routes), len(_handlers))` across sized attributes and returns `None` or `()` for foreign apps whose `routes` and `_handlers` are not `Sized` or whose `plugins` is not iterable.[^vtb-cli-banner][^vtb-framework-app]
- `vtb run` and `vtb dev` resolve logging options in `resolve_logging_options`: CLI flag, then `[tool.vertebra.logging]`, then inherited `VERTEBRA_LOG_LEVEL` or `VERTEBRA_LOG_FORMAT`, then `info` or `auto`, so a `pyproject.toml` setting overrides an exported environment variable.[^vtb-cli-run]
- `--access-log-format` is passed through without pattern validation at the CLI layer so custom format templates remain accepted.[^vtb-cli-launch]
- `vtb run` and `vtb dev` render the banner after `enter_app_server_lifespan` enters; plugin output from `server_lifespan` appears above the banner, and the parent exits `78` only for exceptions raised before lifespan entry finishes (`CLIError` keeps its own exit code in both phases).[^vtb-cli-run][^vtb-cli-dev][^vtb-cli-plugin-registry]
- `Vertebra.lifespan()` enters plugin `server_lifespan` context managers only; `on_startup` hooks run in the worker or server process rather than the parent CLI process.[^vtb-framework-app]
- `vtb run --worker-only` renders its `StartupSummary` banner before calling `execute_worker_cli`, so that banner omits `route_count` and `plugins`, while `execute_worker_cli` handles `import_app` and `enter_app_server_lifespan` failures with exit `78`.[^vtb-cli-run][^vtb-cli-workers]
- With `vtb dev --verbose` and `pretty` output (`DevFormatter`), the startup failure traceback uses `traceback.TracebackException(..., capture_locals=True)` with ANSI styling on the final exception line when stderr supports color, rather than plain unstyled text.[^vtb-cli-logging][^vtb-cli-dev]
- `vtb dev` enables access logs when `sys.stderr.isatty()` is `True` and `VERTEBRA_ACCESS_LOG` is unset or empty, and skips the `tty` access-log format default when `log_format` is `json`, `VERTEBRA_ACCESS_LOG_FORMAT` is set, or access logs come from the inherited environment instead of a flag, `pyproject.toml`, or the TTY default.[^vtb-cli-dev]
- `build_startup_summary` resolves `VERTEBRA_INTERFACE=auto` to `native` or `asgi`, reads topology, workers, threads, and loop from the assembled launch environment, and inspects the app whenever `--no-banner` is unset, including at quiet log levels.[^vtb-cli-run]
<!-- truth: end -->

## Verification gaps

- Stale `src/py/vertebra/bin/vertebra-server` binaries that lag behind the compiled `_vertebra` extension cause the `test_live_embedded_server_zpages_*` tests in `src/py/tests/unit/server/test_platform.py` to fail with `ImportError` while importing `framework/app/core.py` inside the spawned server before logging code runs; rebuilding with `make dev` resolves the mismatch.
- The `vtb dev` TTY access-log tests replace `sys` in `vertebra.cli.dev` with a stand-in whose `stderr.isatty()` is fixed, because `CliRunner` swaps `sys.stderr` for a non-TTY stream. No test runs `vtb dev` on a real terminal.[^vtb-cli-logging-tests]
- Parent startup failure tests exercise `server_lifespan` and broken `import_app`; no parent CLI test covers `on_startup`, because the parent process does not run those hooks.

[^vtb-cli-logging]: `src/py/vertebra/telemetry/logging_setup.py::configure_logging` — Zero-dependency logging formatters (`auto`, `plain`, `json`, `pretty`) and root logger setup.
[^vtb-telemetry-logger]: `src/py/vertebra/telemetry/logger.py::LogHandler` — Telemetry LogHandler and LoggingConfig.
[^vtb-cli-logging-tests]: `src/py/tests/unit/cli/test_cli_logging.py` — CLI logging formatter and configuration tests.
[^vtb-cli-launch]: `src/py/vertebra/cli/launch.py::ServerLaunchEnv` — Launch environment export and pyproject logging overrides.
[^vtb-cli-run]: `src/py/vertebra/cli/run.py::resolve_logging_options` — vtb run logging resolution, startup summary, and startup failure handling.
[^vtb-cli-dev]: `src/py/vertebra/cli/dev.py::dev` — vtb dev logging, TTY access-log defaults, and startup failure handling.
[^vtb-cli-banner]: `src/py/vertebra/cli/banner/renderer.py::render_banner` — Startup banner and summary rendering.
[^vtb-cli-plugin-registry]: `src/py/vertebra/supervisor/integration.py::enter_app_server_lifespan` — Parent-process server lifespan entry in `vertebra.supervisor.integration`.
[^vtb-framework-app]: `src/py/vertebra/framework/app/core.py::Vertebra` — Vertebra lifespan, routes, and dev welcome route.
[^vtb-cli-workers]: `src/py/vertebra/cli/workers.py::execute_worker_cli` — Worker-only CLI execution.
