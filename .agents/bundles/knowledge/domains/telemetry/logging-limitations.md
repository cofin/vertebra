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
- by: agent:flow-learn
  at: "2026-12-11T18:54:15Z"
  commit: 7f7970d5b
sources:
- id: vtb-cli-logging
  resource: repo:src/py/vertebra/cli/logging_setup.py::configure_logging
  title: CLI logging formatters and root logger setup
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
  title: vtb dev logging, TUI access-log defaults, and startup failure handling
- id: vtb-cli-banner
  resource: repo:src/py/vertebra/cli/banner/renderer.py::render_banner
  title: Startup banner and summary rendering
- id: vtb-cli-plugin-registry
  resource: repo:src/py/vertebra/cli/plugin_registry.py::enter_app_server_lifespan
  title: Parent-process server lifespan entry
- id: vtb-framework-app
  resource: repo:src/py/vertebra/framework/app/core.py::Vertebra
  title: Vertebra lifespan, routes, and dev welcome route
- id: vtb-cli-workers
  resource: repo:src/py/vertebra/cli/workers.py::execute_worker_cli
  title: Worker-only CLI execution
---

# Logging Formatter and Telemetry Handler Limitations

<!-- truth: start -->
- `configure_logging_from_env` does not read `tracebacks_show_locals` or `rich_tracebacks` from the environment. Both stay `False` in workers configured this way.[^vtb-cli-logging]
- `configure_logging(preserve_user_handlers=True)` inspects only the root logger. Handlers attached to named loggers do not count as user handlers.[^vtb-cli-logging]
- `JsonFormatter` copies only `request_id`, `method`, `path`, `trace_id`, and `span_id` from the record. Other `extra=` fields are dropped.[^vtb-cli-logging]
- `StructuredFormatter` caches the formatted traceback on `record.exc_text`, as the standard library formatter does. A later handler on the same record reuses that text.[^vtb-cli-logging]
- `LoggingConfig.from_pyproject` does not validate the `format` value. Any string is stored in `log_format`.[^vtb-telemetry-logger]
- `LoggingConfig.log_format` is `"auto"` when neither `format` nor `json_format` is present, while `json_format` still defaults to `True`. Nothing in `telemetry/logger.py` reads `log_format`; `LogHandler` always emits JSON.[^vtb-telemetry-logger]
- `LogHandler` copies only `trace_id` and `span_id` from the record, falling back to the active trace context, and adds `exception` and `stack_info`. Other `extra=` fields such as `request_id`, `method`, and `path` are dropped.[^vtb-telemetry-logger]
- `ServerLaunchEnv.log_level` and `log_format` default to `None`. `to_environ` then keeps an inherited `VERTEBRA_LOG_LEVEL` or `VERTEBRA_LOG_FORMAT` and falls back to `info` or `auto`; it lowercases and trims both values.[^vtb-cli-launch]
- `ServerLaunchEnv.to_environ` never removes an inherited `VERTEBRA_ACCESS_LOG` or `VERTEBRA_ACCESS_LOG_FORMAT`. `access_log=None` and a blank `access_log_format` leave the inherited values in place.[^vtb-cli-launch]
- `load_logging_pyproject_config` does not validate `level` or `format` values. `access_log_enabled` and `json_format` go through `bool()`, so a TOML string such as `"false"` reads as `True`.[^vtb-cli-launch]
- `load_logging_pyproject_config` reads only `<project_dir>/pyproject.toml`. It does not search parent directories.[^vtb-cli-launch]
- `render_banner` treats `warning`, `warn`, `error`, and `critical` as quiet levels. It takes `log_level` as an argument and does not read `VERTEBRA_LOG_LEVEL`.[^vtb-cli-banner]
- `render_startup_summary` writes one ` | `-separated line with markup disabled when the console is not a TTY. It has no log-level check of its own; only `render_banner` suppresses output.[^vtb-cli-banner]
- `inspect_app_summary` reports `type(plugin).__name__` for each plugin and counts `app.routes`, falling back to `app._handlers`. A `Vertebra` app registers the dev welcome route only in `_handlers`, so the count excludes it. Foreign apps whose `routes` or `plugins` are not sized or iterable yield `None` or `()`.[^vtb-cli-banner][^vtb-framework-app]
- `vtb run` and `vtb dev` resolve logging options in `resolve_logging_options`: CLI flag, then `[tool.vertebra.logging]`, then inherited `VERTEBRA_LOG_LEVEL` or `VERTEBRA_LOG_FORMAT`, then `info` or `auto`. A `pyproject.toml` value therefore overrides an exported environment variable.[^vtb-cli-run]
- `--log-level` accepts any string. An unknown level reaches `configure_logging`, which falls back to `INFO`, and is still exported as `VERTEBRA_LOG_LEVEL`. `--access-log-format` is passed through without validation.[^vtb-cli-launch][^vtb-cli-logging]
- `vtb run` and `vtb dev` render the banner after the parent lifespan is entered. Plugin output from `server_lifespan` appears above the banner.[^vtb-cli-run][^vtb-cli-dev]
- The parent exits `78` only for an exception raised while entering the lifespan. An exception raised after that point (banner, frontend dev server, supervisor, lifespan teardown) propagates unchanged. `CLIError` keeps its own exit code in both phases.[^vtb-cli-run][^vtb-cli-dev]
- `Vertebra.lifespan()` enters plugin `server_lifespan` context managers only. `on_startup` hooks do not run in the parent, so an `on_startup` failure is not reported by `vtb run` or `vtb dev`; it surfaces in the worker or server process.[^vtb-framework-app]
- `enter_app_server_lifespan` suppresses application import errors. An app that fails to import in the parent produces no startup failure there, `on_app_resolved` is not called, and the banner shows no route count or plugins.[^vtb-cli-plugin-registry]
- `vtb run --worker-only` does not go through `enter_app_server_lifespan`. Startup failures on that path are handled by `execute_worker_cli`, and its banner carries no `StartupSummary`.[^vtb-cli-run][^vtb-cli-workers]
- With `vtb dev --verbose` and Rich output, the startup failure traceback is a boxed Rich traceback with locals, not plain Python text.[^vtb-cli-dev]
- `vtb dev` enables access logs for the TUI only when `VERTEBRA_ACCESS_LOG` is unset or empty. The `tty` access-log format default is skipped when the log format is `json`, when `VERTEBRA_ACCESS_LOG_FORMAT` is set, or when access logs come from the inherited environment instead of a flag, `pyproject.toml`, or the TUI default.[^vtb-cli-dev]
- `build_startup_summary` reports `native` or `asgi` when `VERTEBRA_INTERFACE` is `auto`, and reads topology, workers, threads, and loop from the assembled launch environment. It inspects the app at every log level, including quiet ones.[^vtb-cli-run]
<!-- truth: end -->

## Verification gaps

- Stale `src/py/vertebra/bin/vertebra-server` binaries that lag behind the compiled `_vertebra` extension cause the `test_live_embedded_server_zpages_*` tests in `src/py/tests/unit/server/test_platform.py` to fail with `ImportError` while importing `framework/app/core.py` inside the spawned server before logging code runs; rebuilding with `make dev` resolves the mismatch.
- Rich rendering of an exception with `rich_tracebacks=False` is checked only through the handler attribute, not by inspecting terminal output.[^vtb-cli-logging-tests]
- The `vtb dev` startup failure test passes `--log-format plain`. The Rich rendering of that failure is not asserted.
- The `vtb dev` TUI tests replace `sys` in `vertebra.cli.dev` with a stand-in whose `stderr.isatty()` is fixed, because `CliRunner` swaps `sys.stderr` for a non-TTY stream. No test runs `vtb dev` on a real terminal.
- The startup failure tests use a plugin whose `server_lifespan` raises. No test covers `on_startup`, because the parent does not run those hooks.
- `docs/reference/cli.md` is generated by `tools.docs.generate_cli_docs`. It shows `False` as the default for `--access-log`, `--no-access-log`, although the Click default is `None` (inherit `[tool.vertebra.logging]`, the environment, or the TTY default). It also shows `-` for `--log-level` and carries the default in the help text.
- `docs/getting-started/configuration.md` does not describe the `vtb dev` TUI access-log default or that `VERTEBRA_ACCESS_LOG` accepts a format name or pattern directly.

[^vtb-cli-logging]: `src/py/vertebra/cli/logging_setup.py::configure_logging` — CLI logging formatters and root logger setup.
[^vtb-telemetry-logger]: `src/py/vertebra/telemetry/logger.py::LogHandler` — Telemetry LogHandler and LoggingConfig.
[^vtb-cli-logging-tests]: `src/py/tests/unit/cli/test_cli_logging.py` — CLI logging formatter and configuration tests.
[^vtb-cli-launch]: `src/py/vertebra/cli/launch.py::ServerLaunchEnv` — Launch environment export and pyproject logging overrides.
[^vtb-cli-run]: `src/py/vertebra/cli/run.py::resolve_logging_options` — vtb run logging resolution, startup summary, and startup failure handling.
[^vtb-cli-dev]: `src/py/vertebra/cli/dev.py::dev` — vtb dev logging, TUI access-log defaults, and startup failure handling.
[^vtb-cli-banner]: `src/py/vertebra/cli/banner/renderer.py::render_banner` — Startup banner and summary rendering.
[^vtb-cli-plugin-registry]: `src/py/vertebra/cli/plugin_registry.py::enter_app_server_lifespan` — Parent-process server lifespan entry.
[^vtb-framework-app]: `src/py/vertebra/framework/app/core.py::Vertebra` — Vertebra lifespan, routes, and dev welcome route.
[^vtb-cli-workers]: `src/py/vertebra/cli/workers.py::execute_worker_cli` — Worker-only CLI execution.
