---
type: Gotcha
title: Logging Formatter and Telemetry Handler Limitations
description: Open caveats in CLI logging formatters, root logger configuration, LoggingConfig log_format resolution, and telemetry LogHandler traceback payloads.
status: draft
tags:
- telemetry
- logging
- cli
- limitations
sources:
- id: vtb-cli-logging
  resource: src/py/vertebra/cli/_logging.py::configure_logging
  title: CLI logging formatters and root logger setup
- id: vtb-telemetry-logger
  resource: src/py/vertebra/telemetry/logger.py::LogHandler
  title: Telemetry LogHandler and LoggingConfig
- id: vtb-cli-logging-tests
  resource: src/py/tests/unit/cli/test_cli_logging.py
  title: CLI logging formatter and configuration tests
---

# Logging Formatter and Telemetry Handler Limitations

<!-- truth: start -->
- `configure_logging_from_env` does not read `tracebacks_show_locals` or `rich_tracebacks` from the environment. Both stay `False` in workers configured this way.
- `configure_logging(preserve_user_handlers=True)` inspects only the root logger. Handlers attached to named loggers do not count as user handlers.
- `JsonFormatter` copies only `request_id`, `method`, `path`, `trace_id`, and `span_id` from the record. Other `extra=` fields are dropped.
- `StructuredFormatter` caches the formatted traceback on `record.exc_text`, as the standard library formatter does. A later handler on the same record reuses that text.
- `LoggingConfig.from_pyproject` does not validate the `format` value. Any string is stored in `log_format`.
- `LoggingConfig.log_format` is `"auto"` when neither `format` nor `json_format` is present, while `json_format` still defaults to `True`. Nothing in `telemetry/logger.py` reads `log_format` yet; `LogHandler` always emits JSON.
- `LogHandler` adds `exception` and `stack_info` to the payload but no other context fields from the record.
- `ServerLaunchEnv.log_level` defaults to `None`. A launch that omits it now inherits `VERTEBRA_LOG_LEVEL` from the base environment instead of overwriting it with `info`. `to_environ` lowercases and trims both `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT`.
- `ServerLaunchEnv.to_environ` never removes an inherited `VERTEBRA_ACCESS_LOG` or `VERTEBRA_ACCESS_LOG_FORMAT`. `access_log=None` and a blank `access_log_format` leave the inherited values in place.
- `load_logging_pyproject_config` does not validate `level` or `format` values. `access_log_enabled` and `json_format` go through `bool()`, so a TOML string such as `"false"` reads as `True`.
- `load_logging_pyproject_config` reads only `<project_dir>/pyproject.toml`. It does not search parent directories.
- `render_banner` treats `warning`, `warn`, `error`, and `critical` as quiet levels. It takes `log_level` as an argument and does not read `VERTEBRA_LOG_LEVEL`.
- `render_startup_summary` writes one ` | `-separated line with markup disabled when the console is not a TTY. It has no log-level check of its own; only `render_banner` suppresses output.
- `inspect_app_summary` reports `type(plugin).__name__` for each plugin and counts `app.routes`, which includes the dev welcome route when present. Foreign apps whose `routes` or `plugins` are not sized or iterable yield `None` or `()`.
- `vtb run` and `vtb dev` resolve logging options in `resolve_logging_options`: CLI flag, then `[tool.vertebra.logging]`, then inherited `VERTEBRA_LOG_LEVEL` or `VERTEBRA_LOG_FORMAT`, then `info` or `auto`. A `pyproject.toml` value therefore overrides an exported environment variable.
- `--log-level` accepts any string. An unknown level reaches `configure_logging`, which falls back to `INFO`, and is still exported as `VERTEBRA_LOG_LEVEL`. `--access-log-format` is passed through without validation.
- `vtb run` and `vtb dev` render the banner after the parent lifespan is entered, not before. Plugin output from `server_lifespan` now appears above the banner.
- The parent exits `78` only for an exception raised while entering the lifespan. An exception raised after that point (banner, frontend dev server, supervisor, lifespan teardown) propagates unchanged. `CLIError` keeps its own exit code in both phases.
- `Vertebra.lifespan()` enters plugin `server_lifespan` context managers only. `on_startup` hooks do not run in the parent, so an `on_startup` failure is not reported by `vtb run` or `vtb dev`; it surfaces in the worker or server process.
- `enter_app_server_lifespan` suppresses application import errors. An app that fails to import in the parent produces no startup failure there, `on_app_resolved` is not called, and the banner shows no route count or plugins.
- `vtb run --worker-only` does not go through `enter_app_server_lifespan`. Startup failures on that path are handled by `execute_worker_cli`, and its banner carries no `StartupSummary`.
- With `vtb dev --verbose` and Rich output, the startup failure traceback is a boxed Rich traceback with locals, not plain Python text.
- `vtb dev` enables access logs for the TUI only when `VERTEBRA_ACCESS_LOG` is unset or empty. The `tty` access-log format default is skipped when the log format is `json`, when `VERTEBRA_ACCESS_LOG_FORMAT` is set, or when access logs come from the inherited environment instead of a flag, `pyproject.toml`, or the TUI default.
- `build_startup_summary` reports `native` or `asgi` when `VERTEBRA_INTERFACE` is `auto`, and reads topology, workers, threads, and loop from the assembled launch environment. It inspects the app at every log level, including quiet ones.
<!-- truth: end -->

## Verification gaps

- Three `test_live_embedded_server_zpages_*` tests in `test_telemetry_and_platform.py` fail with `ImportError: cannot import name 'discovery_publish' from '_vertebra'` inside the spawned server. `src/py/vertebra/bin/vertebra-server` was built on 2026-11-23 and the `_vertebra` extension on 2026-11-30. The failure happens while importing `framework/_app.py`, before any logging code runs. Rebuilding with `make dev` should clear it; this was not done in the task run.
- The task run could not use `uv run` because the uv cache directory was read-only. Tests, Ruff, and Mypy ran from `.venv/bin` directly. `make lint` was not run.
- Rich rendering of an exception with `rich_tracebacks=False` was checked only through the handler attribute, not by inspecting terminal output.
- The `vtb dev` startup failure test passes `--log-format plain`. The Rich rendering of that failure is not asserted.
- The `vtb dev` TUI tests replace `sys` in `vertebra.cli.dev` with a stand-in whose `stderr.isatty()` is fixed, because `CliRunner` swaps `sys.stderr` for a non-TTY stream. No test runs `vtb dev` on a real terminal.
- The startup failure tests use a plugin whose `server_lifespan` raises. No test covers `on_startup`, because the parent does not run those hooks.
- The user logging docs task (`ch04` `t08`) could not finish `make docs`. The docstring scan, diagram check, and `generate_cli_docs --check` steps passed, then `zensical build` failed with `Failed to spawn: zensical` because the `doc` dependency group is not installed in `.venv`. The Zensical build, link check, and artifact check were not run against the edited pages. Run `make docs` after `uv sync --all-extras --dev --group doc`.
- `docs/reference/cli.md` is generated by `tools.docs.generate_cli_docs`. It shows `False` as the default for `--access-log`, `--no-access-log`, although the Click default is `None` (inherit `[tool.vertebra.logging]`, the environment, or the TTY default). It also shows `-` for `--log-level` and carries the default in the help text.
- `docs/getting-started/configuration.md` does not describe the `vtb dev` TUI access-log default or that `VERTEBRA_ACCESS_LOG` accepts a format name or pattern directly.
- The OKF logging knowledge task (`ch04` `t09`) could not get exit `0` from two of its final checks, and neither failure is in the four edited chapters. `make review-check` fails under `uv run` because the uv cache directory is read-only; the same module run as `.venv/bin/python -m tools.scripts.review_setup validate` exits `1` on one finding, `PY-07` for `class Vertebra` at `src/py/vertebra/framework/_app.py:129`. `bb validate --workspace . --json` reports `"valid": false` from 14 `PYTHON_COMMENT` errors in `src/py/tests/unit/agent/test_mcp_core_and_plugin.py`, `src/py/tests/unit/ffi/test_ffi.py`, `src/py/tests/unit/framework/test_cache_store.py`, and `src/py/vertebra/agent/core/sse_hub.py`. `bb design check` on the four chapters exits `0`. `make lint` was not run.
