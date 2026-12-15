---
type: Concept
title: "`vtb` Command-Line Interface"
description: "CLI commands, options, environment preservation, entry-point plugin discovery, Rich TUI/theme utilities, and structured logging for the vtb executable."
status: stable
tags:
  - domains
  - framework
  - cli
  - developer-experience
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
  - by: agent:flow-executor
    at: "2026-11-29T22:00:00Z"
    commit: d45b88de
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-archive
    at: "2026-11-15T17:48:00Z"
    commit: 246d7d0e
  - by: agent:flow-executor
    at: "2026-11-13T20:35:00Z"
    commit: 54a5103d
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-cli-init-py
    resource: repo:src/py/vertebra/cli/__init__.py
    title: "Python implementation module (src/py/vertebra/cli/__init__.py)"
  - id: src-cli-banner-renderer-py
    resource: repo:src/py/vertebra/cli/banner/renderer.py
    title: "Python implementation module (src/py/vertebra/cli/banner/renderer.py)"
  - id: src-cli-run-py
    resource: repo:src/py/vertebra/cli/run.py
    title: "Python implementation module (src/py/vertebra/cli/run.py)"
  - id: src-cli-launch-py
    resource: repo:src/py/vertebra/cli/launch.py
    title: "Python implementation module (src/py/vertebra/cli/launch.py)"
  - id: src-cli-dev-py
    resource: repo:src/py/vertebra/cli/dev.py
    title: "Python implementation module (src/py/vertebra/cli/dev.py)"
  - id: src-cli-build-py
    resource: repo:src/py/vertebra/cli/build.py
    title: "Python implementation module (src/py/vertebra/cli/build.py)"
  - id: src-cli-init-py-2
    resource: repo:src/py/vertebra/cli/init.py
    title: "Python implementation module (src/py/vertebra/cli/init.py)"
  - id: src-cli-inspect-cmd-py
    resource: repo:src/py/vertebra/cli/inspect_cmd.py
    title: "Python implementation module (src/py/vertebra/cli/inspect_cmd.py)"
  - id: src-cli-js-py
    resource: repo:src/py/vertebra/cli/js.py
    title: "Python implementation module (src/py/vertebra/cli/js.py)"
  - id: src-cli-ai-py
    resource: repo:src/py/vertebra/cli/ai/__init__.py
    title: "Python implementation package (src/py/vertebra/cli/ai/__init__.py)"
  - id: src-cli-workers-py
    resource: repo:src/py/vertebra/cli/workers.py
    title: "Python implementation module (src/py/vertebra/cli/workers.py)"
  - id: src-cli-plugin-registry-py
    resource: repo:src/py/vertebra/cli/plugin_registry.py
    title: "Python implementation module (src/py/vertebra/cli/plugin_registry.py)"
  - id: src-cli-theme-py
    resource: repo:src/py/vertebra/cli/theme.py
    title: "Python implementation module (src/py/vertebra/cli/theme.py)"
  - id: src-cli-tui-py
    resource: repo:src/py/vertebra/cli/tui.py
    title: "Python implementation module (src/py/vertebra/cli/tui.py)"
  - id: src-cli-logging-py
    resource: repo:src/py/vertebra/cli/logging_setup.py
    title: "Python implementation module (src/py/vertebra/cli/logging_setup.py)"
  - id: src-cli-errors-py
    resource: repo:src/py/vertebra/cli/errors.py
    title: "Python implementation module (src/py/vertebra/cli/errors.py)"
---

# `vtb` Command-Line Interface

<!-- truth: start -->
- `vertebra.cli` exposes the `vtb` Click entrypoint (`run`, `dev`, `init`, `info`, `routes`, `schema`, `js`, `build`, `ai`, `queues`, `security`, `doctor`) via `VertebraExtensionGroup`, discovering `vertebra.cli` entry points in a single pass and invoking `CLIPluginProtocol.on_cli_init` hooks. `vtb run APP` unifies HTTP serving, `--worker-only`, `--oneshot-job` + `--payload`, and `--stdio` agent serving.
- `ServerLaunchEnv` resolves `[tool.vertebra]` (`[tool.vtb]` fallback) settings, auto-selects `shm` vs `embedded` topology, and propagates `VERTEBRA_*` variables to child processes.
<!-- truth: end -->

[`vertebra.cli`](../../../../../src/py/vertebra/cli/__init__.py)[^src-cli-init-py] (`[project.scripts] vtb = "vertebra.cli:cli"` in `pyproject.toml`, `@click.version_option(version=__version__, package_name="vertebra-core", prog_name="vertebra")`, and `importlib.metadata.version("vertebra-core")` in [`cli/banner/renderer.py`](../../../../../src/py/vertebra/cli/banner/renderer.py)[^src-cli-banner-renderer-py]) is a `rich-click` command group driving production server execution, HMR development, application inspection (`info`, `routes`, `schema`), frontend package management, standalone/onefile builds, MCP stdio bridging, background worker lanes, and third-party CLI plugins.

## 1. Command Matrix

| Command | Module | Options & Behavior |
|---|---|---|
| `vtb run [APP]` | [`cli/run.py`](../../../../../src/py/vertebra/cli/run.py)[^src-cli-run-py], [`cli/launch.py`](../../../../../src/py/vertebra/cli/launch.py)[^src-cli-launch-py] | Unified runtime entrypoint resolving `APP` (`--app`, `VERTEBRA_APP`), repeatable `--mount PREFIX=MODULE:ATTR[@PROTOCOL]` (merged with `[tool.vertebra.mounts]` in `pyproject.toml` via `VERTEBRA_MOUNTS` / `VERTEBRA_BASE_APP` and `vertebra.server.mounts.spec:app`), `--host`, `--port`, `--workers`, `--threads`, `--topology auto\|embedded\|shm`, `--interface auto\|asgi\|rsgi\|wsgi` (`--asgi` sets `VERTEBRA_NATIVE=0`), `--loop auto\|uvloop\|winloop\|rloop\|zuvloop\|asyncio`, `--jit / --no-jit`, `--tls-cert` / `--tls-key`, `--worker-only`, `--oneshot-job` + `--payload`, `--stdio` (serves the app's ACP or MCP protocol over stdio while redirecting `sys.stdout` to `stderr`), `--with-workers / --no-workers`, `--queues`, `--concurrency`, `--lane-concurrency`, `--health-host` / `--health-port`, `--zpages` / `--zpages-token`, `--drain-timeout` (milliseconds, default `5000`), `--shutdown-timeout`, `--log-level`, `--log-format auto\|plain\|json\|rich`, `--access-log / --no-access-log`, and `--access-log-format`. Rejects incompatible server/worker flags in `--stdio` mode. Renders the banner with `StartupSummary` (`build_startup_summary`) after the application lifespan starts and exits with `EXIT_STARTUP_FAILURE` (`78`) on startup failure. |
| `vtb dev [APP]` | [`cli/dev.py`](../../../../../src/py/vertebra/cli/dev.py)[^src-cli-dev-py] | Runs `BuildOrchestrator` in dev/HMR mode, enables `VERTEBRA_RELOAD=1` by default (`--no-reload` disables), supports `--interface`, `--loop`, `--with-workers / --no-workers`, `--queues`, `--lane-concurrency`, `--no-tui`, `--verbose`, and the `vtb run` logging flags (`--log-level`, `--log-format auto\|plain\|json\|rich`, `--access-log / --no-access-log`, `--access-log-format`) resolved through `resolve_logging_options` and `load_logging_pyproject_config`. When the interactive TUI is active (`stderr` is a terminal and `--no-tui` is absent) and no flag, pyproject key, or `VERTEBRA_ACCESS_LOG` value decides, access logging turns on, and its format defaults to `tty` unless the log format is `json` or `VERTEBRA_ACCESS_LOG_FORMAT` is set. The command renders the banner with a `StartupSummary` after the application lifespan starts, launches `run_supervisor` with the interactive Rich TUI, and exits with `EXIT_STARTUP_FAILURE` (`78`) on a startup failure. |
| `vtb build` | [`cli/build.py`](../../../../../src/py/vertebra/cli/build.py)[^src-cli-build-py] | Builds `--target frontend\|backend\|all\|<triple>`, `--profile debug\|release`, `--standalone`, `--onefile`, `--compression zlib\|zstd` (for `--onefile` payloads), `--include-agent-skills`, `--server-binary`, `--entrypoint`, `--python-version` (`3.12`–`3.15` / `3.14t` / `3.15t`), `--output`, and `--project-dir` via `BuildOrchestrator`, `StandaloneBuilder`, and `OnefileBuilder`. |
| `vtb js <subcmd>` | [`cli/js.py`](../../../../../src/py/vertebra/cli/js.py)[^src-cli-js-py] | Frontend toolchain subcommands: `add`, `remove`, `list`, `install`, `build`, `generate-types` (`--output`, repeatable `--target`/`-t` for `zod`, `valibot`, `openapi`, `protobuf` overriding `[tool.vertebra]` `codegen_targets`), and `exec`. |
| `vtb init` | [`cli/init.py`](../../../../../src/py/vertebra/cli/init.py)[^src-cli-init-py-2] | Scaffolds a new Vertebra project layout declaring `dependencies = ["vertebra-core"]` in the generated `pyproject.toml`. |
| `vtb info` | [`cli/inspect_cmd.py`](../../../../../src/py/vertebra/cli/inspect_cmd.py)[^src-cli-inspect-cmd-py] | Displays resolved application path, application type (`Vertebra` or host framework), Vertebra and Python versions, debug flag, route and mount counts, and registered plugins with their protocol tags (`init`, `cli`, `receive_route`, `serialization`, `di`, `openapi`); supports `--json`. |
| `vtb routes` | [`cli/inspect_cmd.py`](../../../../../src/py/vertebra/cli/inspect_cmd.py) | Lists application routes sorted by path, method, and name with case-insensitive `--method` and `--tag` filters, `--format [table|tree|json]` (default `table`), and `--json` alias (rejecting `--json` with non-`json` `--format`); `table` output includes `METHOD`, `PATH`, `NAME`, `TYPE`, `HANDLER`, and `TAGS` columns, while `tree` renders sorted path-segment branches. |
| `vtb schema` | [`cli/inspect_cmd.py`](../../../../../src/py/vertebra/cli/inspect_cmd.py) | Exports OpenAPI (`--type openapi`) or AsyncAPI (`--type asyncapi`) specifications as `--format json\|yaml` (YAML requires optional PyYAML) to stdout or `--output <path>`. |
| `vtb ai models <subcmd>` | [`cli/ai/models.py`](../../../../../src/py/vertebra/cli/ai/models.py)[^src-cli-ai-py] | Embedding model lifecycle subcommands: `list` (`--provider`, `--json`), `pull` (`--quant`, `--cache-dir`, `--source`), `stage` (`--to`, `--quant`), and `warm` (`--from`, `--shm`) with SHA-256 manifest verification and `/dev/shm` `1x` RAM warming. |
| `vtb ai mcp/a2a/acp/bridge/export` | [`cli/ai/__init__.py`](../../../../../src/py/vertebra/cli/ai/__init__.py) | Agent protocol subcommands split across `cli/ai/{mcp,a2a,acp,bridge,export,models}.py`: `vtb ai bridge URL` with `OidcTokenSource` auth and dual-mode `GET` SSE relay; `vtb ai mcp list-tools`/`list-resources`/`list-skills`/`export-tool-spec`/`validate`/`inspect`/`call`/`install`; `vtb ai a2a card`/`send`; `vtb ai acp connect`; and `vtb ai export aistudio [APP] --runtime python\|web --out <dir\|zip>` (`--mocks/--no-mocks`, `--force`, `--name`, `--description`, `--json`; see [A2UI Surfaces, AI Studio Export & Gemini Live Bridge](../agent/a2ui-aistudio-and-gemini-live.md)). Stdio serving runs via `vtb run APP --stdio`. |
| Worker execution (`cli/workers.py`) | [`cli/workers.py`](../../../../../src/py/vertebra/cli/workers.py)[^src-cli-workers-py] | Internal `execute_worker_cli` helper invoked by `vtb run APP --worker-only` and `vtb run APP --oneshot-job NAME --payload JSON` to run [`WorkerRunner`](../server/worker-lanes.md) lanes (`--queues`, `--concurrency`, `--lane-concurrency`, `--drain-timeout`, `--health-host`/`--health-port`) with `ZPagesRegistry` loop registration and optional `EventLoopRecorder` lag sampling (`VERTEBRA_LOOP_TELEMETRY`). |

## 2. Pluggable CLI Extension System, TUI, Theme & Logging

- **Entry-Point & App Plugin Discovery ([`plugin_registry.py`](../../../../../src/py/vertebra/cli/plugin_registry.py)[^src-cli-plugin-registry-py])**: `VertebraGroup` sets `VertebraGroup.group_class = VertebraGroup` so nested subgroups inherit callback injection (`_inject_cli_args` injecting `app`, `env: VertebraEnv`, and `ctx`). `VertebraExtensionGroup` (extending `VertebraGroup`) accepts root `--app` and `--app-dir` options and resolves `VertebraEnv` (`resolve_cli_app_path` across positional `APP`, `--app`, `VERTEBRA_APP`, `LITESTAR_APP`, `pyproject.toml` `[tool.vertebra].app`, and `app.py` autodiscovery). It attaches `VertebraPlugin` onto unmodified host-framework apps via `ensure_vertebra_integration`. It loads `vertebra.cli` entry-point commands in a single pass per group via `discover_entry_point_commands(cli, group="vertebra.cli")` (`_loaded_entry_point_groups` deduplication, logging a `warning` plus `debug` traceback on load failure). It registers application plugins implementing `CLIPluginProtocol.on_cli_init(cli)` (`CLIPlugin`, `register_app_cli_plugins`). If application loading fails during `_prepare`, `get_command` surfaces the deferred failure as `CLIError(exit_code=EXIT_CONFIG_ERROR)` when looking up an unresolved command. `enter_app_server_lifespan` enters registered `server_lifespan` context managers across `vertebra.Vertebra` and host frameworks, skipping lazy `"module:attr"` string entries on `Vertebra.mounts` so they resolve on worker startup.
- **Theme, TUI & Logging ([`theme.py`](../../../../../src/py/vertebra/cli/theme.py)[^src-cli-theme-py], [`tui.py`](../../../../../src/py/vertebra/cli/tui.py)[^src-cli-tui-py], [`logging_setup.py`](../../../../../src/py/vertebra/cli/logging_setup.py)[^src-cli-logging-py], [`errors.py`](../../../../../src/py/vertebra/cli/errors.py)[^src-cli-errors-py])**: `Console` (`console`) resolves `sys.stderr` dynamically on each write through `rich.console.Console` (honoring `NO_COLOR` and Click `CliRunner` stream redirection) alongside `register_startup_block` / `register_shutdown_block`; `run_dev_tui` (`LogBuffer`, `DevLogFormatter`) drives the keyboard-interactive dev console; `StructuredFormatter` writes plain lines and appends plain `exc_info` tracebacks and `stack_info`; `JsonFormatter` emits `ts`, `level`, `logger`, `msg`, optional `exception` and `stack_info`, and the request context fields `request_id`, `method`, `path`, `trace_id`, and `span_id`; `configure_logging(..., rich_tracebacks=False, preserve_user_handlers=False)` installs the root handler for `auto`, `plain`, `json`, or `rich` (`auto` selects `rich` in dev mode and `plain` otherwise), keeps boxed Rich tracebacks opt-in, and leaves the root logger untouched when `preserve_user_handlers` is set and a non-`NullHandler` handler exists; `configure_logging_from_env(preserve_user_handlers=True)` applies `VERTEBRA_LOG_LEVEL`, `VERTEBRA_LOG_FORMAT`, and `VERTEBRA_DEV` in worker processes; and `CLIError` / `ConfigResolverError` provide structured error output alongside the exit codes in `cli/errors.py`, including `EXIT_STARTUP_FAILURE = 78`. [`banner/renderer.py`](../../../../../src/py/vertebra/cli/banner/renderer.py)[^src-cli-banner-renderer-py] defines the frozen `StartupSummary` (`app_path`, `url`, `mode`, `topology`, `workers`, `threads`, `interface`, `loop`, `route_count`, `plugins`), `inspect_app_summary`, and `render_startup_summary`, which `render_banner` calls when it receives a summary.

[^src-cli-init-py]: `src/py/vertebra/cli/__init__.py` — Python implementation module (src/py/vertebra/cli/__init__.py).
[^src-cli-banner-renderer-py]: `src/py/vertebra/cli/banner/renderer.py` — Python implementation module (src/py/vertebra/cli/banner/renderer.py).
[^src-cli-run-py]: `src/py/vertebra/cli/run.py` — Python implementation module (src/py/vertebra/cli/run.py).
[^src-cli-launch-py]: `src/py/vertebra/cli/launch.py` — Python implementation module (src/py/vertebra/cli/launch.py).
[^src-cli-dev-py]: `src/py/vertebra/cli/dev.py` — Python implementation module (src/py/vertebra/cli/dev.py).
[^src-cli-build-py]: `src/py/vertebra/cli/build.py` — Python implementation module (src/py/vertebra/cli/build.py).
[^src-cli-init-py-2]: `src/py/vertebra/cli/init.py` — Python implementation module (src/py/vertebra/cli/init.py).
[^src-cli-inspect-cmd-py]: `src/py/vertebra/cli/inspect_cmd.py` — Python implementation module (src/py/vertebra/cli/inspect_cmd.py).
[^src-cli-js-py]: `src/py/vertebra/cli/js.py` — Python implementation module (src/py/vertebra/cli/js.py).
[^src-cli-ai-py]: `src/py/vertebra/cli/ai/__init__.py` — Python implementation package (`src/py/vertebra/cli/ai/{__init__,models,mcp,a2a,bridge,acp,export}.py`).
[^src-cli-workers-py]: `src/py/vertebra/cli/workers.py` — Python implementation module (src/py/vertebra/cli/workers.py).
[^src-cli-plugin-registry-py]: `src/py/vertebra/cli/plugin_registry.py` — Python implementation module (src/py/vertebra/cli/plugin_registry.py).
[^src-cli-theme-py]: `src/py/vertebra/cli/theme.py` — Python implementation module (src/py/vertebra/cli/theme.py).
[^src-cli-tui-py]: `src/py/vertebra/cli/tui.py` — Python implementation module (src/py/vertebra/cli/tui.py).
[^src-cli-logging-py]: `src/py/vertebra/cli/logging_setup.py` — Python implementation module (src/py/vertebra/cli/logging_setup.py).
[^src-cli-errors-py]: `src/py/vertebra/cli/errors.py` — Python implementation module (src/py/vertebra/cli/errors.py).
