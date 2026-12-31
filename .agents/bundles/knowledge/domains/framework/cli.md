---
type: Concept
title: "`vtb` Command-Line Interface"
description: "CLI commands, options, environment preservation, entry-point plugin discovery, ANSI theme utilities, supervisor integration, and structured logging for the vtb executable."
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
  - by: agent:executor
    at: "2026-12-23T01:38:00Z"
    commit: "ff41021a5"
  - by: agent:flow-executor
    at: "2026-12-21T03:45:00Z"
    commit: "3bed344b"
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:bb-learn
    at: "2026-12-19T01:40:00Z"
    commit: "d8aee2ad7"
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
    resource: repo:python/vertebra/cli/__init__.py
    title: "Python implementation module (python/vertebra/cli/__init__.py)"
  - id: src-cli-banner-py
    resource: repo:python/vertebra/cli/banner.py
    title: "Python implementation module (python/vertebra/cli/banner.py)"
  - id: src-cli-run-py
    resource: repo:python/vertebra/cli/run.py
    title: "Python implementation module (python/vertebra/cli/run.py)"
  - id: src-cli-launch-py
    resource: repo:python/vertebra/cli/launch.py
    title: "Python implementation module (python/vertebra/cli/launch.py)"
  - id: src-cli-dev-py
    resource: repo:python/vertebra/cli/dev.py
    title: "Python implementation module (python/vertebra/cli/dev.py)"
  - id: src-cli-build-py
    resource: repo:python/vertebra/cli/build.py
    title: "Python implementation module (python/vertebra/cli/build.py)"
  - id: src-cli-init-py-2
    resource: repo:python/vertebra/cli/init.py
    title: "Python implementation module (python/vertebra/cli/init.py)"
  - id: src-cli-inspect-cmd-py
    resource: repo:python/vertebra/cli/inspect_cmd.py
    title: "Python implementation module (python/vertebra/cli/inspect_cmd.py)"
  - id: src-cli-js-py
    resource: repo:python/vertebra/cli/js.py
    title: "Python implementation module (python/vertebra/cli/js.py)"
  - id: src-cli-ai-py
    resource: repo:python/vertebra/cli/ai/__init__.py
    title: "Python implementation package (python/vertebra/cli/ai/__init__.py)"
  - id: src-cli-workers-py
    resource: repo:python/vertebra/cli/workers.py
    title: "Python implementation module (python/vertebra/cli/workers.py)"
  - id: src-cli-plugin-registry-py
    resource: repo:python/vertebra/cli/plugin_registry.py
    title: "Python implementation module (python/vertebra/cli/plugin_registry.py)"
  - id: src-cli-theme-py
    resource: repo:python/vertebra/cli/theme.py
    title: "Zero-dependency ANSI console and table theme utilities (python/vertebra/cli/theme.py)"
  - id: src-telemetry-logging-setup-py
    resource: repo:python/vertebra/telemetry/logging_setup.py
    title: "Zero-dependency logging configuration and formatters (python/vertebra/telemetry/logging_setup.py)"
  - id: src-supervisor-integration-py
    resource: repo:python/vertebra/supervisor/integration.py
    title: "Host-framework integration and server lifespan hooks (python/vertebra/supervisor/integration.py)"
  - id: src-cli-errors-py
    resource: repo:python/vertebra/cli/errors.py
    title: "Python implementation module (python/vertebra/cli/errors.py)"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Root vertebra-core manifest (slim runtime without vtb console script)"
  - id: src-server-pyproject-toml
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "Server wheel manifest declaring click, CLI ownership, and mirrored companion extras"
  - id: src-cli-ai-export-py
    resource: repo:python/vertebra/cli/ai/__init__.py::export
    title: "vtb ai export command supporting aistudio and skills archive targets"
  - id: src-cli-inspect-schema-py
    resource: repo:python/vertebra/cli/inspect_cmd.py::schema
    title: "vtb schema command supporting --type mcp and --max-spec-bytes"
---

# `vtb` Command-Line Interface

<!-- truth: start -->
- `vertebra.cli` exposes a compact `vtb` Click (`click>=8.1`) tree (`init`, `dev`, `run`, `build`, `doctor`, `info`, `routes`, `schema`, `shell`, `convert`, `ai`, `js`, `queues`, plus `db` registered via `SQLSpecPlugin`/`AlchemyPlugin` `on_cli_init` or entry points with `--backend sqlspec|alchemy`) via `VertebraExtensionGroup` with lazy subcommand loading, deferred `VertebraEnv.from_env()` resolution, context-scoped plugin isolation, and a zero-dependency ANSI theme (`cli/theme.py`), discovering `vertebra.cli` entry points in a single pass, invoking `CLIPluginProtocol.on_cli_init` hooks, and dynamically exposing Flask `app.cli` / Blueprint commands per context. `vtb run APP` unifies HTTP serving, `--worker-only`, `--oneshot-job` + `--payload`, `--stdio`, and `--bots-only`.
- `vertebra-server` (`crates/vertebra-http/pyproject.toml`, `bindings = "bin"`) ships the pure-`std` `vtb` launcher binary (`crates/vertebra-http/src/bin/vtb.rs`, invoking sibling `python -m vertebra`) alongside `vertebra-server` in `.data/scripts/` (Maturin rejects `[project.scripts]` with `bindings = "bin"`), requires `click>=8.1`, ships `vertebra/cli/**`, and mirrors all 16 companion extras (`vertebra-core` ships no `vtb` command). `pyyaml` is optional and imported lazily only for YAML output or YAML frontmatter/fixture parsing.
- Host-framework integration (`ensure_vertebra_integration`, `enter_app_server_lifespan`, `EXIT_STARTUP_FAILURE = 78`) lives in `vertebra.supervisor.integration` and log setup lives in `vertebra.telemetry.logging_setup` so worker processes and supervisors boot without importing `click` or `vertebra.cli`.
- CLI Anti-Sprawl (`PY-15`): extend existing top-level commands via flags before creating a new command, ban single-command subgroups, never add framework-named top-level groups, and keep nesting shallow.
- `ServerLaunchEnv` resolves `[tool.vertebra]` (`[tool.vtb]` fallback) settings, auto-selects `shm` vs `embedded` topology, and propagates `VERTEBRA_*` and `PYTHONPATH` (`app_dir`) to child processes.
<!-- truth: end -->

[`vertebra.cli`](../../../../../python/vertebra/cli/__init__.py)[^src-cli-init-py] is a plain `click>=8.1` command group backed by the zero-dependency ANSI console in [`cli/theme.py`](../../../../../python/vertebra/cli/theme.py)[^src-cli-theme-py]. [`crates/vertebra-http/pyproject.toml`](../../../../../crates/vertebra-http/pyproject.toml)[^src-server-pyproject-toml] (`vertebra-server`, `bindings = "bin"`) ships the pure-`std` `vtb` launcher binary alongside `vertebra-server` in `.data/scripts/` (invoking sibling `python -m vertebra`), requires `vertebra-core==<version>` and `click>=8.1`, ships `vertebra/cli/**`, and mirrors all 16 companion extras (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`); root [`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject-toml] (`vertebra-core`) stays slim without a console script. Root `--version` uses `@click.version_option(version=__version__, package_name="vertebra-core", prog_name="vertebra")` alongside `importlib.metadata.version("vertebra-core")` in [`cli/banner.py`](../../../../../python/vertebra/cli/banner.py)[^src-cli-banner-py]. `vtb` drives production server execution, HMR development, application inspection (`info`, `routes`, `schema`, `shell`), database migrations (`db` via `--backend sqlspec|alchemy`), frontend package management, standalone/onefile and static/Tauri builds, readiness diagnostics, agent protocol inspection and bridging, background task queue management, and third-party CLI plugins.

## 1. Command Matrix

| Command | Module | Options & Behavior |
|---|---|---|
| `vtb run [APP]` | [`cli/run.py`](../../../../../python/vertebra/cli/run.py)[^src-cli-run-py], [`cli/launch.py`](../../../../../python/vertebra/cli/launch.py)[^src-cli-launch-py] | Unified runtime entrypoint resolving `APP` (`--app`, `--app-dir`, `VERTEBRA_APP`, `LITESTAR_APP`, `FLASK_APP`, `[tool.vertebra\|vtb\|litestar\|flask].app`), repeatable `--mount PREFIX=MODULE:ATTR[@PROTOCOL]` (merged with `[tool.vertebra.mounts]` via `VERTEBRA_MOUNTS` / `VERTEBRA_BASE_APP`), `--host`, `--port`, `--workers`, `--threads`, `--topology auto\|embedded\|shm`, `--interface auto\|asgi\|rsgi\|rsgi-sync\|wsgi` (`--asgi` sets `VERTEBRA_NATIVE=0`), `--loop auto\|uvloop\|winloop\|rloop\|zuvloop\|asyncio`, `--jit / --no-jit`, `--config` (`.toml`/`.tml` and `.json`), `--tls-cert` / `--tls-key` / `--tls-profile compatible\|strict`, `--worker-only`, `--oneshot-job` + `--payload`, `--stdio` (serves the app's ACP or MCP protocol over stdio while redirecting `sys.stdout` to `stderr`), `--bots-only` + repeatable `--bot-platform slack\|discord` (runs outbound Slack Socket Mode and Discord Gateway loops inside app lifespan without binding HTTP), `--with-workers / --no-workers`, `--queues`, `--concurrency`, `--lane-concurrency`, `--health-host` / `--health-port`, `--zpages` / `--zpages-token`, `--drain-timeout` (milliseconds, default `5000`), `--shutdown-timeout`, `--log-level`, `--log-format auto\|plain\|json\|pretty`, `--access-log / --no-access-log`, `--access-log-format`, and `--no-banner`. Rejects incompatible flags in `--stdio` and `--bots-only` modes. Renders `StartupSummary` after lifespan startup and exits with `EXIT_STARTUP_FAILURE` (`78`) on startup failure. |
| `vtb dev [APP]` | [`cli/dev.py`](../../../../../python/vertebra/cli/dev.py)[^src-cli-dev-py] | Runs `BuildOrchestrator` in dev/HMR mode, enables `VERTEBRA_RELOAD=1` (`--no-reload` disables) and `VERTEBRA_BOT_LOOPS=1` (`--no-bots` sets `0` so `AgentPlugin` skips local Socket Mode / Gateway loops), supports `@app_options`, `--interface`, `--loop`, `--with-workers / --no-workers`, `--queues`, `--lane-concurrency`, `--no-banner`, `--verbose` (enables frame locals on `DevFormatter` tracebacks), and the `vtb run` logging flags resolved through `resolve_logging_options`. Launches `run_supervisor` directly with ANSI-formatted logs and exits with `EXIT_STARTUP_FAILURE` (`78`) on startup failure. |
| `vtb build` | [`cli/build.py`](../../../../../python/vertebra/cli/build.py)[^src-cli-build-py] | Builds repeatable `--target frontend\|static\|tauri\|backend\|all\|<triple>`, SPA export flags `--entry`, `--api-base-url`, and `--asset-base-url` (for `--target static\|tauri`), `--profile debug\|release`, `--standalone`, `--onefile`, `--tauri-sidecar`, `--archive`, `--prefetch`, `--offline`, `--no-pypi`, `--runtime-archive`, `--runtime-sha256`, repeatable `--wheels-dir`, `--requirements-lock`, `--server-binary`, `--server-sha256`, repeatable `--runtime`, `--runtime-path`, `--assets-cmd`, and `--assets-mount`, `--entry-kind auto\|server\|command`, `--sign-mode auto\|adhoc\|sign\|none`, `--sign-identity`, `--compile-bytecode none\|checked-hash\|unchecked-hash`, `--skip-compat-check`, `--compression gzip\|zstd`, `--compression-level`, `--python-size full\|standard\|minimal`, `--min-macos`, `--lockfile`, `--no-lock`, `--extra`, `--all-extras`, `--group`, `--cache-dir`, `--include-agent-skills`, `--entrypoint`, `--python-version`, `--output`, and `--project-dir` via `BuildOrchestrator`, `export_tauri_spa`, `StandaloneBuilder`, and `OnefileBuilder` (`vacpack>=0.3.0`). |
| `vtb doctor` | [`cli/doctor.py`](../../../../../python/vertebra/cli/doctor.py) | Runs static `FrontendDoctor` checks (build config, Tauri target, lockfile/runtime alignment, build manifest, protected metadata, SSR bundle, codegen freshness) by default without importing user code. When `--app` is passed, also runs `validate_mcp_readiness` and zero-network chat bot verification (`Slack`/`Discord`/`Google Chat`). Supports `--project-dir`, `@app_options`, `--strict`, and `--json`. |
| `vtb init` | [`cli/init.py`](../../../../../python/vertebra/cli/init.py)[^src-cli-init-py-2] | Scaffolds a new Vertebra project layout (`--template default\|web` via `click.Choice`, `--db none\|sqlite\|postgres\|mysql\|duckdb`), emitting `requires-python = ">=3.12"`, `dependencies = ["vertebra-server"]`, `[tool.uv] package = false`, `.gitignore`, `tests/test_app.py`, and a runnable `web` template using `StaticFilesPlugin`. |
| `vtb info` | [`cli/inspect_cmd.py`](../../../../../python/vertebra/cli/inspect_cmd.py)[^src-cli-inspect-cmd-py] | Displays resolved application path, application type (`Vertebra` or host framework), Vertebra and Python versions, debug flag, route and mount counts, and registered plugins with protocol tags; supports `--json`. |
| `vtb routes` | [`cli/inspect_cmd.py`](../../../../../python/vertebra/cli/inspect_cmd.py) | Lists application routes with case-insensitive `--method` and `--tag` filters, `--format [table\|tree\|json]` (default `table`), `--json`, and `--security` (compiled auth policy, modes/transports, CSRF status, guards, and excluded-with-guards warning). |
| `vtb schema` | [`cli/inspect_cmd.py`](../../../../../python/vertebra/cli/inspect_cmd.py)[^src-cli-inspect-schema-py] | Exports OpenAPI (`--type openapi`), AsyncAPI (`--type asyncapi`), or MCP tool specs (`--type mcp`, supporting `--compact`, `--strict-bounds`, and positive integer `--max-spec-bytes` to reject oversized UTF-8 specs) as `--format json\|yaml` to stdout or `--output <path>`. Selecting `--format yaml` lazily imports optional `pyyaml` (`import_optional("yaml")`) and raises `CLIError` with an install hint (`uv add pyyaml`) when absent. |
| `vtb shell` | [`cli/inspect_cmd.py`](../../../../../python/vertebra/cli/inspect_cmd.py) | Starts an interactive Python shell with the resolved application loaded, automatically entering `app.app_context()` and loading `make_shell_context()` for Flask apps. |
| `vtb convert <PATH>` | [`cli/convert.py`](../../../../../python/vertebra/cli/convert.py) | Source-span-preserving AST codemod (`--from litestar` default, `--dry-run`, `--diff`, `--in-place`, `--output`, `--exclude`, `--json`, `--strict`). |
| `vtb js <subcmd>` | [`cli/js.py`](../../../../../python/vertebra/cli/js.py)[^src-cli-js-py] | Frontend toolchain subcommands: `add`, `remove`, `list`, `install`, `generate-types` (`--output`, repeatable `--target`/`-t`), `typecheck`, `test`, and `exec`. |
| `vtb ai <subcmd>` | [`cli/ai/__init__.py`](../../../../../python/vertebra/cli/ai/__init__.py)[^src-cli-ai-py] | Flattened verb-oriented agent commands: `inspect` (`--app`\|`--url`, `--only mcp\|a2a\|acp\|bots`, `--protocol auto\|mcp\|a2a`), `call <TOOL_NAME>` (`--app`\|`--url`, `--args`), `send <MESSAGE>` (`--app`\|`--url`\|`--command` dispatching A2A HTTP/local or ACP WebSocket/subprocess), `bridge <URL>` (unified MCP/ACP stdio relay with `OidcTokenSource`), `install` (Claude/Cursor/Gemini/VS Code JSON config), `export [APP]` ([`cli/ai/__init__.py`](../../../../../python/vertebra/cli/ai/__init__.py)[^src-cli-ai-export-py]: `--target aistudio\|skills`, repeatable `--exclude-skill` for `--target skills` requiring a directory `--out`, `--runtime python\|web`, `--out`, `--mocks / --no-mocks`, `--force`, `--json`), and `models list\|pull\|stage\|warm`. |
| `vtb queues <subcmd>` | [`cli/queues.py`](../../../../../python/vertebra/cli/queues.py) | Background queue operations: `status`, `list` (with `--dlq` for dead-letter entries), `inspect`, `cancel`, `retry` (with `--dlq` to replay dead-letter entries), and `purge`. |
| Worker execution (`cli/workers.py`) | [`cli/workers.py`](../../../../../python/vertebra/cli/workers.py)[^src-cli-workers-py] | Internal `execute_worker_cli` helper invoked by `vtb run APP --worker-only` and `vtb run APP --oneshot-job NAME --payload JSON` to run [`WorkerRunner`](../server/worker-lanes.md) lanes (`--queues`, `--concurrency`, `--lane-concurrency`, `--drain-timeout`, `--health-host`/`--health-port`) with `ZPagesRegistry` loop registration and optional `EventLoopRecorder` lag sampling (`VERTEBRA_LOOP_TELEMETRY`). |

## 2. CLI Design Rules (`PY-15`)

Keep the `vtb` surface compact and predictable when adding new capabilities:

1. **Extend existing top-level commands before adding new ones**:
   - Runtime execution modes belong on `vtb run` and `vtb dev` via flags (`--worker-only`, `--oneshot-job`, `--stdio`, `--bots-only`, `--no-bots`), never under separate runner groups.
   - Validation and readiness checks belong on `vtb doctor` (static checks by default, app checks behind `--app`).
   - Route and policy views belong on `vtb routes`; schema exports belong on `vtb schema`; frontend, static, Tauri, and packaging builds belong on `vtb build`; interactive REPLs belong on `vtb shell`.
2. **No single-command subgroups**: every Click group must contain at least two distinct subcommands. Use a direct command with a selector flag (`--from`, `--target`, `--type`) instead of a one-item subgroup.
3. **Shallow hierarchy**: avoid nested subgroups beyond two levels (`vtb <group> <command>`) unless a cohesive resource requires three or more distinct lifecycle operations (`vtb ai models` is the only nested subgroup).
4. **No framework-named top-level groups**: host frameworks (Litestar, FastAPI, Starlette, Flask, Django) integrate through `VertebraEnv` app discovery and `VertebraExtensionGroup` dynamic plugin/command mounting rather than per-framework groups such as `vtb flask`.

## 3. Pluggable CLI Extension System, Theme & Logging

- **Entry-Point, Host-Framework & App Plugin Discovery ([`plugin_registry.py`](../../../../../python/vertebra/cli/plugin_registry.py)[^src-cli-plugin-registry-py], [`supervisor/integration.py`](../../../../../python/vertebra/supervisor/integration.py)[^src-supervisor-integration-py])**: `VertebraGroup` sets `VertebraGroup.group_class = VertebraGroup` so nested subgroups inherit callback injection (`_inject_cli_args` injecting `app`, `env: VertebraEnv`, and `ctx`). `VertebraExtensionGroup` loads built-in subcommands lazily on demand, defers `VertebraEnv.from_env()` and user-application imports on non-launch commands (`--help`, `init`, `doctor` without `--app`, `convert`, `js`, `build` static targets), isolates discovered plugin commands per Click context, and resolves `VertebraEnv` across positional `APP`, `--app`, `VERTEBRA_APP`, `LITESTAR_APP`, `FLASK_APP`, `pyproject.toml` (`[tool.vertebra|vtb|litestar|flask].app`), `.py` file targets (rolling back `sys.modules` on failed exec), defaulted or Flask `ScriptInfo` factories, and autodiscovery. Host-framework attachment (`ensure_vertebra_integration`), server lifespan entry (`enter_app_server_lifespan`), and `EXIT_STARTUP_FAILURE` (`78`) live in [`supervisor/integration.py`](../../../../../python/vertebra/supervisor/integration.py)[^src-supervisor-integration-py] below `vertebra.cli` (re-exported by `plugin_registry.py`) so worker processes and supervisors resolve apps and attach `VertebraPlugin` onto Litestar, FastAPI, Starlette, Django, and Flask apps without importing `click` or `vertebra.cli`. `VertebraExtensionGroup` dynamically exposes Flask `app.cli` and Blueprint commands per context wrapped in `app.app_context()` without shadowing built-in commands, loads `vertebra.cli` entry-point commands once per group, and invokes `CLIPluginProtocol.on_cli_init(cli)`.
- **ANSI Theme, Logging & Errors ([`theme.py`](../../../../../python/vertebra/cli/theme.py)[^src-cli-theme-py], [`telemetry/logging_setup.py`](../../../../../python/vertebra/telemetry/logging_setup.py)[^src-telemetry-logging-setup-py], [`errors.py`](../../../../../python/vertebra/cli/errors.py)[^src-cli-errors-py])**: `Console` (`console`) resolves `sys.stderr` dynamically on each write with zero third-party dependencies (honoring `NO_COLOR`, `TERM=dumb`, `FORCE_COLOR`, and Click `CliRunner` stream redirection), providing `ansi_style`, `strip_ansi`, `format_table`, a lightweight TTY spinner (`console.status`), and `register_startup_block` / `register_shutdown_block`. [`telemetry/logging_setup.py`](../../../../../python/vertebra/telemetry/logging_setup.py)[^src-telemetry-logging-setup-py] sits below `vertebra.cli` so workers configure logging without importing `click`: `DevFormatter` renders ANSI development lines with optional `tracebacks_show_locals`, `StructuredFormatter` writes plain-text structured lines with `extra=` `key=value` pairs and plain `exc_info` tracebacks and `stack_info`, `JsonFormatter` emits `ts`, `level`, `logger`, `msg`, optional `exception` and `stack_info`, extra attributes, and request context fields `request_id`, `method`, `path`, `trace_id`, and `span_id`, `configure_logging(..., mode="dev", log_format="auto", tracebacks_show_locals=False, preserve_user_handlers=False)` installs the root handler for `auto`, `plain`, `json`, or `pretty`, and `configure_logging_from_env(preserve_user_handlers=True)` applies `VERTEBRA_LOG_LEVEL`, `VERTEBRA_LOG_FORMAT`, `VERTEBRA_DEV`, and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` in worker processes. `CLIError` / `ConfigResolverError` provide structured ANSI error output alongside exit codes (`EXIT_SUCCESS = 0`, `EXIT_USER_ERROR = 1`, `EXIT_CONFIG_ERROR = 2`, `EXIT_STARTUP_FAILURE = 78`, `EXIT_INTERNAL_ERROR = 99`). [`banner.py`](../../../../../python/vertebra/cli/banner.py)[^src-cli-banner-py] defines `StartupSummary`, `inspect_app_summary`, `render_startup_summary`, `render_banner`, and `render_shutdown`. YAML support (`pyyaml`) stays lazy across optional YAML paths (`vtb schema --format yaml`, MCP skill frontmatter, and YAML test fixtures) rather than an eager CLI dependency.

[^src-cli-init-py]: `python/vertebra/cli/__init__.py` — Python implementation module (python/vertebra/cli/__init__.py).
[^src-cli-banner-py]: `python/vertebra/cli/banner.py` — Python implementation module (python/vertebra/cli/banner.py).
[^src-cli-run-py]: `python/vertebra/cli/run.py` — Python implementation module (python/vertebra/cli/run.py).
[^src-cli-launch-py]: `python/vertebra/cli/launch.py` — Python implementation module (python/vertebra/cli/launch.py).
[^src-cli-dev-py]: `python/vertebra/cli/dev.py` — Python implementation module (python/vertebra/cli/dev.py).
[^src-cli-build-py]: `python/vertebra/cli/build.py` — Python implementation module (python/vertebra/cli/build.py).
[^src-cli-init-py-2]: `python/vertebra/cli/init.py` — Python implementation module (python/vertebra/cli/init.py).
[^src-cli-inspect-cmd-py]: `python/vertebra/cli/inspect_cmd.py` — Python implementation module (python/vertebra/cli/inspect_cmd.py).
[^src-cli-js-py]: `python/vertebra/cli/js.py` — Python implementation module (python/vertebra/cli/js.py).
[^src-cli-ai-py]: `python/vertebra/cli/ai/__init__.py` — Python implementation package (`python/vertebra/cli/ai/{__init__,_helpers,inspect,send,models}.py`).
[^src-cli-workers-py]: `python/vertebra/cli/workers.py` — Python implementation module (python/vertebra/cli/workers.py).
[^src-cli-plugin-registry-py]: `python/vertebra/cli/plugin_registry.py` — Python implementation module (python/vertebra/cli/plugin_registry.py).
[^src-cli-theme-py]: `python/vertebra/cli/theme.py` — Zero-dependency ANSI console and table theme utilities.
[^src-telemetry-logging-setup-py]: `python/vertebra/telemetry/logging_setup.py` — Zero-dependency logging configuration and formatters (`DevFormatter`, `StructuredFormatter`, `JsonFormatter`, `configure_logging`, `configure_logging_from_env`).
[^src-supervisor-integration-py]: `python/vertebra/supervisor/integration.py` — Host-framework integration (`ensure_vertebra_integration`, `enter_app_server_lifespan`, `EXIT_STARTUP_FAILURE`).
[^src-cli-errors-py]: `python/vertebra/cli/errors.py` — Python implementation module (python/vertebra/cli/errors.py).
[^src-pyproject-toml]: `pyproject.toml` — Root `vertebra-core` manifest (slim runtime without the `vtb` console script).
[^src-server-pyproject-toml]: `crates/vertebra-http/pyproject.toml` — `vertebra-server` manifest declaring `bindings = "bin"`, `click>=8.1`, `vertebra/cli/**`, and 16 mirrored companion extras (shipping the `vtb` launcher binary in `.data/scripts/`).
[^src-cli-ai-export-py]: `python/vertebra/cli/ai/__init__.py::export` — `vtb ai export` command supporting `aistudio` and `skills` archive targets.
[^src-cli-inspect-schema-py]: `python/vertebra/cli/inspect_cmd.py::schema` — `vtb schema` command supporting `--type mcp` and `--max-spec-bytes`.
