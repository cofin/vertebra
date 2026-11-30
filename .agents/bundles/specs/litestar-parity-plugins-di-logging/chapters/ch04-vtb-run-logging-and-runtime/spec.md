---
type: Chapter
flow_id: litestar-parity-plugins-di-logging
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Unified vtb run Logging and Rust Runtime Diagnostics"
description: "Unify Python CLI, worker, telemetry, Rust tracing, stderr access logging, startup diagnostics, and PyO3 exception traceback propagation across vtb run and vtb dev."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-vertebra-app-plugins-and-cli
  - ch03-exceptions-and-problem-details
replan_trigger: null
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: 6d7a52db
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
tags:
  - logging
  - cli
  - runtime
  - rust
  - pyo3
  - telemetry
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
  - id: vtb-cli-logging
    resource: src/py/vertebra/cli/_logging.py::configure_logging
    title: "CLI logging formatters and root logger configuration"
  - id: vtb-cli-launch
    resource: src/py/vertebra/cli/_launch.py::ServerLaunchEnv
    title: "CLI launch environment assembly and pyproject config loading"
  - id: vtb-cli-run
    resource: src/py/vertebra/cli/run.py::run
    title: "vtb run entrypoint and supervisor launch"
  - id: vtb-cli-dev
    resource: src/py/vertebra/cli/dev.py::dev
    title: "vtb dev entrypoint and HMR supervisor launch"
  - id: vtb-cli-banner
    resource: src/py/vertebra/cli/banner/renderer.py::render_banner
    title: "CLI startup banner and shutdown renderer"
  - id: vtb-telemetry-logger
    resource: src/py/vertebra/telemetry/logger.py::LoggingConfig
    title: "Non-blocking Rust-backed LogSink, LogHandler, and LoggingConfig"
  - id: vtb-sup-worker
    resource: src/py/vertebra/supervisor/_worker.py::main
    title: "SHM and inprocess Python worker subprocess entrypoint"
  - id: vtb-server-worker
    resource: src/py/vertebra/server/worker.py::Worker
    title: "Worker loop startup and mount lifespan handling"
  - id: vtb-http-main
    resource: src/rs/vertebra-http/src/main.rs::main
    title: "Rust vertebra-server entrypoint, tracing init, and embedded workers"
  - id: vtb-http-config
    resource: src/rs/vertebra-http/src/config.rs::ServerConfig
    title: "Rust server environment configuration"
  - id: vtb-http-access-log
    resource: src/rs/vertebra-http/src/access_log.rs::AccessLogger
    title: "Zero-GIL compiled HTTP access logger"
  - id: vtb-py-asgi
    resource: src/rs/vertebra-py/src/asgi.rs::log_app_exception
    title: "PyO3 ASGI, RSGI, WSGI, and native unhandled exception logging"
---

# Unified `vtb run` Logging and Rust Runtime Diagnostics

<!-- truth: start -->
- Users running `vtb run` or `vtb dev` get unified diagnostics on `stderr`: plain Python tracebacks without boxed Rich panels, a compact startup summary, and colorized TTY access logs with `--no-access-log` opt-out. Startup failures emit one root-cause traceback with zero duplicate lifespan traces.[^research-dossier]
- `StructuredFormatter`, `JsonFormatter`, and `telemetry.LogHandler` preserve `exc_info` and `stack_info`; `configure_logging` defaults `rich_tracebacks=False` and adds `preserve_user_handlers: bool = False` plus `configure_logging_from_env()` so workers never clobber user root handlers.[^vtb-cli-logging][^vtb-telemetry-logger]
- `vtb run` and `vtb dev` expose `--log-format auto|plain|json|rich`, `--access-log`/`--no-access-log`, and `--access-log-format`. They read explicit `[tool.vertebra.logging]` keys via `read_pyproject_section`, propagate logging env vars through `ServerLaunchEnv`, and keep access logs enabled over `vtb dev`'s TUI `stderr` pipe.[^vtb-cli-launch][^vtb-cli-run][^vtb-cli-dev]
- `src/rs/vertebra-http/src/main.rs` maps `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` to `tracing_subscriber` on `stderr` when `RUST_LOG` is unset, initializes Python logging in embedded workers with `preserve_user_handlers=True`, and returns `ExitCode` `78` on startup failures.[^vtb-http-main]
- `AccessLogger::new` writes to `stderr`, adds `AccessLogFormat::Tty { color }`, and `ServerConfig::from_env` enables TTY access logs by default with `VERTEBRA_ACCESS_LOG=0` opt-out.[^vtb-http-access-log][^vtb-http-config]
- `src/rs/vertebra-py/src/asgi.rs::log_app_exception` passes full Python `exc_info=(type, value, tb)` tuples plus request `method`, `path`, and `request_id` across ASGI, RSGI, WSGI (including pool submit failures), and native dispatch boundaries.[^vtb-py-asgi]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Scope & Non-Goals

This chapter closes `REQ-10` and `REQ-11` from the root specification by unifying logging, access logs, startup summaries, and unhandled-exception tracebacks across Python CLI, Python workers, telemetry, Rust `vertebra-server`, and PyO3 protocol bridges.[^research-dossier]

In scope:
- Python formatting and worker bootstrap (`_logging.py`, `telemetry/logger.py`, `supervisor/_worker.py`, `server/worker.py`).
- CLI flags, `[tool.vertebra.logging]` propagation, and compact startup summaries (`_launch.py`, `banner/__init__.py`, `banner/renderer.py`, `errors.py`, `plugin_registry.py`, `run.py`, `dev.py`).
- Rust `tracing_subscriber` env mapping, `stderr` TTY-default `AccessLogger`, embedded Python logging bootstrap, and clean `ExitCode` `78` startup failure handling (`vertebra-http/Cargo.toml`, `access_log.rs`, `config.rs`, `main.rs`).
- Full Python `exc_info` tuples and request context in PyO3 `log_app_exception` across ASGI, RSGI, WSGI, and native runners (`vertebra-py/src/asgi.rs`, `rsgi/http.rs`, `wsgi/pool.rs`, `wsgi/runner.rs`).
- Synchronizing user docs and OKF knowledge chapters for CLI, telemetry, server workers, and Rust HTTP runtime.

Out of scope:
- `App` to `Vertebra` rename, `AppConfig`, plugins, and CLI command discovery (owned by `ch01-vertebra-app-plugins-and-cli`).
- DI engine overhaul and parameter markers (owned by `ch02-litestar3-di-and-params`).
- `HTTPException`, `exception_handlers`, `ProblemDetailsPlugin`, and native hot-path catch blocks in `_dispatch.py` / `worker.py` (owned by `ch03-exceptions-and-problem-details`).

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Python CLI & telemetry formatters | `src/py/vertebra/cli/_logging.py::StructuredFormatter`, `src/py/vertebra/telemetry/logger.py::LogHandler` | In-process stdlib `logging` and `msgspec` JSON encoding; zero external I/O. |
| CLI launch env & startup banner | `src/py/vertebra/cli/_launch.py::ServerLaunchEnv`, `src/py/vertebra/cli/banner/renderer.py::render_banner`, `src/py/vertebra/cli/run.py::run`, `src/py/vertebra/cli/dev.py::dev` | Click command parsing, `pyproject.toml` reading, and `stderr` console rendering. |
| Worker logging & startup errors | `src/py/vertebra/supervisor/_worker.py::main`, `src/py/vertebra/server/worker.py::Worker` | Process startup boundary and `WorkerStartupError` exit code `78` contract. |
| Rust server & access logger | `src/rs/vertebra-http/Cargo.toml`, `src/rs/vertebra-http/src/access_log.rs::AccessLogger`, `src/rs/vertebra-http/src/config.rs::ServerConfig`, `src/rs/vertebra-http/src/main.rs::main` | Rust `tracing_subscriber` init, `AsyncLogCore` `stderr` sink, and embedded PyO3 worker bootstrap. |
| PyO3 protocol exception bridge | `src/rs/vertebra-py/src/asgi.rs::log_app_exception`, `src/rs/vertebra-py/src/rsgi/http.rs`, `src/rs/vertebra-py/src/wsgi/pool.rs`, `src/rs/vertebra-py/src/wsgi/runner.rs` | PyO3 FFI boundary into stdlib `logging.getLogger("vertebra.server")`. |

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

- **R1 (Python Formatter & Telemetry Traceback Preservation)**: `StructuredFormatter.format` appends `self.formatException(record.exc_info)` and `self.formatStack(record.stack_info)` in plain Python format. `JsonFormatter.format` adds `stack_info` and optional `request_id`/`method`/`path`/`trace_id`/`span_id` extra fields. `configure_logging` defaults `rich_tracebacks=False`, adds `preserve_user_handlers: bool = False`, and exports `configure_logging_from_env`. `telemetry.LogHandler.emit` attaches formatted `"exception"` and `"stack_info"` fields, and `LoggingConfig.from_pyproject` supports `log_format` without breaking defaults.[^vtb-cli-logging][^vtb-telemetry-logger]
- **R2 (Launch Env & Compact Startup Summary)**: `ServerLaunchEnv` defaults `log_level: str | None = None`, `log_format: str | None = None`, `access_log: bool | None = None`, and `access_log_format: str | None = None`, preserving inherited `VERTEBRA_*` env when unset. `load_logging_pyproject_config` reads explicit `[tool.vertebra.logging]` keys via `read_pyproject_section` without importing `vertebra._vertebra`. `inspect_app_summary(app)` inspects a resolved app object, and `banner/__init__.py` re-exports `StartupSummary`, `inspect_app_summary`, and `render_startup_summary` alongside `render_banner`.[^vtb-cli-launch][^vtb-cli-banner]
- **R3 (`vtb run` & `vtb dev` Logging Wiring)**: Both commands expose `--log-format auto|plain|json|rich`, `--access-log / --no-access-log`, and `--access-log-format`, resolving CLI flag > `[tool.vertebra.logging]` > inherited `VERTEBRA_*` env > built-in defaults. Interactive `vtb dev` with TUI sets `VERTEBRA_ACCESS_LOG=1` and defaults `VERTEBRA_ACCESS_LOG_FORMAT=tty` over the piped `stderr`, while `vtb dev --verbose` passes `rich_tracebacks=True`. Both commands render `StartupSummary` after `enter_app_server_lifespan` resolves the app, pass `log_level` on `--worker-only`, and report parent lifespan failures once via `EXIT_STARTUP_FAILURE` (`78`) from `cli/errors.py`.[^vtb-cli-run][^vtb-cli-dev]
- **R4 (Worker Bootstrap & Single-Pass Startup Failures)**: `supervisor/_worker.py::main` imports the app first, then calls `configure_logging_from_env(preserve_user_handlers=True)` so module-level `logging.basicConfig()` or custom root handlers stay intact. `server/worker.py` removes all three pre-raise `logger.exception` calls (`rsgi_init`, `import`, `lifespan`), and `supervisor/_worker.py` reuses `EXIT_STARTUP_FAILURE` from `cli/errors.py` after logging one plain root-cause traceback.[^vtb-sup-worker][^vtb-server-worker]
- **R5 (Rust `stderr` Access Logger & TTY Default)**: `AccessLogger::new` defaults to `std::io::stderr()`. `AccessLogFormat::Tty { color: bool }` formats `INFO  GET /items 200 1.4ms` with ANSI status colors when `color` is true. `ServerConfig::apply_access_log_env` (invoked by `ServerConfig::from_env`) enables `Tty` access logs by default when `stderr` is a TTY (respecting `NO_COLOR`), supports `VERTEBRA_ACCESS_LOG=0` opt-out, `VERTEBRA_ACCESS_LOG=1` opt-in, `VERTEBRA_ACCESS_LOG_FORMAT`, and `VERTEBRA_LOG_FORMAT=json`. `vertebra-http/Cargo.toml` enables `tracing-subscriber` feature `"json"`.[^vtb-http-access-log][^vtb-http-config]
- **R6 (Rust `main.rs` Tracing, Embedded Worker Logging & Clean Exit 78)**: `main.rs` resolves `EnvFilter` from `RUST_LOG` when set. Otherwise it maps `VERTEBRA_LOG_LEVEL` (default `info` for `vertebra_http` and `vertebra_core`, `warn` for `hyper`, `h2`, `quinn`, `rustls`) and honors `VERTEBRA_LOG_FORMAT=json` via `.json()` on `stderr`. `run_server` calls `configure_logging_from_env(preserve_user_handlers=True)` once after app import. Embedded worker failure logging is guarded by `worker_failed.swap(true, Ordering::AcqRel)`, unwraps `WorkerStartupError.__cause__` with `(cause.get_type(), cause, cause.getattr("__traceback__")?)`, and `fn main() -> ExitCode` returns `vertebra_http::workers::EXIT_STARTUP_FAILURE`.[^vtb-http-main]
- **R7 (PyO3 `log_app_exception` Full `exc_info` & Request Context)**: `log_app_exception` is updated in place to accept `ctx: AppExceptionContext<'_>`. It passes `exc_info=(err.get_type(py), err.value(py), err.traceback(py))` and `extra` metadata (`method`, `path`, `request_id`) to `logging.getLogger("vertebra.server").error(...)` across ASGI, RSGI, WSGI (including `wsgi/pool.rs`), and native paths with zero happy-path allocation.[^vtb-py-asgi]
- **R8 (Documentation & OKF Knowledge Sync)**: Update user CLI, configuration, and telemetry docs plus OKF knowledge chapters (`cli.md`, `logging-tracing-and-genai.md`, `worker-and-protocols.md`, `server-and-dispatch.md`) to reflect all new flags, environment variables, `stderr` defaults, and traceback guarantees.

### Concrete Signature Contracts

#### Python Logging (`src/py/vertebra/cli/_logging.py` & `src/py/vertebra/telemetry/logger.py`)

```python
def configure_logging(
    *,
    level: str = "info",
    mode: str = "dev",
    log_format: str = "auto",
    tracebacks_show_locals: bool = False,
    rich_tracebacks: bool = False,
    preserve_user_handlers: bool = False,
) -> None: ...

def configure_logging_from_env(*, preserve_user_handlers: bool = True) -> None: ...
```

- When `preserve_user_handlers=True` and `any(not isinstance(h, logging.NullHandler) for h in root.handlers)`: return without clearing `root.handlers`, changing `root.level`, or attaching a duplicate handler.
- `StructuredFormatter.format` appends `record.exc_text` (via `self.formatException(record.exc_info)`) and `self.formatStack(record.stack_info)` separated by `\n`.
- `telemetry.LogHandler.emit` populates `payload["exception"]` when `record.exc_info` has an exception instance and `payload["stack_info"]` when `record.stack_info` is set.
- `LoggingConfig.from_pyproject` reads `log_format` from `[tool.vertebra.logging]` while preserving all existing defaults. CLI launch code reads explicit `[tool.vertebra.logging]` overrides through `load_logging_pyproject_config` (backed by `read_pyproject_section`) without importing `vertebra._vertebra`.

#### Startup Summary & Launch Environment (`src/py/vertebra/cli/_launch.py` & `banner/renderer.py`)

```python
class StartupSummary(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    app_path: str
    url: str
    mode: str = "serve"
    topology: str = "embedded"
    workers: int = 1
    threads: int = 1
    interface: str = "native"
    loop: str = "auto"
    route_count: int | None = None
    plugins: tuple[str, ...] = ()
```

- `ServerLaunchEnv` sets `log_level: str | None = None`, `log_format: str | None = None`, `access_log: bool | None = None`, and `access_log_format: str | None = None`.
  - `to_environ` preserves inherited `VERTEBRA_LOG_LEVEL` (default `"info"`) and `VERTEBRA_LOG_FORMAT` (default `"auto"`) when `None`.
  - When `self.access_log is True`: sets `VERTEBRA_ACCESS_LOG = "1"`; when `False`: sets `VERTEBRA_ACCESS_LOG = "0"`; when `None`: leaves inherited `VERTEBRA_ACCESS_LOG` untouched.
  - When `self.access_log_format`: sets `VERTEBRA_ACCESS_LOG_FORMAT = self.access_log_format`.
- `inspect_app_summary(app: Any)` inspects an already-resolved app object (returned via `enter_app_server_lifespan(..., on_app_resolved=...)`) with zero `import_app` inside `banner/renderer.py`.
- `render_banner(..., summary: StartupSummary | None = None, log_level: str = "info")`:
  - Returns without output when `log_level.lower() in {"warning", "warn", "error", "critical"}`.
  - On TTY: renders logo, URL/mode line, runtime metadata (`topology`, `workers`/`threads`, `interface`, `loop`, `route_count`, `plugins`), and startup blocks.
  - On non-TTY: if `summary is None`, returns without output (preserving existing tests); if `summary is not None`, calls `render_startup_summary(summary, vc=target)` writing a compact plain-text summary to `stderr`.

#### Rust Logging & PyO3 Bridge (`vertebra-http` & `vertebra-py`)

```rust
// src/rs/vertebra-http/src/access_log.rs
pub enum AccessLogFormat {
    Common,
    Combined,
    Json,
    Tty { color: bool },
    Custom(String),
}

// src/rs/vertebra-http/src/config.rs
impl ServerConfig {
    pub(crate) fn apply_access_log_env<F>(&mut self, stderr_is_tty: bool, no_color: bool, get_env: F)
    where F: Fn(&str) -> Option<String>;
}

// src/rs/vertebra-http/src/main.rs
fn build_rust_log_filter(rust_log: Option<&str>, vtb_level: Option<&str>) -> String;
fn resolve_rust_log_json(vtb_format: Option<&str>) -> bool;
fn main() -> std::process::ExitCode;

// src/rs/vertebra-py/src/asgi.rs
#[derive(Default, Clone, Copy)]
pub(crate) struct AppExceptionContext<'a> {
    pub method: Option<&'a str>,
    pub path: Option<&'a str>,
    pub request_id: Option<u64>,
}
pub(crate) fn log_app_exception(
    py: Python<'_>,
    protocol_label: &str,
    err: &PyErr,
    ctx: AppExceptionContext<'_>,
);
```

## 3. Documentation & OKF Knowledge Plan

- `[0/7 files documented]`
  - User docs (`ch04-vtb-run-logging-and-runtime:t08`): `docs/reference/cli.md`, `docs/getting-started/configuration.md`, `docs/reference/telemetry.md`.
  - OKF logging & runtime knowledge (`ch04-vtb-run-logging-and-runtime:t09`): `.agents/bundles/knowledge/domains/framework/cli.md`, `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md`, `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`, `.agents/bundles/knowledge/domains/http/server-and-dispatch.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Task | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| R1 (`REQ-10`) | `ch04-vtb-run-logging-and-runtime:t01` | `regression_tdd` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py -q` |
| R2 (`REQ-10`) | `ch04-vtb-run-logging-and-runtime:t02` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_banner.py -q` |
| R3 (`REQ-10`) | `ch04-vtb-run-logging-and-runtime:t03` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py -q` |
| R4 (`REQ-10`) | `ch04-vtb-run-logging-and-runtime:t04` | `regression_tdd` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_commands.py -k "worker" -q` |
| R5 (`REQ-11`) | `ch04-vtb-run-logging-and-runtime:t05` | `behavior_tdd` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http access_log` |
| R6 (`REQ-11`) | `ch04-vtb-run-logging-and-runtime:t06` | `integration_acceptance` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server` + `test_vertebra_server.py` |
| R7 (`REQ-11`) | `ch04-vtb-run-logging-and-runtime:t07` | `regression_tdd` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/server/test_wsgi.py -q` |
| R8 (`REQ-10`, `REQ-11`) | `ch04-vtb-run-logging-and-runtime:t08`, `t09` | `documentation_validation` | `make docs && make review-check` |

## 5. Implementation Plan

- [x] [448f508] t01 — Fix Python StructuredFormatter, JsonFormatter, configure_logging, and telemetry.LogHandler tracebacks (tasks/t01-python-formatters-and-telemetry-tracebacks.md)
- [x] [448f508] t02 — Extend ServerLaunchEnv logging propagation and StartupSummary banner renderer (tasks/t02-launch-env-and-banner-summary.md)
- [x] [448f508] t03 — Wire CLI logging flags, pyproject overrides, and startup summary in vtb run and vtb dev (tasks/t03-vtb-run-and-dev-logging-wiring.md)
- [x] [448f508] t04 — Bootstrap Python worker logging and deduplicate startup failure diagnostics (tasks/t04-worker-logging-bootstrap-and-startup-errors.md)
- [x] [448f508] t05 — Align Rust AccessLogger to stderr with TTY-default colorized formatting and env config (tasks/t05-rust-access-logger-and-server-logging.md)
- [x] [448f508] t06 — Map VERTEBRA_LOG_LEVEL and VERTEBRA_LOG_FORMAT in Rust main.rs, bootstrap embedded worker logging, and exit 78 cleanly (tasks/t06-rust-main-tracing-embedded-worker-and-exit78.md)
- [x] [448f508] t07 — Pass full Python exc_info tuples and request context in PyO3 log_app_exception (tasks/t07-pyo3-log-app-exception-exc-info.md)
- [x] [448f508] t08 — Update user CLI, configuration, and telemetry documentation for unified logging (tasks/t08-user-logging-docs.md)
- [x] [6d7a52d] t09 — Update OKF CLI, telemetry, server worker, and Rust HTTP knowledge chapters (tasks/t09-okf-logging-and-runtime-knowledge.md)
- **Chapter Recovery Checkpoint**: `make dev && make lint-all && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http && uv run --no-sync pytest src/py/tests/unit/cli/ src/py/tests/unit/telemetry/test_telemetry_and_platform.py src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/server/test_wsgi.py -q`

## 6. Current State & Remaining Plan Snapshot

- Chapter state: `planned` (`planning_status: complete`, `plan_revision: 1`, `plan_commit: a62dae6`).
- Completed tasks: `0 / 9`.
- Active task: `ch04-vtb-run-logging-and-runtime:t01` (Step 1 ready in parallel: `t01`, `t02`, `t05`, `t07`).
- Remaining steps:
  1. Step 1: `t01`, `t02`, `t05`, `t07` (separate Python CLI/telemetry, launch/banner, `vertebra-http`, and `vertebra-py` files).
  2. Step 2: `t03` (after `t01`, `t02`).
  3. Step 3: `t04` (after `t01`, `t03`).
  4. Step 4: `t06` (after `t01`, `t03`, `t04`, `t05`).
  5. Step 5: `t08`, `t09` (user documentation and merged OKF knowledge sync).
- Last reviewed commit: none.

[^research-dossier]: `.agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md`
[^vtb-cli-logging]: `src/py/vertebra/cli/_logging.py::configure_logging`
[^vtb-cli-launch]: `src/py/vertebra/cli/_launch.py::ServerLaunchEnv`
[^vtb-cli-run]: `src/py/vertebra/cli/run.py::run`
[^vtb-cli-dev]: `src/py/vertebra/cli/dev.py::dev`
[^vtb-cli-banner]: `src/py/vertebra/cli/banner/renderer.py::render_banner`
[^vtb-telemetry-logger]: `src/py/vertebra/telemetry/logger.py::LoggingConfig`
[^vtb-sup-worker]: `src/py/vertebra/supervisor/_worker.py::main`
[^vtb-server-worker]: `src/py/vertebra/server/worker.py::Worker`
[^vtb-http-main]: `src/rs/vertebra-http/src/main.rs::main`
[^vtb-http-config]: `src/rs/vertebra-http/src/config.rs::ServerConfig`
[^vtb-http-access-log]: `src/rs/vertebra-http/src/access_log.rs::AccessLogger`
[^vtb-py-asgi]: `src/rs/vertebra-py/src/asgi.rs::log_app_exception`
