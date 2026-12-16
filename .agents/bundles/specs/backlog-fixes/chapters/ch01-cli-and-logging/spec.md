---
type: Spec
flow_id: backlog-fixes
parent_flow: backlog-fixes
chapter_id: ch01-cli-and-logging
title: "CLI and Logging Hardening"
description: "Resolve backlog issues #436-#441 across CLI logging formatters, config validation, LogHandler format fidelity, worker/native error record context, startup diagnostics, and logging test/doc coverage."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch01-cli-and-logging
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: 376eb7ec5
created_at: "2026-12-15T22:25:00Z"
tags:
  - cli
  - logging
  - telemetry
  - diagnostics
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-fixes/spec.md"
    title: "Backlog Fixes Stacked PR Suite Root Specification"
  - id: cli-logging
    resource: "repo:src/py/vertebra/cli/logging_setup.py::configure_logging"
    title: "CLI formatters and root logger configuration"
  - id: telemetry-logger
    resource: "repo:src/py/vertebra/telemetry/logger.py::LogHandler"
    title: "Telemetry LoggingConfig and non-blocking LogHandler"
  - id: cli-launch
    resource: "repo:src/py/vertebra/cli/launch.py::load_logging_pyproject_config"
    title: "CLI launch environment and pyproject logging loader"
  - id: cli-plugin-registry
    resource: "repo:src/py/vertebra/cli/plugin_registry.py::enter_app_server_lifespan"
    title: "Parent-process lifespan entry and app loading"
  - id: cli-banner
    resource: "repo:src/py/vertebra/cli/banner/renderer.py::StartupSummary"
    title: "Startup banner and StartupSummary renderer"
  - id: pyo3-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::log_app_exception"
    title: "PyO3 protocol and native exception logging"
  - id: rust-main
    resource: "repo:src/rs/vertebra-http/src/main.rs::init_tracing"
    title: "Rust server tracing and embedded worker logging"
  - id: cli-docs-gen
    resource: "repo:tools/docs/generate_cli_docs.py::_format_default"
    title: "Click CLI reference Markdown generator"
---

# Chapter 01: CLI and Logging Hardening

<!-- truth: start -->
- Resolves issues `#436`, `#437`, `#438`, `#439`, `#440`, and `#441` in one stacked PR scoped strictly to CLI, telemetry logging, PyO3/server error logging, and CLI reference docs (`ch12` owns shared `AGENTS.md`, `CHANGELOG.md`, and OKF limitation chapters)[^root-spec].
- `StructuredFormatter`, `JsonFormatter`, `RichHandler`, and `telemetry.LogHandler` preserve non-`None` user `extra=` fields without overwriting reserved record keys (`ts`, `timestamp`, `level`, `logger`, `msg`, `message`, `exception`, `stack_info`, `trace_id`, `span_id`)[^cli-logging][^telemetry-logger].
- Logging configuration parsing in `load_logging_pyproject_config`, `LoggingConfig.from_pyproject`, `ServerLaunchEnv`, `configure_logging`, and `configure_logging_from_env` parses boolean tokens strictly (`"false"` evaluates to `False`), reads `VERTEBRA_RICH_TRACEBACKS` and `VERTEBRA_TRACEBACKS_SHOW_LOCALS`, maps `"trace"` to `TRACE_LEVEL = 5` (`logging.addLevelName(5, "TRACE")` registered once in `telemetry/logger.py`), and rejects unsupported `format` or `level` values with `EXIT_CONFIG_ERROR` in CLI entrypoints[^cli-launch][^cli-logging][^telemetry-logger].
- `LogHandler` honors `log_format` (`json` vs `plain`/`text`), `configure_logging(preserve_user_handlers=True)` respects handlers attached to named application loggers as well as the root logger while ignoring `NullHandler`, `_pytest`, and internal `vertebra.*` collectors, and `LoggingConfig.configure_stdlib` aligns root level and format handling[^cli-logging][^telemetry-logger].
- PyO3 protocol finalizers (`StreamDone`, `ResponseStream`, `Native`, `wsgi/pool.rs`) and `vertebra-http` (`main.rs`) emit complete request context (`request_id`, `method`, `path`) and valid structured JSON error lines when `VERTEBRA_LOG_FORMAT=json`[^pyo3-finalize][^rust-main].
- App import and factory failures surface concise root-cause diagnostics and non-zero exit codes across `vtb run`, `vtb dev`, and `execute_worker_cli`, while `StartupSummary` and `generate_cli_docs` report accurate worker-only metadata, route counts, and tri-state flag defaults[^cli-plugin-registry][^cli-banner][^cli-docs-gen].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Issue Mapping

This chapter addresses the six CLI and logging issues assigned to `ch01-cli-and-logging` in the `backlog-fixes` stack[^root-spec]:

- **`#436`**: Preserve user-supplied `extra=` fields across `StructuredFormatter`, `JsonFormatter`, `RichHandler`, and `telemetry.LogHandler` without clobbering reserved fields[^cli-logging][^telemetry-logger].
- **`#437`**: Parse boolean strings strictly (`"false"` -> `False`), read `VERTEBRA_RICH_TRACEBACKS` and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` from env, and validate `format` and `level` across `pyproject.toml`, env, and CLI flags[^cli-launch][^cli-logging][^telemetry-logger].
- **`#438`**: Make `LogHandler` and `LoggingConfig.configure_stdlib` honor `log_format`, preserve user handlers on named loggers as well as the root logger, and apply root logger levels consistently[^cli-logging][^telemetry-logger].
- **`#439`**: Populate missing `request_id`, `method`, and `path` context on `ProtocolFinalizer::StreamDone`, `ResponseStream`, and `wsgi/pool.rs` unhandled exception logs, and emit structured `tracing::error` records instead of raw stderr `eprintln` output in `vertebra-http`[^pyo3-finalize][^rust-main].
- **`#440`**: Surface concise root-cause errors and consistent non-zero exit codes (`78` for startup/import failures, `2` for config errors) across `enter_app_server_lifespan`, `vtb run`, `vtb dev`, and `execute_worker_cli`, and emit complete `StartupSummary` metadata including `--worker-only` and `inspect_app_summary` route counts[^cli-plugin-registry][^cli-banner].
- **`#441`**: Close unit test gaps (Rich `rich_tracebacks=False` rendering, `vtb dev` Rich startup failure output) and fix `generate_cli_docs` tri-state flag default rendering (`-` instead of `False`) plus `docs/getting-started/configuration.md` logging defaults[^cli-docs-gen].

### 1.2 Coordination & File Ownership

- No task in `ch01` edits `CHANGELOG.md`, `AGENTS.md`, or `.agents/bundles/knowledge/**` (owned by `ch12-packaging-and-docs`).
- Tasks touching shared files (`cli/logging_setup.py`, `telemetry/logger.py`, `test_cli_logging.py`, `test_logger.py`, `cli/run.py`, `test_cli_dev.py`, `test_cli_commands.py`) are ordered sequentially via `depends_on` so no two ready tasks edit the same file concurrently.
- Issues `#439` and `#440` span distinct Rust crates or 5 source modules, so each is split into two sequential tasks keeping every task at `<= 3` source files and `<= 250` LOC.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C1.R1`..`C1.R6`)

- **`C1.R1` (`#436` -> `ch01:t01`)**: Add a shared `extra=` extraction helper excluding standard `LogRecord` attributes and reserved payload keys. Emit `extra=` fields as JSON keys in `JsonFormatter` and `LogHandler`, and as `key=value` pairs in `StructuredFormatter` and `RichHandler`[^cli-logging][^telemetry-logger].
- **`C1.R2` (`#437` -> `ch01:t02`)**: Replace raw `bool(...)` calls in `load_logging_pyproject_config` and `LoggingConfig.from_pyproject` with strict boolean coercion (`true`/`false`/`1`/`0`/`yes`/`no`/`on`/`off` plus Python `bool`). Read `VERTEBRA_RICH_TRACEBACKS` and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` in `configure_logging_from_env`. Import `TRACE_LEVEL` (`5`) from `telemetry/logger.py` in `cli/logging_setup.py`, raise `CLIError(..., exit_code=EXIT_CONFIG_ERROR)` from `load_logging_pyproject_config`, and validate `log_format` (`auto`, `plain`, `json`, `rich`) and `level` (`trace`, `debug`, `info`, `warn`, `warning`, `error`, `critical`) across `pyproject.toml`, env, `ServerLaunchEnv`, `configure_logging`, and `LoggingConfig`[^cli-launch][^cli-logging][^telemetry-logger].
- **`C1.R3` (`#438` -> `ch01:t03`)**: Register `TRACE_LEVEL = 5` via `logging.addLevelName(5, "TRACE")` once in `telemetry/logger.py`. Add `log_format` support to `LogHandler` (`json` vs `plain`/`text`, resolving `auto` via `json_format`) and wire it in `LoggingConfig.configure_stdlib`. Inspect named application loggers in `logging.Logger.manager.loggerDict` alongside root handlers when `preserve_user_handlers=True` while ignoring `NullHandler`, `_pytest`, and internal `vertebra.*` collectors[^cli-logging][^telemetry-logger].
- **`C1.R4` (`#439` -> `ch01:t04`, `ch01:t05`)**: Preserve `request_id`, `method`, and `path` on `ProtocolFinalizer::StreamDone` (updating `SteppedCoroutine::__traverse__`), `ResponseStream` inline errors, and `wsgi/pool.rs` submission failures in `vertebra-py`[^pyo3-finalize]. Replace bare `eprintln` error printing in `vertebra-http` `main.rs` with `tracing::error` and verify structured JSON/worker log output[^rust-main].
- **`C1.R5` (`#440` -> `ch01:t06`, `ch01:t07`)**: Propagate `resolve_app` errors out of `enter_app_server_lifespan` so `vtb run`, `vtb run --stdio`, and `vtb dev` emit concise root-cause diagnostics and exit `78`; wrap `resolve_logging_options`/`configure_logging` in `run.py` and `dev.py` plus `--config` loading errors in `run.py` to exit `EXIT_CONFIG_ERROR` (`2`); catch import, factory, and `enter_app_server_lifespan` startup exceptions in `execute_worker_cli` and return `EXIT_STARTUP_FAILURE` (`78`); pass a populated `StartupSummary` for `--worker-only` and count `_handlers` fallback routes accurately in `inspect_app_summary`[^cli-plugin-registry][^cli-banner].
- **`C1.R6` (`#441` -> `ch01:t08`)**: Render `-` for tri-state `default=None` flags in `tools/docs/generate_cli_docs.py`, regenerate `docs/reference/cli.md`, document `vtb dev` TUI access-log defaults and direct `VERTEBRA_ACCESS_LOG` formats in `docs/getting-started/configuration.md`, and add tests for Rich `rich_tracebacks=False` output and `vtb dev` Rich startup failure output[^cli-docs-gen].

### Non-Goals

- Do not alter `ServerLaunchEnv.to_environ` preservation of inherited `VERTEBRA_ACCESS_LOG` / `VERTEBRA_ACCESS_LOG_FORMAT` when CLI/pyproject options are omitted (explicitly verified by existing `test_cli_banner.py` and `test_cli.py` suites).
- Do not move `configure_embedded_python_logging` or worker `configure_logging_from_env` before `import_app` (user code importing root handlers at module import time must continue to win).
- Do not edit shared `CHANGELOG.md`, `AGENTS.md`, or `.agents/bundles/knowledge/**` limitation files (`ch12` owns those updates).

### Failure Modes

- **Breaking stubbed CLI unit tests**: Existing CLI tests (`test_cli.py`, `test_cli_dev.py`, `test_run_with_workers.py`, `test_cli_commands.py`) invoke `vtb run sample_app:app`, `vtb dev sample_app:app`, or `vtb run demo:app` without real `sample_app` or `demo` modules. Task `ch01:t06` registers stub `sample_app` and `demo` modules in those fixtures alongside surfacing `enter_app_server_lifespan` import errors so real import errors fail `78` without breaking mocked supervisor tests.
- **Clobbering `LogRecord` / JSON keys via `extra=`**: User `extra={"msg": "x"}` or `extra={"level": "y"}` must never overwrite reserved keys (`ts`, `timestamp`, `level`, `logger`, `msg`, `message`, `exception`, `stack_info`, `trace_id`, `span_id`).
- **Stale PyO3 extension or server binary**: Editing `src/rs/vertebra-py/` or `src/rs/vertebra-http/` requires `make dev` (or `cargo build -p vertebra-http` + `maturin develop`) before running `pytest` on `test_asgi.py`, `test_wsgi.py`, or `test_cli_logging.py`.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| `extra=` extraction across formatters | Shared `_extract_extra_fields` helper in `cli/logging_setup.py`[^cli-logging] and `telemetry/logger.py`[^telemetry-logger] filtering `LogRecord` standard attrs + reserved keys | (B) Hardcode a fixed allowlist of extra names; (C) Route `LogHandler` through `JsonFormatter` | **Depth:** high (arbitrary user `extra=` keys survive without overwriting reserved keys); **Locality:** isolated to 2 logging modules; **Adapters:** `0` new wrapper classes, whereas (B) drops custom user fields and (C) couples telemetry off-GIL byte payloads (`timestamp`/`message`) to CLI (`ts`/`msg`). |
| App import diagnostics in parent CLI | Propagate `resolve_app` failures from `enter_app_server_lifespan`[^cli-plugin-registry] to `run`/`dev` startup error handlers and wrap `execute_worker_cli` imports | (B) Keep suppressing import errors in `enter_app_server_lifespan` and wait for `vertebra-server` subprocess failure; (C) Eagerly import in Click `VertebraExtensionGroup._prepare` | **Depth:** high (single parent/worker startup error path exits `78` before spawning server); **Locality:** `plugin_registry.py`, `run.py`, `dev.py`, `workers.py`; **Adapters:** `0`, whereas (B) hides import errors in parent banners and (C) breaks `--help` when an app fails to import. |
| Tri-state Click flag docs | Render `-` in `_format_default`[^cli-docs-gen] when `default is None` even if `is_flag=True` (for `--flag/--no-flag` pairs) | (B) Hardcode `--access-log` exception in `generate_cli_docs.py`; (C) Change Click defaults to `False` | **Depth:** high (fixes `--access-log/--no-access-log` and `--with-workers/--no-workers` together); **Locality:** 1 function in `generate_cli_docs.py` + regenerated `docs/reference/cli.md`; **Adapters:** `0`, whereas (C) would break pyproject/env inheritance. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/2 chapter doc targets planned]`

| Target | Planned Update | Owning Task |
| --- | --- | --- |
| `docs/reference/cli.md` | Regenerate via `tools/docs/generate_cli_docs.py` so `--access-log/--no-access-log` and `--with-workers/--no-workers` show `-` default instead of `False` | `ch01:t08` |
| `docs/getting-started/configuration.md` | Document `vtb dev` TUI access-log default and direct format/pattern support on `VERTEBRA_ACCESS_LOG` | `ch01:t08` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Target Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C1.R1` Extra fields in formatters | `#436` | `ch01:t01` | `cli/logging_setup.py`, `telemetry/logger.py` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_logger.py -q --tb=short` |
| `C1.R2` Strict bool & config validation | `#437` | `ch01:t02` | `cli/launch.py`, `cli/logging_setup.py`, `telemetry/logger.py` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/telemetry/test_logger.py -q --tb=short` |
| `C1.R3` `log_format`, handlers, root level | `#438` | `ch01:t03` | `telemetry/logger.py`, `cli/logging_setup.py` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/telemetry/test_logger.py -q --tb=short` |
| `C1.R4` PyO3 handler record context | `#439` | `ch01:t04` | `src/rs/vertebra-py/src/asgi/{finalize,batch,stepped}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py && uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py -q --tb=short` |
| `C1.R4` WSGI pool context & JSON server errors | `#439` | `ch01:t05` | `src/rs/vertebra-py/src/wsgi/pool.rs`, `src/rs/vertebra-http/src/main.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http && uv run --no-sync pytest src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/cli/test_cli_logging.py -q --tb=short` |
| `C1.R5` Parent app import errors & exit codes | `#440` | `ch01:t06` | `cli/plugin_registry.py`, `cli/run.py`, `cli/dev.py` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/cli/test_run_with_workers.py src/py/tests/unit/cli/test_cli_commands.py -q --tb=short` |
| `C1.R5` Worker CLI import errors & startup summary | `#440` | `ch01:t07` | `cli/workers.py`, `cli/banner/renderer.py` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/cli/test_cli_commands.py -q --tb=short` |
| `C1.R6` Logging tests & generated CLI docs | `#441` | `ch01:t08` | `tools/docs/generate_cli_docs.py`, `docs/reference/cli.md`, `docs/getting-started/configuration.md` | `uv run --no-sync python -m tools.docs.generate_cli_docs --check && uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/tools/test_cli_docs.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [15243f6] `ch01:t01` — Preserve user `extra=` fields across `StructuredFormatter`, `JsonFormatter`, `RichHandler`, and `LogHandler` (`#436`)
- [x] [15243f6] `ch01:t02` — Parse booleans strictly, honor traceback env vars, and validate logging `format`/`level` settings (`#437`)
- [x] [15243f6] `ch01:t03` — Honor `log_format` in `LogHandler`/`LoggingConfig`, preserve named-logger handlers, and align root levels (`#438`)
- [x] [15243f6] `ch01:t04` — Propagate `request_id`, `method`, and `path` on `StreamDone` and `ResponseStream` PyO3 exception logs (`#439`)
- [x] [15243f6] `ch01:t05` — Add WSGI pool method/path context and structured JSON server errors in `vertebra-http` (`#439`)
- [x] [15243f6] `ch01:t06` — Surface parent CLI app import errors and standardize exit codes in `run`/`dev`/`plugin_registry` (`#440`)
- [x] [15243f6] `ch01:t07` — Handle `execute_worker_cli` import errors cleanly and emit complete `StartupSummary` counts (`#440`)
- [x] [15243f6] `ch01:t08` — Fix tri-state flag doc defaults, document `vtb dev` access-log behavior, and close logging test gaps (`#441`)

### Chapter Verification Checkpoint

After `ch01:t08` lands, rebuild touched native crates via `make dev`, run Ruff and Mypy on touched Python modules, run Clippy and unit tests on `vertebra-py` and `vertebra-http`, verify `python -m tools.docs.generate_cli_docs --check`, and run the chapter pytest suites under `src/py/tests/unit/cli/`, `src/py/tests/unit/telemetry/`, `src/py/tests/unit/tools/test_cli_docs.py`, and `src/py/tests/unit/server/{test_asgi,test_wsgi}.py`.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch01-cli-and-logging` is fully planned (`status: draft`, `state: planned`, `planning_status: complete`) with 8 sequential/branching tasks covering `#436` through `#441`. Execution begins at `"ch01:t01"`.
