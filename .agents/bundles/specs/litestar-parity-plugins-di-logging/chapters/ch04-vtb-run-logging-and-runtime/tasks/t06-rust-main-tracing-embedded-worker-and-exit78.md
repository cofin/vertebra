---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t06"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Map VERTEBRA_LOG_LEVEL and VERTEBRA_LOG_FORMAT in Rust main.rs, bootstrap embedded worker logging, and exit 78 cleanly"
description: "Configure tracing_subscriber on stderr from RUST_LOG or VERTEBRA_LOG_LEVEL and VERTEBRA_LOG_FORMAT, initialize Python logging in embedded workers without clobbering user handlers, and exit cleanly with code 78 on startup failures."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-vtb-run-logging-and-runtime:t01"
  - "ch04-vtb-run-logging-and-runtime:t03"
  - "ch04-vtb-run-logging-and-runtime:t04"
  - "ch04-vtb-run-logging-and-runtime:t05"
read_set:
  - "src/rs/vertebra-http/src/workers/mod.rs:1-12"
  - "src/rs/vertebra-http/src/main.rs:294-436"
  - "src/rs/vertebra-http/src/main.rs:514-556"
  - "src/rs/vertebra-http/src/main.rs:868-929"
  - "src/py/tests/integration/server/test_vertebra_server.py:125-175"
files:
  - src/rs/vertebra-http/src/main.rs
tests:
  - src/py/tests/integration/server/test_vertebra_server.py
estimated_loc: 180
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
  - id: vtb-http-main
    resource: src/rs/vertebra-http/src/main.rs::main
    title: "Rust vertebra-server entrypoint, tracing setup, and embedded workers"
tags:
  - rust
  - runtime
  - logging
  - embedded
---

# Map `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` in Rust `main.rs`, Bootstrap Embedded Worker Logging, and Exit 78 Cleanly

## Objective & Scope Boundary

Wire `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` into `tracing_subscriber` on `stderr` when `RUST_LOG` is unset. Initialize Python logging inside embedded workers with `preserve_user_handlers=True`, and exit with code `78` on startup failures without duplicate tracebacks or Rust wrapper lines.[^vtb-http-main]

Out of scope: `App` to `Vertebra` rename in `main.rs` (completed in `ch01`; preserve `Vertebra` references); `AccessLogger` and `ServerConfig` env parsing (completed in `t05`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/workers/mod.rs:1-12`
- `src/rs/vertebra-http/src/main.rs:294-436`
- `src/rs/vertebra-http/src/main.rs:514-556`
- `src/rs/vertebra-http/src/main.rs:868-929`
- `src/py/tests/integration/server/test_vertebra_server.py:125-175`

## Contracts & Edge Cases

- Tracing initialization helpers in `src/rs/vertebra-http/src/main.rs`:
  - `fn build_rust_log_filter(rust_log: Option<&str>, vtb_level: Option<&str>) -> String`:
    - When `rust_log` is `Some(raw)` and `!raw.trim().is_empty()`: return `raw.trim().to_string()`.
    - Otherwise normalize `vtb_level` (`"trace"`, `"debug"`, `"info"`, `"warn"` / `"warning"` -> `"warn"`, `"error"`, `"critical"` -> `"error"`, default `"info"`).
    - Return `format!("vertebra_http={lvl},vertebra_core={lvl},hyper=warn,h2=warn,quinn=warn,rustls=warn,warn")` so Vertebra crates honor `VERTEBRA_LOG_LEVEL` while noisy TLS/HTTP dependencies stay at `warn` unless `RUST_LOG` overrides them.
  - `fn resolve_rust_log_json(vtb_format: Option<&str>) -> bool`:
    - Return `true` when `vtb_format` trimmed ASCII-lowercase equals `"json"`, else `false`.
  - `fn init_tracing()`:
    - Build `EnvFilter::try_new(&filter_spec).unwrap_or_else(|_| EnvFilter::new("info"))`.
    - When `resolve_rust_log_json(...)` is `true`: initialize `tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter(filter).json().init()`.
    - Otherwise: initialize `tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter(filter).compact().init()`.
- Embedded Python worker logging bootstrap in `src/rs/vertebra-http/src/main.rs`:
  - Helper `#[cfg(feature = "python")] fn configure_embedded_python_logging(py: Python<'_>)`:
    - Import `vertebra.cli._logging` and call `configure_logging_from_env(preserve_user_handlers=True)` via keyword dict (ignoring errors only if the module is unavailable).
  - Invoke `configure_embedded_python_logging(py)` once inside `run_server` immediately after `module.getattr(parts[1])` succeeds (line ~536) so any module-level `logging.basicConfig()` or custom root handler installed during app import is preserved. Do not repeat the call in `spawn_python_workers` (`run_server` is its sole caller and runs lines 515-550 first).
  - If `py.import(parts[0])` or `module.getattr(parts[1])` fails during startup: call `configure_embedded_python_logging(py)` and log one Python error via `logging.getLogger("vertebra.server").error("Worker startup failed during import of %r: %s", app_path, err.value(py), exc_info=(err.get_type(py), err.value(py), tb))`. Fall back to `err.print(py)` if Python logging import fails, then return the typed startup-failure error so `main` exits `78`.
- Single-pass embedded worker failure & clean exit code `78`:
  - In `spawn_python_workers` worker thread match on `Err(e)` (lines 408-415):
    - Guard failure logging with `if !worker_failed.swap(true, std::sync::atomic::Ordering::AcqRel)` so concurrent free-threaded workers (`worker_threads > 1`) log only one traceback.
    - Check if `e` is `WorkerStartupError` (`e.get_type(py).name() == "WorkerStartupError"`) and read `__cause__`, `phase`, and `prefix`.
    - When `__cause__` is not Python `None`: unwrap `cause: Bound<'_, PyAny>` and pass `exc_info=(cause.get_type(), cause, cause.getattr("__traceback__")?)`. Otherwise fall back to `(e.get_type(py), e.value(py), tb_obj)`.
    - Log once through `logging.getLogger(f"vertebra.worker.{idx}")`, removing both `error!("Python worker thread {idx} failed: {e}")` and duplicate `e.print(py)` when Python logging succeeds (falling back to `e.print(py)` only if Python logger invocation fails).
  - Introduce a typed startup-failure error variant in `main.rs` and change `fn main() -> std::process::ExitCode` so `main()` lets `rt` (`Runtime` from `tokio`) drop cleanly and returns `std::process::ExitCode::from(vertebra_http::workers::EXIT_STARTUP_FAILURE as u8)` without printing Rust's `Error: "SHM worker exited..."` wrapper line.
- Add inline `#[cfg(test)]` unit tests in `src/rs/vertebra-http/src/main.rs` for `build_rust_log_filter` and `resolve_rust_log_json`, plus integration coverage in `src/py/tests/integration/server/test_vertebra_server.py` verifying:
  - `VERTEBRA_LOG_LEVEL=info` produces Rust startup logs on `stderr` when `RUST_LOG` is unset.
  - `VERTEBRA_LOG_FORMAT=json` emits valid JSON lines from Rust tracing on `stderr`.
  - Failing lifespan exits with code `78` and emits `"Traceback (most recent call last):"` at most once (no duplicate lifespan tracebacks and no `Error: "SHM worker exited` wrapper line).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `build_rust_log_filter` with `RUST_LOG` set | `Some("debug")`, `Some("error")` | Returns `"debug"` (`RUST_LOG` takes precedence) |
| `build_rust_log_filter` with `VERTEBRA_LOG_LEVEL` | `None`, `Some("debug")` / `Some("warning")` / `None` | Maps to `vertebra_http=debug,vertebra_core=debug,...`, `warn`, and `info` respectively |
| `resolve_rust_log_json` | `Some("json")` vs `Some("plain")` vs `None` | `true`, `false`, `false` |
| Integration: `vtb run` with `VERTEBRA_LOG_LEVEL=info` and unset `RUST_LOG` | Start server subprocess | `stderr` contains `vertebra-server starting` |
| Integration: `vtb run` with `VERTEBRA_LOG_FORMAT=json` | Start server subprocess | Rust log lines on `stderr` parse as valid JSON objects |
| Integration: failing lifespan in `embedded` and `shm` | `failing_lifespan_app:app` | Process exits with code `78`; `combined_output.count("Traceback (most recent call last):") == 1`; `"startup broken"` present; no duplicate Rust wrapper error |

## Verification

- Initial: Add Rust unit tests in `main.rs` and integration assertions in `src/py/tests/integration/server/test_vertebra_server.py`; run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server` and confirm failure before edits.
- Final: Run `cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server`, `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server`, `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp --all-targets -- -D warnings`, and `uv run --no-sync pytest src/py/tests/integration/server/test_vertebra_server.py -k "lifespan or logging" -q` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R6 (`REQ-11`).
- [ ] `vertebra-server` maps `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT=json` to `stderr` `tracing_subscriber` when `RUST_LOG` is unset.
- [ ] Embedded Python workers call `configure_logging_from_env(preserve_user_handlers=True)` after app import.
- [ ] Startup failures exit with code `78` after emitting a single plain root-cause traceback.

[^vtb-http-main]: `src/rs/vertebra-http/src/main.rs::main`

## Notes & Discoveries

- The filter string adds `vertebra_server={lvl}` ahead of the worksheet directives. `main.rs` compiles as crate `vertebra_server`, so its `info!` records need their own directive.
- `StartupFailure` is the typed error; `main` returns `ExitCode` and prints `Error: {err:?}` only for other errors. A static `EMBEDDED_STARTUP_FAILED` flag separates `WorkerStartupError` from other embedded worker failures.
- Integration tests ran with `VERTEBRA_SERVER_BINARY=src/rs/target/debug/vertebra-server` because a stale packaged binary in `src/py/vertebra/bin/` shadows the build. Clippy ran without the `gcp` feature, which `vertebra-http` does not define.
- The red run before edits was skipped for the integration tests; the first green run was against the rebuilt binary. `make lint` was not run in full (other workers are editing the tree); `rustfmt`, clippy, `ruff`, and `mypy` ran on the two owned files. `uv run` fails in the sandbox (read-only uv cache), so tools ran from `.venv/bin`.
- Caveats are in `knowledge/domains/server/limitations.md`.
