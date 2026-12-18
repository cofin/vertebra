---
type: Task
id: "ch01:t05"
chapter_id: ch01-cli-and-logging
title: "Add WSGI pool request context and structured JSON server errors (#439)"
description: "Include method and path in wsgi/pool.rs response submission error logs and emit structured tracing errors instead of raw eprintln in vertebra-http."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t02"
  - "ch01:t04"
read_set:
  - "src/rs/vertebra-py/src/wsgi/pool.rs:384-420"
  - "src/rs/vertebra-http/src/main.rs:112-196"
  - "src/rs/vertebra-http/src/main.rs:1299-1384"
  - "src/py/vertebra/supervisor/_supervisor.py:280-325"
  - "src/py/tests/unit/server/test_wsgi.py:372-450"
  - "src/py/tests/unit/cli/test_cli_logging.py:250-293"
files:
  - src/rs/vertebra-py/src/wsgi/pool.rs
  - src/rs/vertebra-http/src/main.rs
tests:
  - src/py/tests/unit/server/test_wsgi.py
  - src/py/tests/unit/cli/test_cli_logging.py
estimated_loc: 105
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: wsgi-pool
    resource: "repo:src/rs/vertebra-py/src/wsgi/pool.rs::PoolTask"
    title: "WSGI worker pool task error logging"
  - id: rust-main
    resource: "repo:src/rs/vertebra-http/src/main.rs::main"
    title: "vertebra-server tracing init and error reporting"
  - id: wsgi-tests
    resource: "repo:src/py/tests/unit/server/test_wsgi.py"
    title: "WSGI adapter and pool unit tests"
  - id: cli-logging-tests
    resource: "repo:src/py/tests/unit/cli/test_cli_logging.py"
    title: "CLI and server structured/JSON logging unit tests"
tags:
  - rust
  - logging
  - wsgi
  - issue-439
completed_at: 2026-12-16T01:33:22Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve part 2 of GitHub issue `#439` across `src/rs/vertebra-py/src/wsgi/pool.rs` and `src/rs/vertebra-http/src/main.rs`. WSGI pool response-submission failures must include `method` and `path`, embedded worker helpers must attach structured metadata (`app_path`, `worker_id`), and `vertebra-server` fatal errors must emit structured `tracing::error` records instead of bare `eprintln` lines.

Scope boundaries:
- Keep `configure_embedded_python_logging(py)` positioned after `import_app` so user-installed root handlers at module import time remain preserved.
- Use `--features tls,http3,compression` (without `gcp`) for package-scoped `vertebra-http` Clippy and test runs.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/wsgi/pool.rs:384-420` — `PoolTask::Wsgi` `ResponseSubmitter::submit_raw_inner` error arm[^wsgi-pool]
- `src/rs/vertebra-http/src/main.rs:112-196,1299-1384` — `configure_embedded_python_logging`, `log_app_import_failure`, `log_embedded_worker_failure`, `main()`[^rust-main]
- `src/py/vertebra/supervisor/_supervisor.py:280-325` — `find_server_binary` and `EmbeddedPythonRuntime` subprocess launch helpers
- `src/py/tests/unit/server/test_wsgi.py:372-450` — WSGI error handling tests[^wsgi-tests]
- `src/py/tests/unit/cli/test_cli_logging.py:250-293` — CLI and JSON logging tests[^cli-logging-tests]

## Symbol & Signature Contracts

1. **`src/rs/vertebra-py/src/wsgi/pool.rs`**:
   - Before calling `execute_single_wsgi_item`, keep a cheap `let error_snapshot = Arc::clone(&snapshot);` (refcount increment only, zero heap allocation on success).
   - On `ResponseSubmitter::submit_raw_inner(...)` `Err(err)`, pass:
     ```rust
     AppExceptionContext {
         method: Some(error_snapshot.method(index)),
         path: Some(error_snapshot.path(index)),
         request_id: Some(flushed.request_id),
     }
     ```
     to `log_app_exception(py, "WSGI", &err, ...)`.
2. **`src/rs/vertebra-http/src/main.rs`**:
   - Update `log_python_exception` to accept optional `extra` entries (`app_path` in `log_app_import_failure`, `worker_id` in `log_embedded_worker_failure`) so Python `JsonFormatter` and `StructuredFormatter` receive structured fields matching SHM workers.
   - In `main()`, replace raw `eprintln` output on `Err(err)` with `tracing::error` (`error = %err`, `"vertebra-server failed"`) or emit JSON directly when `resolve_rust_log_json` is true so `stderr` never mixes plain `Error: ...` lines into JSON streams.
   - Add helper `format_fatal_error_line(err: &dyn std::fmt::Display, json_mode: bool) -> String` or use `tracing::error` (unit-testable in `main.rs` `#[cfg(test)] mod tests`) so both compact and JSON modes emit well-formed output.

## Edge Cases & Error Semantics

- **JSON stream integrity**: Under `VERTEBRA_LOG_FORMAT=json`, every `stderr` line emitted by `vertebra-server` on startup or fatal failure parses cleanly as a JSON object with `level`, `message`/`fields`, and `timestamp`.
- **Stale `src/py/vertebra/bin/vertebra-server` binary**: Ensure `VERTEBRA_SERVER_BINARY` or `cargo build -p vertebra-http` binary is used during `test_cli_logging.py` subprocess verification (`make dev` updates `_vertebra`).
- **Logging failure inside `log_app_exception` / `log_python_exception`**: Swallowed or falls back safely without panicking worker threads.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/server/test_wsgi.py`**:
  - Add unit test exercising a WSGI pool response submission error (invalid header or failing `submit_raw` path) via `drive_wsgi_batch` / `WsgiPool` and asserting the `vertebra.server` log record carries `protocol == "WSGI"`, `method`, `path`, `request_id`, and `exc_info`.
- **`src/py/tests/unit/cli/test_cli_logging.py`**:
  - Add a test invoking the built `vertebra-server` subprocess via `find_server_binary()` or `VERTEBRA_SERVER_BINARY` (skipping if no binary is built) with `VERTEBRA_LOG_FORMAT=json` for normal and failing startups. Verify every `stderr` line decodes as valid JSON with expected structured fields and exit code.
- **`src/rs/vertebra-http/src/main.rs`**:
  - Add Rust unit test verifying JSON vs compact fatal error formatting.

## Verification

- `uv run --no-sync maturin develop --uv -m src/rs/vertebra-py/Cargo.toml`
- `cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression`
- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression`
- `uv run --no-sync pytest src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/cli/test_cli_logging.py -q --tb=short`

## Acceptance Criteria

- `wsgi/pool.rs` response-submit errors include `method`, `path`, and `request_id`.
- `vertebra-http` emits valid JSON lines on `stderr` under `VERTEBRA_LOG_FORMAT=json` for both startup and error paths, and `log_app_import_failure` / `log_embedded_worker_failure` attach structured `extra` metadata.
- All Rust and Python unit tests pass after rebuilding `vertebra-py` and `vertebra-http`.

## Notes & Discoveries

- Remember `dispatch-and-runtime-logging-limitations.md` line 115: `vertebra-http` has no `gcp` feature; pass `--features tls,http3,compression` for package-scoped Cargo commands.
- `dispatch-and-runtime-logging-limitations.md` line 114: `find_server_binary` prefers `src/py/vertebra/bin/vertebra-server` if present; in tests verify with `VERTEBRA_SERVER_BINARY` pointing to `target/debug/vertebra-server` if a stale `bin/vertebra-server` exists.
