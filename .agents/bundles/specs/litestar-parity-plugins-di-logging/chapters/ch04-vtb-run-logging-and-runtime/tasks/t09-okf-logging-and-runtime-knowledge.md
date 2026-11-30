---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t09"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Update OKF CLI, telemetry, server worker, and Rust HTTP knowledge chapters"
description: "Update OKF knowledge chapters for CLI, telemetry, server workers, and Rust HTTP with unified logging flags, StartupSummary, plain tracebacks, worker bootstrap, single-pass exit-78 diagnostics, PyO3 log_app_exception exc_info, Rust tracing env mapping, and stderr TTY AccessLogger."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch04-vtb-run-logging-and-runtime:t03"
  - "ch04-vtb-run-logging-and-runtime:t04"
  - "ch04-vtb-run-logging-and-runtime:t05"
  - "ch04-vtb-run-logging-and-runtime:t06"
  - "ch04-vtb-run-logging-and-runtime:t07"
read_set:
  - ".agents/bundles/knowledge/domains/framework/cli.md:78-119"
  - ".agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md:70-105"
  - ".agents/bundles/knowledge/domains/server/worker-and-protocols.md:92-125"
  - ".agents/bundles/knowledge/domains/http/server-and-dispatch.md:93-120"
files:
  - .agents/bundles/knowledge/domains/framework/cli.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
tests: []
estimated_loc: 120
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
commit: 6d7a52db
sources:
  - id: okf-cli
    resource: .agents/bundles/knowledge/domains/framework/cli.md
    title: "OKF CLI domain knowledge chapter"
  - id: okf-telemetry
    resource: .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
    title: "OKF telemetry and logging domain knowledge chapter"
  - id: okf-server
    resource: .agents/bundles/knowledge/domains/server/worker-and-protocols.md
    title: "OKF Python server worker and protocol adapters knowledge chapter"
  - id: okf-http
    resource: .agents/bundles/knowledge/domains/http/server-and-dispatch.md
    title: "OKF Rust HTTP ingress and dispatch knowledge chapter"
tags:
  - okf
  - knowledge
  - cli
  - telemetry
  - server
  - http
  - rust
---

# Update OKF CLI, Telemetry, Server Worker, and Rust HTTP Knowledge Chapters

## Objective & Scope Boundary

Update all four OKF knowledge chapters in present tense to document unified logging flags, `load_logging_pyproject_config`, `StartupSummary`, plain tracebacks, and `LogHandler` exception fields. Also cover worker logging bootstrap, exit-code-78 diagnostics, PyO3 `log_app_exception`, Rust tracing env mapping, and `stderr` TTY-default `AccessLogger`.[^okf-cli][^okf-telemetry][^okf-server][^okf-http]

Out of scope: User-facing documentation under `docs/` (handled by `t08`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/framework/cli.md:78-119`
- `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md:70-105`
- `.agents/bundles/knowledge/domains/server/worker-and-protocols.md:92-125`
- `.agents/bundles/knowledge/domains/http/server-and-dispatch.md:93-120`

## Contracts & Edge Cases

- `.agents/bundles/knowledge/domains/framework/cli.md`:
  - Update `vtb run` and `vtb dev` rows in the Command Matrix with `--log-format auto|plain|json|rich`, `--access-log / --no-access-log`, `--access-log-format`, `load_logging_pyproject_config` (backed by `read_pyproject_section`), interactive TUI access-log default, and post-lifespan `StartupSummary` banner rendering.
  - Update Section 2 Logging bullet to document `StructuredFormatter` plain `exc_info`/`stack_info`, `JsonFormatter` `stack_info` and request context fields, `configure_logging(..., rich_tracebacks=False, preserve_user_handlers=False)`, `configure_logging_from_env`, and `EXIT_STARTUP_FAILURE = 78` in `cli/errors.py`.
- `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md`:
  - Update `LoggingConfig` row (`log_format`) and `LogHandler` row (`exception` and `stack_info` fields alongside `timestamp`, `level`, `logger`, `message`, `trace_id?`, `span_id?`).
  - Note `AccessLogger` `stderr` default and `Tty` (`AccessLogFormat`) alongside `format_utc_clf_timestamp`.
- `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`:
  - Update `worker_main` (`supervisor/_worker.py`) row to note post-import `configure_logging_from_env(preserve_user_handlers=True)` and single-pass root-cause startup failure logging before exiting with `EXIT_STARTUP_FAILURE` (`78`).
  - Update `Worker` (`worker.py`) row to note that `WorkerStartupError` chains its root cause across `import`, `rsgi_init`, and `lifespan` without pre-raise duplicate logging.
  - Update Section 2 ASGI/RSGI/WSGI rows to note `log_app_exception` passes full Python `exc_info=(type, value, tb)` tuples plus `method`, `path`, and `request_id` to `logging.getLogger("vertebra.server")`.
- `.agents/bundles/knowledge/domains/http/server-and-dispatch.md`:
  - Add or update `AccessLogger` / `AccessLogFormat` (`Common`, `Combined`, `Json`, `Tty { color }`, `Custom`) defaulting to `stderr` with TTY-default enablement and `VERTEBRA_ACCESS_LOG=0` opt-out in `ServerConfig::from_env()`.
  - Document `vertebra-server` (`main.rs`) `tracing_subscriber` mapping of `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT=json` on `stderr` when `RUST_LOG` is unset, embedded worker `configure_logging_from_env(preserve_user_handlers=True)`, and clean `ExitCode` `78` startup failure handling.
  - Add `src/rs/vertebra-http/src/access_log.rs` and `src/rs/vertebra-http/src/main.rs` to `sources:` with matching footnotes if absent.
- Keep `<!-- truth: start --> ... <!-- truth: end -->` concise, preserve relative links and `[^id]` footnotes, and avoid standalone horizontal rules in Markdown bodies.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| OKF bundle and review check | `make review-check` | Passes with zero broken links, frontmatter issues, or privacy violations |
| Workspace validation | `bb validate --workspace . --json` | Reports `"valid": true` with zero bundle errors |
| Design prose check | `bb design check .agents/bundles/knowledge/domains/framework/cli.md .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md .agents/bundles/knowledge/domains/server/worker-and-protocols.md .agents/bundles/knowledge/domains/http/server-and-dispatch.md` | Exits `0` |

## Verification

- Initial: Inspect all four OKF chapters against implemented symbols from `t01` through `t07` before editing.
- Final: Run `make review-check` and `bb validate --workspace . --json` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R8 (`REQ-10`, `REQ-11`).
- [ ] All four OKF chapters reflect implemented CLI logging, banner summary, telemetry `LogHandler`, worker bootstrap, PyO3 `exc_info`, Rust tracing, and `stderr` `AccessLogger` contracts in present tense with valid relative links and footnotes.

## Notes & Discoveries

- All four chapters were checked against the implemented symbols before editing. `bb design check` on the four files exits `0`.
- Two sentences that predate this task were split to clear `PROSE_LONG_SENTENCE` warnings: the plugin discovery bullet in `cli.md` and the overview paragraph in `worker-and-protocols.md`.
- `make review-check` and `bb validate --workspace . --json` do not exit `0`. The findings are outside this task's files: `PY-07` on `class Vertebra` in `src/py/vertebra/framework/_app.py:129`, and 14 `PYTHON_COMMENT` errors in agent, FFI, and cache-store modules. Neither check reports a finding in the four edited chapters.
- `uv run` fails in the worker sandbox (read-only uv cache), so the review check ran as `.venv/bin/python -m tools.scripts.review_setup validate`. `make lint` was not run.
- The `log_app_exception` record also carries a `protocol` attribute, and `request_id`, `method`, and `path` are attached only when the call site has them.

[^okf-cli]: `.agents/bundles/knowledge/domains/framework/cli.md`
[^okf-telemetry]: `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md`
[^okf-server]: `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`
[^okf-http]: `.agents/bundles/knowledge/domains/http/server-and-dispatch.md`
