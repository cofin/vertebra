---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t08"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Update user CLI, configuration, and telemetry documentation for unified logging"
description: "Document --log-format, --access-log/--no-access-log, --access-log-format, [tool.vertebra.logging], VERTEBRA_LOG_* and VERTEBRA_ACCESS_LOG* env vars, stderr defaults, and traceback preservation in user docs."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch04-vtb-run-logging-and-runtime:t03"
  - "ch04-vtb-run-logging-and-runtime:t06"
  - "ch04-vtb-run-logging-and-runtime:t07"
read_set:
  - "docs/reference/cli.md:25-100"
  - "docs/getting-started/configuration.md:14-55"
  - "docs/reference/telemetry.md:90-115"
files:
  - docs/reference/cli.md
  - docs/getting-started/configuration.md
  - docs/reference/telemetry.md
tests: []
estimated_loc: 90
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
  - id: docs-cli
    resource: docs/reference/cli.md
    title: "User CLI reference documentation"
  - id: docs-config
    resource: docs/getting-started/configuration.md
    title: "User configuration guide"
  - id: docs-telemetry
    resource: docs/reference/telemetry.md
    title: "User telemetry and logging reference"
tags:
  - docs
  - cli
  - logging
  - telemetry
---

# Update User CLI, Configuration, and Telemetry Documentation for Unified Logging

## Objective & Scope Boundary

Keep user-facing CLI, configuration, and telemetry documentation synchronized with the new `vtb run`/`vtb dev` logging flags, `[tool.vertebra.logging]` configuration table, `VERTEBRA_LOG_FORMAT` / `VERTEBRA_ACCESS_LOG*` environment variables, `stderr` TTY access-log defaults, and traceback preservation.[^docs-cli][^docs-config][^docs-telemetry]

Out of scope: OKF internal knowledge chapters (handled by `t09`).

## Bounded Read Manifest

- `docs/reference/cli.md:25-100`
- `docs/getting-started/configuration.md:14-55`
- `docs/reference/telemetry.md:90-115`

## Contracts & Edge Cases

- `docs/reference/cli.md`:
  - Update `vtb run` and `vtb dev` option tables to document `--log-format` (`auto | plain | json | rich`), `--access-log / --no-access-log`, and `--access-log-format` (matching `tools/scripts` CLI docs check expectations).
- `docs/getting-started/configuration.md`:
  - Add `VERTEBRA_LOG_FORMAT`, `VERTEBRA_ACCESS_LOG`, and `VERTEBRA_ACCESS_LOG_FORMAT` rows to the Server Environment Variables table. Note that `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` drive both Python workers and Rust `tracing` when `RUST_LOG` is unset, and access logs default to colorized `stderr` on TTY with `--no-access-log` (`VERTEBRA_ACCESS_LOG=0`) opt-out.
  - Add a concise `[tool.vertebra.logging]` `pyproject.toml` example block.
- `docs/reference/telemetry.md`:
  - Update the Structured Logging section to note that `LogHandler` includes formatted `"exception"` and `"stack_info"` fields in emitted JSON payloads and that `[tool.vertebra.logging]` configures both `vtb run`/`vtb dev` and `LoggingConfig.from_pyproject`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| CLI docs parity check | `make docs` | CLI reference options match `vtb run --help` and `vtb dev --help`; Zensical build succeeds with zero broken links |
| Prose lint check | `bb design check docs/reference/cli.md docs/getting-started/configuration.md docs/reference/telemetry.md` | Exits `0` with zero findings |

## Verification

- Initial: Run `make docs` before edits after `t03` lands to confirm CLI reference drift detection flags the newly added options.
- Final: Run `make docs` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R8 (`REQ-10`, `REQ-11`).
- [ ] `docs/reference/cli.md`, `docs/getting-started/configuration.md`, and `docs/reference/telemetry.md` accurately document all logging options, env vars, `[tool.vertebra.logging]`, and traceback behavior.
- [ ] `make docs` passes cleanly.

[^docs-cli]: `docs/reference/cli.md`
[^docs-config]: `docs/getting-started/configuration.md`
[^docs-telemetry]: `docs/reference/telemetry.md`

## Notes & Discoveries

- Initial check: `generate_cli_docs --check` reported `docs/reference/cli.md` out of date before the edits, as expected after `t03`.
- `docs/reference/cli.md` was regenerated with `python -m tools.docs.generate_cli_docs`, not edited by hand. The `--log-level` rows changed to default `-` with help text `Log level (default: info)`.
- `uv run` needed `--no-cache` (`UV_NO_CACHE=1` for `make`) because the uv cache directory is read-only in this run.
- Final check not met: `make docs` exits `2` at `zensical build` (`Failed to spawn: zensical`; the `doc` group is not installed in `.venv`). The three steps before it pass, including CLI reference parity. The task is left `in_progress` and `bb spec complete` was not run.
- `bb design check` on the three owned files reports no findings.
- `make lint` was not run. It auto-fixes Python, Rust, and TypeScript files that other workers are editing, and it does not check Markdown.
- The `[tool.vertebra.logging]` key for the log format is `format` (or the older `json_format`), not `log_format`.
