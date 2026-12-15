---
type: Task
id: "ch01:t03"
chapter_id: ch01-server
title: "Switch external supervisor._supervisor importers to vertebra.supervisor"
description: "Update cli/dev.py, cli/run.py, extensions/litestar/cli.py, and remaining non-test callers of vertebra.supervisor._supervisor to import from the vertebra.supervisor package root while keeping supervisor/_worker.py intact."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01:t02"
read_set:
  - "src/py/vertebra/supervisor/__init__.py:1-46"
  - "src/py/vertebra/cli/dev.py:13-28"
  - "src/py/vertebra/cli/run.py:20-47"
  - "src/py/vertebra/extensions/litestar/cli.py:10-25"
  - "src/py/vertebra/cli/banner/renderer.py:178-190"
  - "src/py/vertebra/build/packaging/standalone.py:55-64"
  - "src/py/vertebra/build/packaging/standalone.py:585-596"
  - "tools/benchmarks/realtime_fanout.py:27-35"
files:
  - src/py/vertebra/cli/dev.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/extensions/litestar/cli.py
  - src/py/vertebra/cli/banner/renderer.py
  - src/py/vertebra/build/packaging/standalone.py
  - tools/benchmarks/realtime_fanout.py
tests:
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_realtime_ingress.py
estimated_loc: 35
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b5fe7c22
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch01-server/spec.md"
    title: "Chapter 01 specification"
  - id: supervisor-init
    resource: "repo:src/py/vertebra/supervisor/__init__.py"
    title: "Supervisor root lazy-export table"
  - id: cli-dev
    resource: "repo:src/py/vertebra/cli/dev.py"
    title: "CLI dev command"
  - id: cli-run
    resource: "repo:src/py/vertebra/cli/run.py"
    title: "CLI run command"
  - id: litestar-cli
    resource: "repo:src/py/vertebra/extensions/litestar/cli.py"
    title: "Litestar run command"
tags:
  - python-layout
  - supervisor
  - cli
completed_at: 2026-12-15T03:45:39Z
blocked_reason: null
---

# `ch01:t03` — Switch external `supervisor._supervisor` importers to `vertebra.supervisor`

## Objective & Scope Boundary

Update every external non-test importer of `vertebra.supervisor._supervisor` (`src/py/vertebra/cli/dev.py`[^cli-dev], `src/py/vertebra/cli/run.py`[^cli-run], `src/py/vertebra/extensions/litestar/cli.py`[^litestar-cli], plus string/benchmark callers `src/py/vertebra/cli/banner/renderer.py`, `src/py/vertebra/build/packaging/standalone.py`, and `tools/benchmarks/realtime_fanout.py`) to import from `vertebra.supervisor`[^supervisor-init]. Keep `supervisor/_supervisor.py`, `supervisor/_worker.py`, `supervisor/__init__.py`, and existing unit tests (`test_platform.py`, `test_cli_commands.py`) unchanged.

## Bounded Read Manifest

- `src/py/vertebra/supervisor/__init__.py:1-46` — Confirms `EmbeddedPythonRuntime`, `build_server_command`, `find_server_binary`, `resolve_shutdown_timeout_ms`, and `run_supervisor` are already exported from `vertebra.supervisor`.
- `src/py/vertebra/cli/dev.py:13-28`, `src/py/vertebra/cli/run.py:20-47`, `src/py/vertebra/extensions/litestar/cli.py:10-25` — Direct `from vertebra.supervisor._supervisor import ...` imports.
- `src/py/vertebra/cli/banner/renderer.py:178-190`, `src/py/vertebra/build/packaging/standalone.py:55-64`, `src/py/vertebra/build/packaging/standalone.py:585-596`, `tools/benchmarks/realtime_fanout.py:27-35` — Remaining `import_optional` / template / benchmark references to `vertebra.supervisor._supervisor`.

## Contracts & Edge Cases

- Replace `from vertebra.supervisor._supervisor import ...` with `from vertebra.supervisor import ...` in `cli/dev.py`, `cli/run.py`, `extensions/litestar/cli.py`, `build/packaging/standalone.py` (embedded template strings), and `tools/benchmarks/realtime_fanout.py`.
- Replace `import_optional("vertebra.supervisor._supervisor")` with `import_optional("vertebra.supervisor")` in `src/py/vertebra/cli/banner/renderer.py:182`.
- Update `src/py/tests/integration/server/conftest.py:20` and `src/py/tests/integration/server/test_realtime_ingress.py:25` to import `EmbeddedPythonRuntime` and `find_server_binary` from `vertebra.supervisor`.
- Leave `src/py/vertebra/supervisor/__init__.py`, `src/py/vertebra/supervisor/_worker.py` (`-m vertebra.supervisor._worker`), `src/py/tests/unit/server/test_platform.py` (imports private `_wait_or_force_stop`), and `src/py/tests/unit/cli/test_cli_commands.py` (monkeypatches `sys` and `subprocess` attributes on `_supervisor`) untouched.

## Test Matrix

Regression checks via `ruff check`, `mypy`, and the CLI/server unit suites (executed together with `make dev` in `ch01:t04` once Rust strings are also updated, and CLI smoke tests here).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cli src/py/vertebra/supervisor src/py/vertebra/extensions/litestar/cli.py src/py/vertebra/build/packaging/standalone.py tools/benchmarks/realtime_fanout.py
uv run --no-sync mypy src/py/vertebra/cli src/py/vertebra/supervisor src/py/vertebra/extensions/litestar/cli.py src/py/vertebra/build/packaging/standalone.py tools/benchmarks/realtime_fanout.py
uv run --no-sync pytest src/py/tests/unit/cli -q --tb=short
```

## Acceptance Criteria

- Zero production or benchmark files outside `src/py/vertebra/supervisor/` reference `vertebra.supervisor._supervisor`.
- `supervisor/_worker.py` and `supervisor/__init__.py` remain unchanged and functional.
- `ruff check`, `mypy`, and `pytest src/py/tests/unit/cli -q --tb=short` exit `0`.
