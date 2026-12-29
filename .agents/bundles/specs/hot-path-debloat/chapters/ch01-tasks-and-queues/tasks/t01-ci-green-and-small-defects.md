---
type: Task
id: "hot-path-debloat:ch01:t01"
chapter_id: ch01-tasks-and-queues
title: "Fix #681 CI failures and small verified defects"
description: "Fix Python 3.14 glob suffix and retry jitter check (#681), MCP stdio line bound and disconnect watcher, mcp.experimental lazy exports, Starlette vite_config, worker crash window, docs Router/vacpack drift, proxy env in conftest, and three weak test assertions."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/storage/_common.py:800-830"
  - "src/py/vertebra/agent/mcp/stdio.py:120-160"
  - "src/py/vertebra/agent/mcp/routes.py:815-845"
  - "src/py/vertebra/agent/mcp/experimental/__init__.py"
  - "src/py/vertebra/extensions/starlette/plugin.py:325-355"
  - "src/rs/vertebra-http/src/workers/factory.rs:160-210"
  - "src/rs/vertebra-http/src/workers/factory.rs:680-720"
  - "src/py/tests/conftest.py:1-60"
files:
  - src/py/vertebra/storage/_common.py
  - src/py/vertebra/agent/mcp/stdio.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/experimental/__init__.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/rs/vertebra-http/src/workers/factory.rs
  - docs/usage/routing-and-handlers.md
  - README.md
  - src/rs/vertebra-http/README.md
  - docs/getting-started/installation.md
  - docs/usage/native-webview.md
tests:
  - src/py/tests/conftest.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
  - src/py/tests/unit/agent/mcp/test_stdio.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/db/adapters/spanner/test_config.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/db/adapters/duckdb/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
estimated_loc: 220
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 167052ec0
sources:
  - id: storage-glob
    resource: repo:src/py/vertebra/storage/_common.py
    title: "Object store glob compiler"
tags:
  - bugfix
  - ci
---

# Fix #681 CI failures and small verified defects

## Objective & Scope Boundary
Fix `#681` and small verified defects across storage, MCP, Starlette, worker supervision, docs, proxy-sensitive tests, and three weak test assertions.[^storage-glob]

## Bounded Read Manifest
- `src/py/vertebra/storage/_common.py:800-830`
- `src/py/vertebra/agent/mcp/stdio.py:120-160`
- `src/py/vertebra/agent/mcp/routes.py:815-845`
- `src/py/vertebra/agent/mcp/experimental/__init__.py`
- `src/py/vertebra/extensions/starlette/plugin.py:325-355`
- `src/rs/vertebra-http/src/workers/factory.rs:160-210,680-720`

## Contracts & Edge Cases
- Strip both `\z` and `\Z` in `_compile_glob_pattern`; test monkeypatched `\z` suffix on older Pythons.
- Compare retry jitter delay with `pytest.approx(expected_delay, rel=0.1)`.
- Enforce ACP-matching bounded line length in `agent/mcp/stdio.py` default stdin loop.
- Keep reading in `agent/mcp/routes.py` disconnect watcher on `http.request` events (matching ACP).
- Lazily export documented bindings from `vertebra.agent.mcp.experimental/__init__.py`.
- Wire `self._config.vite_config` in `extensions/starlette/plugin.py` matching FastAPI.
- Track first crash timestamp in `workers/factory.rs` circuit breaker window.
- Fix `Router(path="/api", ...)` in `docs/usage/routing-and-handlers.md` and `vacpack>=0.3.0` in docs/READMEs.
- Clear HTTP proxy environment variables for loopback unit tests in `src/py/tests/conftest.py`.
- Replace `or True` and tautological checks in Spanner config, SQLSpec MySQL, and pipeline tests.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Glob `\z` suffix | Monkeypatched `fnmatch.translate` returning `...\z` | Zero-segment `**` globs match |
| Jitter timing | Both lower and upper ±10% jitter values | Assertion passes |
| Starlette `vite_config` | `StarlettePlugin(config=...(vite_config=...))` | Vite extension initialized on app |
| Worker crash window | >10 crashes spread over >5 min | Circuit breaker resets after window from first crash |

## Verification
- `uv run --no-sync pytest src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/agent/mcp/test_stdio.py src/py/tests/unit/agent/mcp/test_routes.py src/py/tests/unit/extensions/starlette/test_plugin.py -q`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http workers::factory`

## Acceptance Criteria
- [x] All #681 failures and small defects are fixed with regression tests.
