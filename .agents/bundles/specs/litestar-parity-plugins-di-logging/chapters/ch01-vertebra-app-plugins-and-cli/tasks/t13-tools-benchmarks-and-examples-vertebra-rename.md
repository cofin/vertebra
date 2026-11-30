---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t13"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Migrate Tools, Benchmarks, and Runnable Examples to Vertebra"
description: "Replace App imports and instantiations with Vertebra across tools/benchmarks, tools/pgo, tools/scripts/smoke_vtb_run.py, docs/examples/*.py, and their paired unit tests."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "docs/examples/quickstart_app.py:1-40"
  - "tools/benchmarks/apps/vertebra_app.py:1-50"
  - "tools/pgo/rust_pgo.py:1-60"
  - "tools/scripts/smoke_vtb_run.py:1-60"
files:
  - docs/examples/agent_mcp_tools.py
  - docs/examples/embeddings_app.py
  - docs/examples/live_state_and_ssr.py
  - docs/examples/quickstart_app.py
  - docs/examples/routing_and_dtos.py
  - docs/examples/wasm_in_browser.py
  - tools/benchmarks/a2a_grpc.py
  - tools/benchmarks/apps/data_asgi.py
  - tools/benchmarks/apps/data_frameworks.py
  - tools/benchmarks/apps/data_grpc.py
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/apps/data_rsgi.py
  - tools/benchmarks/apps/data_wsgi.py
  - tools/benchmarks/apps/spikard_app.py
  - tools/benchmarks/apps/vertebra_app.py
  - tools/benchmarks/realtime_fanout.py
  - tools/pgo/rust_pgo.py
  - tools/scripts/smoke_vtb_run.py
tests:
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/tools/test_data_apps_frameworks.py
  - src/py/tests/unit/tools/test_data_apps_gateways.py
  - src/py/tests/unit/tools/test_data_apps_grpc.py
estimated_loc: 85
plan_revision: 2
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
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Application container rename scope"
tags:
  - examples
  - benchmarks
  - tooling
  - vertebra-app
commit: 713518f2
---

# t13: Migrate Tools, Benchmarks, and Runnable Examples to Vertebra

## Objective & Scope Boundary

Update all runnable Python examples in `docs/examples/*.py`, benchmark apps in `tools/benchmarks/`, `tools/pgo/rust_pgo.py`, `tools/scripts/smoke_vtb_run.py`, and their paired unit tests from `App` to `Vertebra`.

Out of scope: Markdown documentation pages (`README.md` and `docs/**/*.md` are updated in `t16`, which runs the full Markdown code-block check).

## Bounded Read Manifest

- `docs/examples/quickstart_app.py:1-40`
- `tools/benchmarks/apps/vertebra_app.py:1-50`
- `tools/pgo/rust_pgo.py:1-60`
- `tools/scripts/smoke_vtb_run.py:1-60`
- Run `git grep -n -E '\bApp\b'` on the listed files before editing.

## Contracts & Edge Cases

- Replace every `vertebra` and `vertebra.framework` `App` import and constructor call with `Vertebra`.
- Preserve third-party benchmark classes such as `Spikard`, `Litestar`, or `FastAPI` untouched; only rename `vertebra`'s `App` class.
- Exclude `test_markdown_code_blocks_and_snippets_fit_viewport_width` during `t13` verification because that test imports every `from vertebra...` symbol inside `README.md` and `docs/**/*.md`, which `t16` updates after `t13`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Runnable docs examples | `pytest src/py/tests/unit/docs/test_examples.py -k "not test_markdown_code_blocks_and_snippets_fit_viewport_width"` | All Python example modules import and pass checks |
| Benchmark data apps | `pytest src/py/tests/unit/tools/test_data_apps_*.py` | All benchmark app tests pass |
| PGO and smoke scripts | `ruff check` on `tools/pgo/rust_pgo.py` and `tools/scripts/smoke_vtb_run.py` | Clean lint and zero `vertebra.App` references |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -k "not test_markdown_code_blocks_and_snippets_fit_viewport_width" -q
uv run --no-sync pytest src/py/tests/unit/tools/test_data_apps_frameworks.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_data_apps_grpc.py -q
uv run --no-sync ruff check docs/examples tools/benchmarks tools/pgo/rust_pgo.py tools/scripts/smoke_vtb_run.py
```

## Acceptance Criteria

- All filtered example tests and benchmark app tests pass with zero `from vertebra ... import App` or `App(...)` references remaining in `docs/examples/` or `tools/`.
