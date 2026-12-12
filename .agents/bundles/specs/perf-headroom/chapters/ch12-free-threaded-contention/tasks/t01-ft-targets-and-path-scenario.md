---
type: Task
id: "perf-headroom:ch12:t01"
chapter_id: ch12-free-threaded-contention
title: Free-threaded targets and a path-parameter scenario
description: Add free-threaded native targets at one and eight threads beside the four-thread target, all under the strict free-threading flag, and a path_param scenario served by the Vertebra benchmark app.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - tools/benchmarks/targets.py
  - tools/benchmarks/scenarios.py
  - tools/benchmarks/apps/vertebra_app.py
  - src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
files:
  - tools/benchmarks/targets.py
  - tools/benchmarks/scenarios.py
  - tools/benchmarks/apps/vertebra_app.py
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests:
  - src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
estimated_loc: 80
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Benchmark target registry and the four-thread free-threaded target"
  - id: scenarios
    resource: repo:tools/benchmarks/scenarios.py::SCENARIOS
    title: "Scenario registry"
  - id: app
    resource: repo:tools/benchmarks/apps/vertebra_app.py
    title: "Vertebra native benchmark app"
  - id: target-tests
    resource: repo:src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
    title: "Target and scenario tests"
  - id: bench-knowledge
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark targets and harness layout sections"
tags: [benchmarks, free-threading, tools]
---

# ch12:t01 — Free-Threaded Targets and a Path-Parameter Scenario

## Objective & Scope Boundary

The free-threaded matrix gains one-thread and eight-thread native targets beside `vtb-ft-native-4w`, and a `path_param` scenario that reads one path parameter per request (R12.1).[^targets] Today only a four-thread target exists, it does not set the strict free-threading flag, and no scenario exercises `request.path_params`, which t04 needs.[^scenarios]

This task changes tools and one knowledge chapter. It runs no benchmark.

## Bounded Read Manifest

- `tools/benchmarks/targets.py` — `_ft_env`, `_ft_run`, `_ft_data_env`, `_ft_data`, `_VTB_APP`, the `vtb-ft-native-4w` entry in `ALL_TARGETS`, and `FREETHREADED_TARGETS`.[^targets]
- `tools/benchmarks/scenarios.py` — `Scenario`, `SCENARIOS`, and the presets.
- `tools/benchmarks/apps/vertebra_app.py` — `native_app` and its routes.[^app]
- `src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py` — `test_all_targets_have_unique_ports_and_preserve_original_seventeen`.[^target-tests]
- Knowledge chapter: the `Benchmark Targets` section's `make bench-ft` row and the `Harness Layout` section's `scenarios.py` bullet.[^bench-knowledge]

## Contracts & Edge Cases

Annotation rule first: remove `from __future__ import annotations` from `targets.py`, `scenarios.py`, `vertebra_app.py`, and the test file, quote any forward reference, and run the Verification block's Mypy and pytest lines before the change.

`targets.py`:

- Add `_ft_native(name: str, port: int, threads: int) -> tuple[str, Target]` beside `_ft_data`. It returns a `Target` with `topology=Topology.FREE_THREADED`, `cmd=_ft_run`, `port=port`, `category="freethreaded"`, and a lazy `env` factory.
- The factory returns `_ft_env()` merged with `VERTEBRA_APP=f"{_VTB_APP}:native_app"`, `VERTEBRA_HOST=127.0.0.1`, `VERTEBRA_PORT=str(port)`, `VERTEBRA_WORKERS=0`, `VERTEBRA_THREADS=str(threads)`, `VERTEBRA_CPU_COUNT=str(threads)`, and `VERTEBRA_STRICT_FREE_THREADING=1`, as `_ft_data_env` already does for the data targets.
- Description: `"Vertebra FT, native handlers, 1 thread"`, or `"Vertebra FT, native handlers, N threads"` for more than one.
- Replace the inline `vtb-ft-native-4w` entry with `_ft_native("vtb-ft-native-4w", 8022, 4)`. Name and port stay the same.
- Add `_ft_native("vtb-ft-native-1w", 8023, 1)` and `_ft_native("vtb-ft-native-8w", 8024, 8)`. Both ports are unused today.

`scenarios.py`:

- Add `"path_param": Scenario(path="/items/42", description="Route with one integer path parameter")` to `SCENARIOS`. Leave every preset list unchanged; `FULL_SCENARIOS` picks it up.

`vertebra_app.py`:

- Add `@native_app.get("/items/{item_id:int}")` with `def item(item_id: int) -> bytes:` returning `str(item_id).encode()`, and a one-line docstring.

Knowledge chapter, rebased on the text chapters 1, 2, 6, and 7 leave in it. Chapter 1 adds a section, so find both edits by heading, not number:

- The `make bench-ft` row names `vtb-ft-native-1w`, `vtb-ft-native-4w`, and `vtb-ft-native-8w`, and says each runs with `VERTEBRA_STRICT_FREE_THREADING=1`.
- The `scenarios.py` bullet names `path_param`.
- No figure, result, or link to a research note.

Edge cases:

- `_ft_env()` stays lazy: building `ALL_TARGETS` must not call `uv`.
- Static baseline targets do not serve `/items/42`, as they do not serve the data scenarios.

## Test Matrix

In `test_matrix_targets_and_scenarios.py`:

| Test | Assertion |
| --- | --- |
| `test_all_targets_have_unique_ports_and_preserve_original_seventeen` | Passes unchanged with the two new ports |
| `test_path_param_scenario_is_served_by_native_app` | `SyncTestClient(native_app).get(SCENARIOS["path_param"].path)` returns status 200 and body `b"42"` |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
uv run --no-sync mypy tools/benchmarks/targets.py tools/benchmarks/scenarios.py tools/benchmarks/apps/vertebra_app.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
uv run --no-sync pytest src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
flow okf validate
```

## Acceptance Criteria

- Every row passes, and the existing tests in both test files pass.
- `"$PYO3_PYTHON" -c 'from tools.benchmarks.targets import FREETHREADED_TARGETS; print(sorted(FREETHREADED_TARGETS))'` prints exactly `['vtb-ft-native-1w', 'vtb-ft-native-4w', 'vtb-ft-native-8w']`.
- The knowledge chapter's `make bench-ft` row and `scenarios.py` bullet read as the contract says, and `flow okf validate` reports nothing for that chapter.

[^targets]: repo:tools/benchmarks/targets.py::ALL_TARGETS
[^scenarios]: repo:tools/benchmarks/scenarios.py::SCENARIOS
[^app]: repo:tools/benchmarks/apps/vertebra_app.py
[^target-tests]: repo:src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
[^bench-knowledge]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
