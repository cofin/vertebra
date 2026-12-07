---
type: Task
id: "ch12-tooling-enforcement:t23"
chapter_id: ch12-tooling-enforcement
title: "Enable PLC0415 and TC006"
description: "Enable function-local import and quoted cast type rules, fix residual hits in production and tools, and delete the two function-scoped import scanners."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t11"
  - "ch12-tooling-enforcement:t14"
  - "ch12-tooling-enforcement:t22"
read_set:
  - "pyproject.toml"
  - "src/py/tests/unit/test_import_boundaries.py"
  - "tools/benchmarks/provider_stream.py"
files:
  - "pyproject.toml"
  - "src/py/tests/unit/test_import_boundaries.py"
  - "tools/benchmarks/provider_stream.py"
  - "src/py/vertebra/**/*.py"
  - "tools/**/*.py"
tests:
  - "src/py/tests/unit/test_import_boundaries.py"
  - "src/py/tests/unit/tools/test_bench_runner_hooks.py"
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 480609da
last_reviewed_commit: null
verification_evidence: "Baseline 52 PLC0415 + 139 TC006; temp proof rejected local import with PLC0415; 4 ignores (tests + 3 lazy __getattr__ modules); 809 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 480609da
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: scout-tests
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: source-scanner inventory"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: provider-stream
    resource: tools/benchmarks/provider_stream.py
    title: "Provider stream benchmark"
  - id: ch11-handoff
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/spec.md
    title: "Scanner hand-off table and post-ch11 test layout"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, acceptance line, and Cross-Chapter Ordering"
tags:
  - lint
  - ruff
  - imports
---

# Enable PLC0415 and TC006

## Objective & Scope Boundary

Two scanners in `src/py/tests/unit/test_import_boundaries.py` check for function-scoped imports: `test_scanned_modules_have_no_function_scoped_imports` over the scanned framework subtrees, and `test_queues_config_has_no_function_scoped_imports` over `extensions/litestar/queues/config.py` [^ch11-handoff] [^scout-tests]. Ruff `PLC0415` replaces both. `TC006` (quoted `cast` types) is autofixable and lands with it [^scout]. This task enables the rules, fixes residual hits, and deletes the two scanners.

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `src/py/tests/unit/test_import_boundaries.py`: the two scanners above and the `_SCANNED_SUBTREES` and `_iter_scanned_python_files` helpers [^ch11-handoff]
- `provider_stream.py::_provider` and `_consume` function-local imports [^provider-stream]
- `uv run --no-sync ruff check src/py/vertebra tools docs/examples --select PLC0415,TC006` output

## Contracts & Edge Cases

- Baseline on the planning tree: `PLC0415` reports 39 hits in `src/py/vertebra` and 12 in `tools`; `TC006` reports 22 outside tests. In production, 18 `PLC0415` hits sit inside lazy-export `__getattr__` functions in `vertebra/__init__.py`, `vertebra/_typing.py`, and `vertebra/typing.py`. Rerun the counts and record them in `verification_evidence`.
- Add `"PLC0415"` and `"TC006"` to `select`.
- `[tool.ruff.lint.per-file-ignores]` for `PLC0415`, both within the root acceptance line [^root-spec]:
  - `"src/py/tests/**"`. Tests import inside functions after patching `sys.modules`.
  - Each module whose lazy `__getattr__` imports are its purpose: `src/py/vertebra/__init__.py`, `src/py/vertebra/_typing.py`, and `src/py/vertebra/typing.py`, plus any module chapters 1-11 leave in the same form. The scanner exempted `__getattr__` too. Fix every non-`__getattr__` hit in these files first (on the planning tree, `_typing.py::show`), because the ignore covers the whole file. Record each ignored file and its reason in `verification_evidence`.
- Convert lazy optional imports in `src/py/vertebra/cli/plugin_registry.py` (9 sites) and `src/py/vertebra/cache/_{sync,async}.py` (9 sites) to `vertebra.utils.module_loader.import_optional`; do **not** hoist optional host or driver packages to module top.
- Other production hits move to module top, under `TYPE_CHECKING`, or to `vertebra.utils.module_loader.import_optional` for optional dependencies. Packages that chapters 5 and 7 moved to the shared `lazy_exports` helper need no ignore.
- `provider_stream.py` imports move to module top. Other `tools` hits are fixed the same way.
- `TC006` is autofixable: `ruff check --fix --select TC006`.
- Proof: write a temporary file in a temporary directory outside the repository that contains one representative violation. Run the narrowed rule on it, confirm it fails, then delete the file. Record the command and output in `verification_evidence` before deleting any scanner. Use `def f(): import json`.
- Delete `test_scanned_modules_have_no_function_scoped_imports`, `test_queues_config_has_no_function_scoped_imports`, and the `_SCANNED_SUBTREES` and `_iter_scanned_python_files` helpers once no remaining test uses them. The five permanent import-boundary gates in the file stay.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Local import in temp file | `def f(): import json` | `PLC0415` error |
| Test file local import | Any `src/py/tests` file | No error |
| Lazy-export module | `vertebra/__init__.py::__getattr__` | No error |
| Queues config | `extensions/litestar/queues/config.py` | No error with no ignore |
| Provider stream bench | `test_bench_runner_hooks.py` | Pass |
| Boundary gates | `unit/test_import_boundaries.py` | Pass without the two scanners |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/tools/test_bench_runner_hooks.py -q --tb=short
```

## Acceptance Criteria

- `PLC0415` and `TC006` pass repo-wide. `PLC0415` ignores cover only `src/py/tests/**` and the recorded lazy-export modules.
- Both function-scoped import scanners are gone from `unit/test_import_boundaries.py`, and its import-boundary gates pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^scout-tests]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: source-scanner inventory.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^provider-stream]: `tools/benchmarks/provider_stream.py` — Provider stream benchmark.
[^ch11-handoff]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/spec.md` — Scanner hand-off table and post-ch11 test layout.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, acceptance line, and Cross-Chapter Ordering.
