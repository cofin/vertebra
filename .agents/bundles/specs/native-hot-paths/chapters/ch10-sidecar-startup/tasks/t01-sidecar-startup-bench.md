---
type: Task
id: native-hot-paths:ch10:t01
chapter_id: ch10-sidecar-startup
title: Synthetic sidecar startup bench
description: Add a script that builds a synthetic 78 MB, 3,500-file sidecar stage, links the real launcher, and reports cold launch, warm launch, payload build time, and Python-held memory as JSON.
status: draft
state: completed
priority: high
verification_strategy: unit-test-of-stage-generator-plus-recorded-baseline
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/build/packaging/targets.py
  - src/py/tests/unit/build/test_sidecar_runtime.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
  - tools/scripts/smoke_vtb_run.py
files:
  - tools/scripts/sidecar_startup_bench.py
tests:
  - src/py/tests/unit/tools/test_sidecar_startup_bench.py
estimated_loc: 220
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec section 2.12
tags: [benchmark, sidecar, packaging]
---
# Synthetic sidecar startup bench

## Objective & Scope Boundary

Give every later task in this chapter one command that produces its before and after number. [^chapter-spec] The script uses the real `OnefileBuilder.build_native_sidecar` and the real launcher. It changes no production module. Run it on the unchanged tree first and record the baseline in this worksheet.

## Bounded Read Manifest

Read chapter spec section 2.12. Read `OnefileBuilder.build_native_sidecar` and `_verify_sidecar_distribution` for the stage layout the builder accepts. Read the `native_runtime` fixture in `test_sidecar_runtime.py` for how a stub executable is compiled with `cc`. Read `tools/scripts/smoke_vtb_run.py` for argument parsing and output style.

## Contracts & Edge Cases

- Entry point: `uv run --no-sync python -m tools.scripts.sidecar_startup_bench`.
- Options: `--files` (default 3500), `--size-mb` (default 78), `--compression` (`zlib` or `zstd`, default `zlib`), `--runs` (default 10), `--workdir` (default a temporary directory).
- `synthetic_stage(root: Path, target: BuildTarget, *, files: int, size_bytes: int, seed: int = 0) -> Path` writes the stage and returns it. It is deterministic for a given seed.
- Stage layout: `runtime/bin/python3` and `bin/vertebra-server` are stub executables compiled with `cc` from `int main(void) { return 0; }`. `__main__.py` is one line. `site-packages/` holds the generated files across at least 40 directories.
- File content is 70 percent text built from a seeded vocabulary and 30 percent seeded random bytes, so compression ratios are realistic.
- `manifest.json` carries `target.rust_triple`, `target.python_version`, `runtime.python`, `runtime.server_sha256`, and `server_binary`, so `_verify_sidecar_distribution` accepts the stage.
- The script builds the sidecar, then runs it once with a fresh `VERTEBRA_CACHE_DIR` for the cold time and `--runs` more times for warm times.
- It measures the payload step alone by calling the builder's payload method under `tracemalloc` and `time.perf_counter`.
- Output is one JSON object written through `vertebra.utils.serializers`: `files`, `tree_bytes`, `payload_bytes`, `launcher_bytes`, `payload_seconds`, `payload_python_peak_bytes`, `build_seconds`, `cold_seconds`, `warm_seconds_median`, `warm_seconds_min`.
- The script exits 2 with a one-line message when `cc` or `cargo` is missing or the host is not a sidecar staging target.
- The stub interpreter exits at once, so launch time is the launcher's own work.
- Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`, value objects as `msgspec.Struct(frozen=True, gc=False)`.

## Test Matrix

| Behavior | Test | Expectation |
| --- | --- | --- |
| Stage size and count | `test_synthetic_stage_matches_requested_shape` | `files=50`, `size_bytes=262144` yields 50 files under `site-packages/` and a total within 1 percent |
| Determinism | `test_synthetic_stage_is_deterministic` | Two stages with one seed have equal SHA-256 for every generated file |
| Builder accepts the stage | `test_synthetic_stage_passes_sidecar_verification` | `OnefileBuilder(stage, target)._verify_sidecar_distribution()` returns; skipped when `cc` is absent or the host is not a staging target |

The tests do not invoke Cargo.

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix tools/scripts/sidecar_startup_bench.py src/py/tests/unit/tools/test_sidecar_startup_bench.py
uv run --no-sync ruff format tools/scripts/sidecar_startup_bench.py src/py/tests/unit/tools/test_sidecar_startup_bench.py
uv run --no-sync mypy tools/scripts/sidecar_startup_bench.py
uv run --no-sync pytest src/py/tests/unit/tools/test_sidecar_startup_bench.py -q
```

The baseline run is a measurement, not a gate, and takes longer because it compiles the launcher:

```bash
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zlib
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zstd
```

## Acceptance Criteria

- The three tests pass.
- Both baseline runs complete on the unchanged launcher and their JSON is pasted into the table below.
- The zlib `warm_seconds_median` is within a factor of two of the reviewer's 0.90 s, or the difference is explained in one line.

| Run | `warm_seconds_median` | `cold_seconds` | `payload_seconds` | `payload_python_peak_bytes` | `payload_bytes` |
| --- | --- | --- | --- | --- | --- |
| Reviewer, zlib | 0.90 s | not reported | not reported | not reported | not reported |
| Executor baseline, zlib | 1.0119 s | 1.5395 s | 5.0943 s | 174,019,253 | 39,928,812 |
| Executor baseline, zstd | 0.9068 s | 1.3514 s | 41.6521 s | 206,525,837 | 35,020,623 |

## Notes & Discoveries

- Baseline host: Apple M1 Max, macOS, HEAD `dd43135e` launcher, load average 15 to 25 during the runs (shared machine with other chapter workers). Stage: 3,500 files, 81,822,909 bytes (78 MiB), seed 0.
- zlib baseline JSON: `launcher_bytes` 40,502,128, `build_seconds` 10.08, `warm_seconds_min` 0.9645. zstd baseline JSON: `launcher_bytes` 35,808,368, `build_seconds` 50.417, `warm_seconds_min` 0.8727.
- The zlib `warm_seconds_median` (1.01 s) is within a factor of two of the reviewer's 0.90 s.
- `payload_python_peak_bytes` is about 2.1 times the tree size for zlib and 2.5 times for zstd, which matches the three in-memory copies the chapter spec describes.

[^chapter-spec]: [Chapter spec](../spec.md) — measurement plan and targets.
