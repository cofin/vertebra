---
type: Task
id: "ch06-performance-optimizations:t17"
chapter_id: ch06-performance-optimizations
title: "Verify before/after benchmarks, free-threaded safety, and OKF knowledge chapters"
description: "Compare before/after micro.py JSON and Rust Criterion pre-ch06 baselines, verify free-threaded Python 3.14t/3.15t safety, and update the three matching OKF knowledge chapters."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch06-performance-optimizations:t02"
  - "ch06-performance-optimizations:t03"
  - "ch06-performance-optimizations:t04"
  - "ch06-performance-optimizations:t05"
  - "ch06-performance-optimizations:t06"
  - "ch06-performance-optimizations:t08"
  - "ch06-performance-optimizations:t09"
  - "ch06-performance-optimizations:t10"
  - "ch06-performance-optimizations:t12"
  - "ch06-performance-optimizations:t13"
  - "ch06-performance-optimizations:t15"
  - "ch06-performance-optimizations:t16"
read_set:
  - ".agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md:1-140"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:1-140"
  - ".agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:1-140"
  - "tools/benchmarks/micro.py:880-945"
  - "src/rs/vertebra-http/Cargo.toml:90-105"
  - "src/py/tests/unit/test_freethreaded_gil.py:1-60"
files:
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
tests: []
estimated_loc: 110
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-okf-bench
    resource: .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "OKF benchmark suite and free-threaded Python guide"
  - id: src-okf-py-hotpath
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: "OKF Python hot-path caching and async dispatch patterns"
  - id: src-okf-rust-ffi
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: "OKF PyO3 FFI and GIL discipline patterns"
  - id: src-micro-bench
    resource: tools/benchmarks/micro.py
    title: "Python microbenchmark harness"
  - id: src-http-cargo
    resource: src/rs/vertebra-http/Cargo.toml
    title: "Rust vertebra-http Criterion benchmark targets"
tags:
  - docs
  - okf
  - benchmarks
  - free-threaded
  - performance
---

# Task t17: Verify Before/After Benchmarks, Free-Threaded Safety, and OKF Knowledge Chapters

## Objective & Scope Boundary

Verify same-machine before/after performance deltas across Python `tools/benchmarks/micro.py` [^src-micro-bench] and Rust Criterion benchmarks [^src-http-cargo] after `t01` through `t16` land. Confirm `import_vertebra_app_ms < 150ms` and free-threaded Python `3.14t`/`3.15t` safety across lock and shared-state optimizations (`t03`, `t04`, `t06`, `t10`). Update the three matching OKF knowledge chapters [^src-okf-bench] [^src-okf-py-hotpath] [^src-okf-rust-ffi] in present tense with zero standalone `---` rules and truth blocks under 40 lines. Do not edit production code in this task.

## Bounded Read Manifest

- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md:1-140`: Inspect truth block, sources, and microbenchmark suite table.
- `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:1-140`: Inspect truth block, parameter extraction, middleware pipeline, and async dispatch sections.
- `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md:1-140`: Inspect truth block, `Headers`, ASGI/WSGI scopes, SHM response locking, and `LeaseBroker` GIL rules.
- `tools/benchmarks/micro.py:880-945`: Inspect registered microbenchmarks and `import_ms` keys.
- `src/rs/vertebra-http/Cargo.toml:90-105`: Inspect `server_throughput`, `static_serving`, and `sse_hub` Criterion benchmark targets.
- `src/py/tests/unit/test_freethreaded_gil.py:1-60`: Inspect free-threaded GIL discipline unit tests.

## Contracts & Edge Cases

- **Pre-chapter baseline prerequisite (recorded before Step 1 starts)**:
  - Capture same-machine baselines prior to `t01`..`t16` edits using:
    - `uv run --no-sync python -m tools.benchmarks.micro --iterations 200 --json > /tmp/ch06-micro-before.json`
    - `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --save-baseline pre-ch06`
- **Post-chapter before/after comparison**:
  - Run `micro.py --iterations 200 --json > /tmp/ch06-micro-after.json` and compare before vs after `import_ms` (`import_vertebra_app_ms < 150.0`) and all 15 `samples` (`median_ns` and `ops_per_sec`).
  - Run `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --baseline pre-ch06` to compare Rust `perf-01` and `perf-12` (`t08`, `t09`) before/after deltas.
  - Run free-threaded `3.14t`/`3.15t` verification covering `t03`, `t04`, `t06`, and `t10` (`test_freethreaded_gil.py`, `test_serializers.py`, `test_di_context.py`, `test_cache.py` under `-X gil=0` or `make bench-ft` when a free-threaded interpreter is installed, plus standard `pytest test_freethreaded_gil.py`).
- Update `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` [^src-okf-bench]:
  - Document `import_vertebra_app_ms` (`from vertebra import Vertebra, get`, `< 150ms` target) alongside `import_vertebra_ms` and `import_vertebra_framework_ms`, plus the `pre-ch06` Criterion baseline workflow (`server_throughput`, `static_serving`, `sse_hub`). Add `tools/benchmarks/micro.py` to `sources:` with a matching footnote if missing.
- Update `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` [^src-okf-py-hotpath]:
  - Document deferred startup imports (`stores.py`, `_app.py`), direct header extraction (`<= 4` headers), positional `RequestParams.compile_positional_extractor`, and `_WorkerRuntime.app_middleware_pipeline` forwarding in `dispatch_batch`.
  - Document lock-free copy-on-write serializer snapshots (`_json.py`, `_msgpack.py`), eager root vs lazy striped child `DIContext` fields, and `gc=False` on the 4 verified acyclic security structs in `_principal.py`. Also document `MemoryCache` `Lock` and in-place overwrite, plus lazy async error metadata via 4-tuple `drive_native_batch` and `HandlerSpec.error_method`/`error_path`.
  - Refresh post-`ch01` renamed class references in touched sections (`DirectRouteDispatcher`, `TypeCodecRegistry`).
- Update `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` [^src-okf-rust-ffi]:
  - Document `HeadersBacking.Snapshot`, `Option`-returning `Headers`/`AsgiScope`/`WsgiEnviron` lookups, direct `PyList_New`, single-pass ASGI/WSGI materialization with canonical `HTTP_*` extras deduplication, and `msgspec.Struct` fast-path finalization plus direct `JSONSerializer._encoder.encode` binding.
  - Document pre-extracted single-lock `submit_batch_raw`, lock-free `LeaseBroker.try_acquire` fast path before `py.detach`, `PyOnceLock`-cached `asyncio._get_running_loop`, and 4-tuple lazy `ProtocolFinalizer.Native.error_meta`.
- Edge cases: Keep every truth block `<= 40` lines, keep every `sources:` entry paired with a body citation and `[^id]:` footnote, and use zero standalone `---` body rules so `bb validate` and `make review-check` both exit cleanly.

## Test Matrix

- Compare `/tmp/ch06-micro-before.json` vs `/tmp/ch06-micro-after.json` confirming `import_ms["import_vertebra_app_ms"] < 150.0` and healthy `ops_per_sec` across all 15 microbenchmark samples.
- Run Criterion `--baseline pre-ch06` across `server_throughput`, `static_serving`, and `sse_hub` verifying zero regressions on `t08`/`t09`.
- Run free-threaded `3.14t`/`3.15t` checks (`python -X gil=0 -m pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/cache/test_cache.py -q` via `.venv-ft` or `make bench-ft`) and standard `uv run --no-sync pytest src/py/tests/unit/test_freethreaded_gil.py -q`.
- Run `make lint-all` and `make review-check` to verify all Python, Rust, TypeScript, stubtest, and OKF bundle invariants pass together.

## Verification

Run post-chapter microbenchmark comparison, Criterion baseline diff, free-threaded checks, static lint checks, and bundle validation:

```bash
uv run --no-sync python -m tools.benchmarks.micro --iterations 200 --json > /tmp/ch06-micro-after.json
uv run --no-sync python -c "import json; b, a = json.load(open('/tmp/ch06-micro-before.json')), json.load(open('/tmp/ch06-micro-after.json')); print('import_ms:', a['import_ms']); assert a['import_ms']['import_vertebra_app_ms'] < 150.0; print({k: round(a['samples'][k]['ops_per_sec'] / max(b['samples'][k]['ops_per_sec'], 1e-9), 2) for k in a['samples'] if k in b['samples']})"
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --baseline pre-ch06
uv run --no-sync pytest src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
if [ -x .venv-ft/bin/python ]; then .venv-ft/bin/python -X gil=0 -m pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/cache/test_cache.py -q --tb=short; else make bench-ft SCENARIOS=multiworker; fi
make lint-all
make review-check
```

## Acceptance Criteria

- [ ] Same-machine before/after `micro.py` comparison reports `import_vertebra_app_ms < 150.0` and healthy throughput across all 15 microbenchmark samples.
- [ ] Rust Criterion `--baseline pre-ch06` completes across `server_throughput`, `static_serving`, and `sse_hub` with zero regressions.
- [ ] Free-threaded Python `3.14t`/`3.15t` verification passes across lock, serializer, `DIContext`, and cache suites (`t03`, `t04`, `t06`, `t10`).
- [ ] All three OKF knowledge chapters reflect `perf-01` through `perf-14` accurately in present tense with valid truth blocks and source footnotes.
- [ ] `make lint-all` and `make review-check` exit with code 0.

[^src-okf-bench]: `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — OKF benchmark suite and free-threaded Python guide.
[^src-okf-py-hotpath]: `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` — OKF Python hot-path caching and async dispatch patterns.
[^src-okf-rust-ffi]: `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` — OKF PyO3 FFI and GIL discipline patterns.
[^src-micro-bench]: `tools/benchmarks/micro.py` — Python microbenchmark harness.
[^src-http-cargo]: `src/rs/vertebra-http/Cargo.toml` — Rust vertebra-http Criterion benchmark targets.
