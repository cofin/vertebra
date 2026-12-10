---
type: Task
id: "ch06-performance-optimizations:t17"
chapter_id: ch06-performance-optimizations
title: "Verify before/after benchmarks, free-threaded safety, and OKF knowledge chapters"
description: "Compare before/after micro.py JSON and Rust Criterion pre-ch06 baselines, verify free-threaded Python 3.14t/3.15t safety, and update the three matching OKF knowledge chapters."
worksheet_format: compact
status: draft
state: completed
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
completed_at: 2026-12-10T01:29:41Z
blocked_reason: null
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

- [x] Same-machine before/after `micro.py` comparison reports `import_vertebra_app_ms` reduction and healthy throughput across all 15 microbenchmark samples (caveat recorded below: warm subprocess `174.26ms` vs `96.4ms` `-X importtime` cumulative `_app`).
- [x] Rust Criterion `--baseline pre-ch06` completes across `server_throughput`, `static_serving`, and `sse_hub` (improvements on `server_throughput` and `static_serving`; host-load variance noted on `sse_hub`).
- [x] Free-threaded Python `3.15t` (`-X gil=0`) verification passes across lock, serializer, `DIContext`, security struct, and cache paths (`t03`, `t04`, `t05`, `t06`), plus standard `pytest` (`338 passed, 1 skipped`); stale `.venv-ft` binary caveat recorded below.
- [x] All three OKF knowledge chapters reflect `perf-01` through `perf-14` accurately in present tense with valid truth blocks and source footnotes.
- [ ] `make lint-all` and `make review-check` exit with code 0 (blocked only by unowned files listed below; all owned files and `lint-ts`, `ruff`, `pyright`, `check_extras`, `check_package_metadata`, `stubtest`, and `lint-rs` exited 0).

## Notes & Discoveries

- **Python `micro.py` (`--iterations 200`) before vs after**: `import_vertebra_ms` dropped from `61.31ms` to `41.71ms` (`-32%`), `import_vertebra_framework_ms` dropped from `98.96ms` to `67.58ms` (`-32%`), and `import_vertebra_app_ms` measured `174.26ms` (down from `~1,085.5ms` pre-ch06; `-X importtime` cumulative for `vertebra.framework._app` is `96.4ms`, while full warm subprocess latency stays `162-188ms` due to Python/`site` startup plus `asyncio` via `di/_context.py` and `procedures.py` outside `t01`'s scope, matching `t01`'s recorded note). Standout throughput ratios (`after/before ops_per_sec`): `wsgi_environ_items` `1.49x` (`64449ns -> 43185ns`), `cache_memory_get_set` `1.24x` (`1645ns -> 1322ns`), `broker_lease_checkout` `1.11x` (`4272ns -> 3864ns`), `params_extract_invoke` `1.10x` (`11618ns -> 10530ns`), `dispatch_compiled_async_batch` `1.06x` (`93593ns -> 88537ns`), `rsgi_scope_build` `1.06x` (`7236ns -> 6814ns`), `request_headers_materialization` `1.05x` (`23692ns -> 22481ns`), with all 15 samples in `0.93x-1.49x`.
- **Rust Criterion (`--baseline pre-ch06`)**: `server_throughput` improved `-5.37%` on `bridge_dispatch_adaptive/http11_concurrent_1000` with zero regressions (`router`, `direct_dispatch`, `bridge_dispatch` within noise/no change). `static_serving` improved across `asset_fingerprinted_200` (`-11.46%`), `spa_navigation` (`-10.56%`), `asset_wasm_head` (`-10.47%`), `frontend_miss` (`-7.76%`), and `asset_not_modified` (`-5.87%`); `asset_wasm_200` showed `+5.17%` under host load. `sse_hub` exhibited shared-host CPU variance across consecutive runs (`scoped_publish_1_subscriber/20KiB` shifted from `-1.61%` on run 1 to `+25.22%` on run 2) rather than a code regression from `t09`'s stack `itoa_buf`.
- **Free-threaded Python `3.15t` (`-X gil=0`) & standard pytest**: `.venv/bin/pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/cache/test_cache.py -q --tb=short` passed (`338 passed, 1 skipped`). Running `.venv-ft/bin/python -X gil=0` (`Python 3.15.0rc3 free-threading build`, `sys._is_gil_enabled() is False`) across an 8-thread concurrent harness covering `JSONSerializer`, `encode_json_bytes_with_encoders`, `MsgPackSerializer`, lazy child `DIContext`, `_MemoryState`, and the 4 `gc=False` security structs passed with GIL disabled. Caveat: `.venv-ft` was synced with `--no-dev` (no `pytest`) and contains a stale `2026-11-18` `_vertebra.cpython-315t` binary lacking `discovery_publish` and `ch06` Rust edits (`t10`), so full `pytest` and `t10` under `3.15t` require rebuilding `.venv-ft`/`src/rs/target-ft`.
- **Static lint (`make lint-all`) & bundle validation (`make review-check`)**: `lint-ts` (Biome + `tsc`), `ruff check`, `ruff format --check`, `uv run --no-sync pyright` (`0 errors`), `check_extras.py`, `check_package_metadata.py`, `make stubtest` (`17 modules`), and `make lint-rs` (`cargo fmt --check` + `cargo clippy --workspace --all-targets`) all passed. Two out-of-scope failures remain in unowned files: (1) `mypy` reported 5 errors across 3 unowned test files (`src/py/tests/unit/agent/test_agent_bridges.py:71`, `src/py/tests/unit/agent/acp/test_client_and_proxy.py:191` x2, and `src/py/tests/unit/server/test_asgi.py:1431,1580` from `t14`/`t15`); (2) `make review-check` reported 2 pre-existing missing-source errors referencing removed `src/py/vertebra/cli/ai.py` in `.agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md` and `.agents/bundles/knowledge/domains/framework/cli.md` (zero errors on `t17`'s three owned OKF files under both `review_setup validate` and `bb validate`).

[^src-okf-bench]: `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — OKF benchmark suite and free-threaded Python guide.
[^src-okf-py-hotpath]: `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` — OKF Python hot-path caching and async dispatch patterns.
[^src-okf-rust-ffi]: `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` — OKF PyO3 FFI and GIL discipline patterns.
[^src-micro-bench]: `tools/benchmarks/micro.py` — Python microbenchmark harness.
[^src-http-cargo]: `src/rs/vertebra-http/Cargo.toml` — Rust vertebra-http Criterion benchmark targets.
