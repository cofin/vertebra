---
type: Task
id: "ch06:t07"
chapter_id: ch06-monolith-rewrites
title: "Switch all callers, pyproject.toml, and finalize.rs to server/responses, delete _responses.py, and rebuild _vertebra"
description: "Atomically migrate every vertebra.server._responses import across src/py, src/rs/vertebra-py/src/asgi/finalize.rs, and pyproject.toml BLE001 per-file-ignores to vertebra.server.responses, retarget test monkeypatches to defining submodules, delete _responses.py, and rebuild _vertebra."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t04"
read_set:
  - "src/rs/vertebra-py/src/asgi/finalize.rs:235-260"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:415-440"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:885-900"
  - "pyproject.toml:410-428"
  - "src/py/tests/unit/framework/test_native_middleware_and_logging.py:1045-1065"
  - "src/py/tests/unit/server/test_dispatch.py:678-700"
  - "src/py/tests/unit/server/test_worker.py:468-500"
  - "src/py/tests/unit/server/test_asgi.py:1430-1448"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:318-334"
  - "src/py/tests/unit/server/test_worker_exceptions.py:280-296"
  - "src/py/tests/unit/server/test_vertebra_mount.py:610-628"
  - "src/py/tests/unit/testing/test_background_response_and_direct_submit.py:268-302"
files:
  - src/py/vertebra/server/_responses.py
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - pyproject.toml
  - src/py/vertebra/extensions/alchemy/exceptions.py
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/framework/_exceptions.py
  - src/py/vertebra/framework/problem_details.py
  - src/py/vertebra/server/_asgi/_runner.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_exception_policy.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_mount_pipeline.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_vertebra_mount.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_mounts.py
tests:
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/framework/test_exceptions.py
  - src/py/tests/unit/framework/test_htmx.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/framework/test_problem_details.py
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_mount_pipeline.py
  - src/py/tests/unit/server/test_mount_pipeline_rsgi.py
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/server/test_stream_trailers.py
  - src/py/tests/unit/server/test_vertebra_mount.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/telemetry/test_plugin.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7db01c75
sources:
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::ResponseContentType"
    title: "Legacy response module slated for deletion"
  - id: py-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_error_response_logged"
    title: "PyO3 finalizer importing vertebra.server._responses"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Ruff per-file-ignores entry for server/_responses.py"
tags:
  - refactoring
  - python
  - rust
  - clean-break
---

# Task ch06:t07 — Switch all callers, pyproject.toml, and finalize.rs to server/responses, delete _responses.py, and rebuild _vertebra

## Objective & Scope Boundary

Perform the atomic clean-break switchover from `vertebra.server._responses` to `vertebra.server.responses`, delete `src/py/vertebra/server/_responses.py`, update `pyproject.toml`, update `src/rs/vertebra-py/src/asgi/finalize.rs`, retarget test `monkeypatch.setattr` hooks and private-global reads to the defining submodules (`responses.streaming`, `responses.background`, `responses.coercion`), rebuild `vertebra._vertebra`, and verify both Rust and Python suites[^server-responses][^py-finalize][^pyproject]. Runs solo in Step 8 after `ch06:t04` (transitively after `ch06:t06`, `ch06:t46`, and all Phase 1 tasks) and before `ch06:t08` so no concurrent task runs `pytest` or builds Rust crates while `_vertebra` rebuilds.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/finalize.rs:235-260`, `:415-440`, and `:885-900` — three `"vertebra.server._responses"` imports (runtime stream submitter, runtime default error formatter, and inline Rust unit test helper).
- `pyproject.toml:410-428` — `[tool.ruff.lint.per-file-ignores]` entry `"src/py/vertebra/server/_responses.py" = ["BLE001"]`.
- `src/py/tests/unit/framework/test_native_middleware_and_logging.py:1045-1065`, `src/py/tests/unit/server/test_dispatch.py:678-700`, `src/py/tests/unit/server/test_worker.py:468-500`, `src/py/tests/unit/server/test_asgi.py:1430-1448`, `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:318-334`, `src/py/tests/unit/server/test_worker_exceptions.py:280-296`, `src/py/tests/unit/server/test_vertebra_mount.py:610-628`, and `src/py/tests/unit/testing/test_background_response_and_direct_submit.py:268-302` — monkeypatch hooks, mutable `_WORKER_EXECUTOR` checks, and `caplog` logger names.

## Contracts & Edge Cases

- Update `pyproject.toml` line 419: replace `"src/py/vertebra/server/_responses.py" = ["BLE001"]` with `"src/py/vertebra/server/responses/*.py" = ["BLE001"]`.
- Update all three occurrences of `vertebra.server._responses` in `src/rs/vertebra-py/src/asgi/finalize.rs` (lines 243, 423, and 892) to `vertebra.server.responses`.
- Update every match reported by `rg -l --no-ignore-vcs "server\._responses|from vertebra\.server import.*\b_responses\b" src/py/ src/rs/vertebra-* pyproject.toml` across all 17 production callers (including `server/_asgi/_runner.py` from `ch01:t15`, `server/_mounts.py` from `ch01:t16`, and `server/_guards.py` from `ch03:t02`) and all 24 test files (including `src/py/tests/unit/server/test_responses_fastpaths.py` from `ch04:t17` and all `from vertebra.server import ..., _responses` imports).
- Retarget test `monkeypatch.setattr` hooks, mutable-global inspections, and logger filters to the defining submodules:
  - `src/py/tests/unit/framework/test_native_middleware_and_logging.py:1054`, `src/py/tests/unit/server/test_mount_pipeline.py:88,487,892,914`, `src/py/tests/unit/server/test_mount_pipeline_rsgi.py:80,554`, `src/py/tests/unit/server/test_vertebra_mount.py:617-620`, and `src/py/tests/unit/server/test_worker.py:893-896`: retarget `submit_stream_frame` patches to `vertebra.server.responses.streaming` (or `TestResponseSink` where migrated by `ch04:t23`).
  - `src/py/tests/unit/server/test_dispatch.py:686,690` and `src/py/tests/unit/server/test_worker.py:475,492`: retarget `ThreadPoolExecutor` patches and mutable `_WORKER_EXECUTOR` inspections to `vertebra.server.responses.background`.
  - `src/py/tests/unit/server/test_asgi.py:1439`, `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:326`, and `src/py/tests/unit/server/test_worker_exceptions.py:288`: retarget `handle_exception_sync` patches to `vertebra.server.responses.coercion`.
  - `src/py/tests/unit/testing/test_background_response_and_direct_submit.py:272,295,728`: update `logger="vertebra.server._responses"` to `logger="vertebra.server.responses"`.
  - `src/py/tests/unit/server/test_responses_fastpaths.py`: update imports and `_cached_return_kind` assertions to `vertebra.server.responses` / `vertebra.server.responses.coercion`.
- Delete `src/py/vertebra/server/_responses.py`.
- Rebuild the native `_vertebra` extension via `make dev-ext EXT=core` before running `pytest` so Rust `finalize.rs` loads `vertebra.server.responses` at runtime.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Zero stale references | Run `rg -l --no-ignore-vcs "server\._responses\|from vertebra\.server import.*\b_responses\b" src/py/ src/rs/vertebra-* pyproject.toml` | Zero matches |
| Rust finalizer tests | Run `cargo test -p vertebra-py finalize` | All native error and stream finalize tests pass against `vertebra.server.responses` |
| Ruff without ignore override | Run `ruff check src/py/vertebra/server/responses/` | Passes cleanly with updated `pyproject.toml` |
| Retargeted Python response, dispatch, mount, and worker suites | Run all affected test suites including `test_responses_fastpaths.py` | Every monkeypatch, executor, streaming, and error-formatting test passes |

## Verification

```bash
test -z "$(rg -l --no-ignore-vcs "server\._responses|from vertebra\.server import.*\b_responses\b" src/py/ src/rs/vertebra-* pyproject.toml)"
rustfmt --edition 2024 --check src/rs/vertebra-py/src/asgi/finalize.rs
make dev-ext EXT=core
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py finalize -q
uv run --no-sync ruff check src/py/vertebra/server/ src/py/vertebra/testing/ src/py/vertebra/framework/_exceptions.py src/py/vertebra/framework/problem_details.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/server/test_stream_trailers.py src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_mount_pipeline_rsgi.py src/py/tests/unit/server/test_vertebra_mount.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/server/_responses.py` is deleted with zero compatibility shim.
- Zero matches remain for `server\._responses|from vertebra\.server import.*\b_responses\b` across `src/py/`, `src/rs/vertebra-*`, and `pyproject.toml`.
- `pyproject.toml` and `src/rs/vertebra-py/src/asgi/finalize.rs` reference `vertebra.server.responses`.
- `make dev-ext EXT=core`, `cargo test -p vertebra-py finalize`, `ruff check`, and all retargeted response/dispatch/mount/worker tests pass.

Patch submit_stream_frame on streaming, submit_batch_raw on coercion and ThreadPoolExecutor on background, including the embedded Rust test.
