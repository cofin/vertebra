---
type: Task
id: "ch02:t15"
chapter_id: ch02-shm-and-windows-ipc
title: "Add Windows CI cross-process SHM job and multi-worker vtb run integration test (#418)"
description: "Make integration/server/conftest.py process spawning and teardown Windows-compatible, add a multi-worker SHM vtb run test in test_vertebra_server.py, and add a windows-latest test job in .github/workflows/ci-full.yml."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: integration_acceptance
depends_on:
  - "ch02:t13"
  - "ch02:t14"
read_set:
  - ".github/workflows/ci-full.yml:1-78"
  - ".github/workflows/ci-full.yml:234-272"
  - "src/py/tests/integration/server/conftest.py:194-245"
  - "src/py/tests/integration/server/conftest.py:295-366"
  - "src/py/tests/integration/server/test_vertebra_server.py:187-265"
files:
  - .github/workflows/ci-full.yml
  - src/py/tests/integration/server/conftest.py
tests:
  - src/py/tests/integration/server/test_vertebra_server.py
estimated_loc: 115
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: ci-full
    resource: "repo:.github/workflows/ci-full.yml"
    title: "Full CI matrix workflow including platform runners"
  - id: srv-conftest
    resource: "repo:src/py/tests/integration/server/conftest.py::serve_vtb_run"
    title: "Live vtb run subprocess fixture and teardown"
  - id: srv-tests
    resource: "repo:src/py/tests/integration/server/test_vertebra_server.py"
    title: "Live vertebra-server integration test suite"
tags:
  - windows
  - ci
  - integration
  - shm
  - issue-418
completed_at: 2026-12-17T16:34:42Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#418` end-to-end verification. Make the live `vtb run` test harness (`conftest.py`) portable to Windows, add a 2-worker SHM `vtb run` integration test in `test_vertebra_server.py`, and add a `windows-latest` job in `.github/workflows/ci-full.yml` executing Rust and Python cross-process SHM, `SharedQueue`, `LeaseBroker`, and multi-worker `vtb run` tests [^ci-full] [^srv-conftest] [^srv-tests].

Scope boundaries:
- Do not modify `.agents/bundles/knowledge/**` directly (`ch07-live-cloud-and-db-tests` owns final OKF doc updates).

## Bounded Read Manifest

- `.github/workflows/ci-full.yml:1-78` — `gate` job inputs and PR label switches (`run_macos`) [^ci-full]
- `.github/workflows/ci-full.yml:234-272` — `test-rust-macos` runner pattern [^ci-full]
- `src/py/tests/integration/server/conftest.py:194-245` — `launch_vertebra_server` subprocess spawn/stop [^srv-conftest]
- `src/py/tests/integration/server/conftest.py:295-366` — `spawn_vtb_run`, `kill_process_group`, `serve_vtb_run` [^srv-conftest]
- `src/py/tests/integration/server/test_vertebra_server.py:187-265` — `vtb run` lifecycle tests including `kill_process_group` calls at lines 221 and 251 [^srv-tests]

## Symbol & Signature Contracts

1. **`src/py/tests/integration/server/conftest.py`**:
   - Add optional keyword `workers: int = 1` to `spawn_vtb_run` and `serve_vtb_run` (passing `str(workers)` to `--workers`).
   - Update `kill_process_group(proc: subprocess.Popen[str], sig: int | None = None) -> None` so callers do not need to reference `signal.SIGKILL` on Windows: when `sig is None`, force-kill (`os.killpg(proc.pid, signal.SIGKILL)` when `hasattr(os, "killpg")`, else `proc.kill()`); when `sig is not None`, send `os.killpg(proc.pid, sig)` on POSIX or `proc.terminate()` on Windows.
   - Guard `start_new_session=True` / `os.killpg` / `signal.SIGKILL` across `launch_vertebra_server` (line 241), `spawn_vtb_run` (line 322), and `serve_vtb_run` (lines 360-364) using `hasattr(os, "killpg")` (`creationflags=subprocess.CREATE_NEW_PROCESS_GROUP` on Windows, `kill_process_group(proc, signal.SIGTERM)` on soft stop, and `kill_process_group(proc)` on timeout).
2. **`src/py/tests/integration/server/test_vertebra_server.py`**:
   - Update lines 221 and 251 in `test_vertebra_server_aborts_startup_when_lifespan_fails` and `test_vertebra_server_aborts_startup_before_lifespan_when_app_import_fails` to call `kill_process_group(proc)` instead of `kill_process_group(proc, signal.SIGKILL)` so the Windows CI `-k` filter does not raise `AttributeError` on `signal.SIGKILL`.
   - Add `test_vertebra_server_shm_multi_worker_roundtrip(tmp_path: Path) -> None` launching `serve_vtb_run(tmp_path, "shm", ..., workers=2)` with an endpoint returning `{"pid": os.getpid()}`, sending concurrent/sequential HTTP requests, and asserting HTTP 200 responses with valid worker PIDs distinct from the supervisor process.
3. **`.github/workflows/ci-full.yml`**:
   - Add `run_windows` gate input/output (enabled on `main`, `workflow_dispatch`, `full-ci` label, or `windows` label, mirroring `run_macos`).
   - Add `test-windows` (`runs-on: windows-latest`) job that builds `vertebra-core` (`_vertebra`) and `vertebra-server` (`vtb`), runs `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http --features tls,compression`, and runs `uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/extensions/broker/ src/py/tests/unit/db/test_registry.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/server/test_pubsub_bridge.py src/py/tests/integration/server/test_vertebra_server.py -k "shm or broker or SharedQueue or multi_worker" -q --tb=short`.

## Edge Cases & Error Semantics

- **Windows process termination in `conftest.py`**: Calling `os.killpg` or referencing `signal.SIGKILL` raises `AttributeError` on `win32`; use `hasattr(os, "killpg")` and `proc.terminate()` / `proc.kill()` guards.
- **No live Windows runner on Linux host**: Validate YAML syntax and run the multi-worker SHM integration test on Linux; note live `windows-latest` runner execution in `ch07` handoff notes if not triggered before PR merge.

## Public-Seam Test Blueprint

- **`src/py/tests/integration/server/test_vertebra_server.py`**:
  - Multi-worker `vtb run` (`workers=2`, `topology="shm"`) round-trip test verifying requests succeed across 2 SHM worker processes.

## Verification

- `uv run --no-sync ruff check src/py/tests/integration/server/conftest.py src/py/tests/integration/server/test_vertebra_server.py`
- `uv run --no-sync mypy src/py/tests/integration/server/conftest.py src/py/tests/integration/server/test_vertebra_server.py`
- `uv run --no-sync pytest src/py/tests/integration/server/test_vertebra_server.py -k "shm or multi_worker" -q --tb=short`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features`

## Acceptance Criteria

- Multi-worker `vtb run` (`workers=2`, `topology="shm"`) passes in `test_vertebra_server.py`.
- `.github/workflows/ci-full.yml` defines the `windows-latest` cross-process SHM CI job (`test-windows`).
- Ruff, Mypy, Windows `cargo check`, and targeted integration pytest pass.

## Notes & Discoveries

- Note for `ch07` OKF limitations: `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md` and `gotchas/shm-and-cross-platform-ipc.md` will be updated in `ch07` to record Windows SHM/Named-Pipe/SharedQueue/TTL-eviction support and note whether live `windows-latest` CI has executed `test-windows`.
- `windows-latest` live execution of `test-windows` in `.github/workflows/ci-full.yml` remains unverified on this Linux host (YAML validated via `yaml.safe_load`; `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` passed, while `vertebra-http` cross-check on Linux fails in `zstd-sys`/`aws-lc-sys` build scripts due to missing MSVC `lib.exe`/C compiler).
- `test_vertebra_server.py -k "shm or multi_worker"` passed all 24 selected tests on Linux with `HTTP_PROXY`/`HTTPS_PROXY` unset (the `websockets` sync client fails localhost connections with `InvalidProxyStatus` when proxy environment variables are present).
