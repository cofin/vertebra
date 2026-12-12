---
type: Task
id: "perf-headroom:ch05:t10"
chapter_id: ch05-async-completion-path
title: MSSQL re-exports the sync helper
description: vertebra-mssql drops its copy of run_sync_with_completion_queue and re-exports the vertebra-db function, as Sybase does.
status: stable
state: pending
priority: P3
verification_strategy: static_validation
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-mssql/src/py_client.rs
  - src/rs/vertebra-mssql/src/lib.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-sybase/src/runtime.rs
files:
  - src/rs/vertebra-mssql/src/py_client.rs
tests: []
estimated_loc: 25
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: mssql-copy
    resource: repo:src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue
    title: "MSSQL copy"
  - id: db-original
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "Shared original"
  - id: sybase-reexport
    resource: repo:src/rs/vertebra-sybase/src/runtime.rs
    title: "Re-export pattern"
tags: [cleanup, mssql]
---

# ch05:t10 — MSSQL Re-Exports the Sync Helper

## Objective & Scope Boundary

`vertebra-mssql` defines `run_sync_with_completion_queue`[^mssql-copy] with the same body as the `vertebra-db` function[^db-original] (R5.8). Replace the definition with `pub(crate) use vertebra_db::py_async::run_sync_with_completion_queue;`, the pattern `vertebra-sybase` uses.[^sybase-reexport]

`lib.rs` keeps `pub(crate) use py_client::run_sync_with_completion_queue;`, so `cursor.rs` and every call site stay as they are.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/py_client.rs` — the function and the imports it alone uses (`SyncCompletionQueue`, possibly `db_runtime_handle`).
- `src/rs/vertebra-mssql/src/lib.rs` — the crate-level re-export.
- `src/rs/vertebra-sybase/src/runtime.rs` — the re-export line.

## Contracts & Edge Cases

- Diff the two bodies first. Proceed only when they match apart from visibility and the doc comment; otherwise keep the copy and record the difference.
- Remove imports that become unused; Clippy reports them.
- Search `rg -n 'run_sync_with_completion_queue' src/rs/vertebra-mssql` before and after. The same call sites resolve, through the re-export.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo test -p vertebra-mssql` | Passes unchanged |
| `src/py/tests/unit/db/adapters/mssql` | Passes after the release rebuild in Verification |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-mssql --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-mssql)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-mssql/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._mssql
uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

## Acceptance Criteria

- `vertebra-mssql` has no function named `run_sync_with_completion_queue`.
- Every listed check passes.

[^mssql-copy]: repo:src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue
[^db-original]: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
[^sybase-reexport]: repo:src/rs/vertebra-sybase/src/runtime.rs
