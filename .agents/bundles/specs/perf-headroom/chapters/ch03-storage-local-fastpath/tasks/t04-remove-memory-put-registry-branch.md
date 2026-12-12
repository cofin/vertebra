---
type: Task
id: "perf-headroom:ch03:t04"
chapter_id: ch03-storage-local-fastpath
title: Remove the unreachable registry branch
description: Delete the metadata-registry removal inside try_put_memory_sync, which runs only on memory engines while the registry exists only on file engines.
status: stable
state: pending
priority: P3
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/lib.rs
files:
  - src/rs/vertebra-storage/src/store/engine.rs
tests:
  - src/rs/vertebra-storage/tests/it/engine.rs
estimated_loc: 12
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Engine constructors and try_put_memory_sync"
tags: [storage, dead-code, rust]
---

# ch03:t04 — Remove the Unreachable Registry Branch

## Objective & Scope Boundary

Delete the `if let Some(ref registry) = self.local_metadata ... { ... }` block inside `ObjectStoreEngine::try_put_memory_sync` (R3.5).[^engine] Nothing else changes.

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/store/engine.rs` — the `ObjectStoreEngine` struct, `from_store`, `new` (the `BackendConfig::Local` and GCS arms), `with_store`, and `try_put_memory_sync`.
- `src/rs/vertebra-storage/src/lib.rs` — `PySyncObjectStore::put`, the only caller.

## Contracts & Edge Cases

Run these searches from the worktree root before deleting:

```bash
rg -n "local_metadata" src/rs/vertebra-storage/src
rg -n 'local_metadata\s*=[^=]|\.scheme\s*=[^=]' src/rs/vertebra-storage/src
rg -n "try_put_memory_sync" src/rs src/py tools docs
```

Required results, in the same order:

1. Every constructor sets `local_metadata` to `None`, except `new`'s `Local` arm (scheme `"file"`) and `with_store`, which sets `Some` only when `scheme == "file"`. Other hits only read or clone it.
2. Only the `let local_metadata = if scheme == "file"` binding in `with_store`. No field is reassigned after construction.
3. Only the definition and `PySyncObjectStore::put` in `lib.rs`.

`try_put_memory_sync` returns `None` unless `self.scheme == "memory"`, so its registry branch never runs. If any search shows otherwise, keep the block, stop, and route the finding through `/flow:revise`.

The `location` binding stays, because the `StoredObjectMeta` it builds uses it.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Existing `vertebra-storage` unit and integration tests | Pass unchanged; no test can reach the deleted block |

## Verification

Run from the worktree root. `vertebra-storage` links Python through PyO3, so cargo runs in a subshell with the embedded-interpreter variables (chapter spec, Environment). No Python module is rebuilt, because `try_put_memory_sync` keeps its behaviour.

```bash
source .tmp/bench-env.sh
(
  export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo fmt -p vertebra-storage -- --check && cargo clippy -q -p vertebra-storage --all-targets -- -D warnings && cargo test -q -p vertebra-storage
)
```

## Acceptance Criteria

- The three searches match the table, and their output is quoted in the commit body.
- `try_put_memory_sync` no longer reads `local_metadata`.

[^engine]: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine — `from_store`, `new`, `with_store`, and `try_put_memory_sync`.
