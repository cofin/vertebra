---
type: Task
id: "perf-headroom:ch09:t12"
chapter_id: ch09-rust-removals
title: Reader tests use ResponseReaderRegistry
description: Port the eight callers of spawn_response_readers and spawn_response_readers_with_ready to ResponseReaderRegistry::spawn_all, spawn_all_with_ready, and join_all, then delete the four wrapper functions.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t04", "perf-headroom:ch09:t10", "perf-headroom:ch09:t11"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
files:
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
estimated_loc: 100
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-shm-reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
    title: "Production reader registry and the spawn wrappers"
  - id: http-main
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Production caller of ResponseReaderRegistry::spawn_all"
  - id: http-dispatcher-it
    resource: repo:src/rs/vertebra-http/tests/it/dispatcher.rs
    title: "shm_reader_and_sweeper_exit_on_cancellation"
tags: [cleanup, http, shm]
---

# ch09:t12 — Reader Tests Use ResponseReaderRegistry

## Objective & Scope Boundary

Production starts shared-memory response readers with `ResponseReaderRegistry::spawn_all`, from `main.rs` and the worker supervisor.[^http-main] `spawn_response_readers` and `spawn_response_readers_with_ready` wrap the same registry in a spawned task, and only tests call them (R9.5).[^http-shm-reader]

This task ports the eight test callers to the registry, then deletes the four wrapper functions. The registry, `spawn_all_with_ready`, `run_worker_reader`, and the drain path stay unchanged. Only `shm_reader.rs` is a source file; the other three files are tests.

It runs after ch09:t04 and ch09:t11, which edit `tests/it/dispatcher.rs` and `tests/it/streaming_body.rs`, and after ch09:t09 and ch09:t10, which edit `dispatcher/tests.rs`.

## Bounded Read Manifest

- `shm_reader.rs`: `ResponseReaderRegistry::{new, spawn_all, spawn_all_with_ready, join_all, stop_and_join_all}`, `spawn_response_readers`, `spawn_response_readers_with_ready`, `run_response_reader`, `run_response_reader_with_ready`.
- `dispatcher/tests.rs`: the pub/sub harness constructor and `stop`, and the two other functions that call `super::shm_reader::spawn_response_readers` or `super::super::shm_reader::spawn_response_readers`.
- `tests/it/streaming_body.rs`: the four tests that import `spawn_response_readers`.
- `tests/it/dispatcher.rs`: `shm_reader_and_sweeper_exit_on_cancellation`.[^http-dispatcher-it]

## Contracts & Edge Cases

Port rule for the seven `spawn_response_readers` callers:

| Today | After |
| --- | --- |
| `let reader = spawn_response_readers(workers, dispatcher, shutdown.clone());` | `let readers = ResponseReaderRegistry::spawn_all(workers, dispatcher, shutdown.clone());` |
| `shutdown.cancel(); tokio::time::timeout(d, reader).await.unwrap().unwrap();` | `shutdown.cancel(); tokio::time::timeout(d, readers.join_all()).await.unwrap();` |
| A struct field `reader: JoinHandle<()>` in the pub/sub harness | `readers: Arc<ResponseReaderRegistry>` |

Port of `shm_reader_and_sweeper_exit_on_cancellation`, the one `spawn_response_readers_with_ready` caller:

- `shm_reader::spawn_response_readers_with_ready(vec![pair], Arc::clone(&dispatcher), shutdown.clone(), Arc::clone(&ready))` becomes `let readers = shm_reader::ResponseReaderRegistry::spawn_all_with_ready(vec![pair], Arc::clone(&dispatcher), shutdown.clone(), Some(Arc::clone(&ready)));`.
- `tokio::time::timeout(Duration::from_millis(200), reader_handle).await` becomes `tokio::time::timeout(Duration::from_millis(200), readers.join_all()).await`.
- The ready wait, the `yield_now`, the sweeper handle, and both `is_ok()` assertions with their messages stay as they are.

`join_all` returns `()` and logs a reader task's panic, exactly as `run_response_reader` did through the same call, so dropping the inner `.unwrap()` loses no failure signal. Every caller passes one ring pair, so the empty-worker branch of `run_response_reader_with_ready` has no test today and none is lost.

Remove `spawn_response_readers`, `spawn_response_readers_with_ready`, `run_response_reader`, and `run_response_reader_with_ready`. Remove the `JoinHandle` import from `shm_reader.rs` only if nothing else there uses it.

Removal search, per the chapter spec pattern, for each of the four names. Expected hits before the edit, from the plan commit:

| Name | Hits before the edit |
| --- | --- |
| `spawn_response_readers` | `shm_reader.rs` definition; four `use` lines and four calls in `tests/it/streaming_body.rs`; three calls in `dispatcher/tests.rs`; the `ResponseReaderRegistry` row in `knowledge/domains/http/server-and-dispatch.md`. |
| `spawn_response_readers_with_ready` | `shm_reader.rs` definition; one call in `tests/it/dispatcher.rs`. |
| `run_response_reader` | `shm_reader.rs` definition and its call inside `spawn_response_readers`. |
| `run_response_reader_with_ready` | `shm_reader.rs` definition and its two calls inside the wrappers. |

After the edit, only the `server-and-dispatch.md` row remains, and ch09:t20 rewrites it.

## Test Matrix

Every ported test keeps all of its existing assertions:

| Test | File |
| --- | --- |
| The four reader tests, including `shm_reader_shutdown_cancels_a_full_stream_channel` | `tests/it/streaming_body.rs` |
| The pub/sub harness tests and the two other reader tests | `src/dispatcher/tests.rs` |
| `shm_reader_and_sweeper_exit_on_cancellation` | `tests/it/dispatcher.rs` |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,compression -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- dispatcher::tests \
    && cargo test -q -p vertebra-http --features tls,compression --test it -- streaming_body:: \
    && cargo test -q -p vertebra-http --features tls,compression --test it -- dispatcher::shm_reader
)
```

The last filter runs `shm_reader_and_sweeper_exit_on_cancellation` with the other `shm_reader_*` integration tests that ch06 keeps passing. No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- `ResponseReaderRegistry` is the only way to start response readers.

[^http-shm-reader]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
[^http-main]: repo:src/rs/vertebra-http/src/main.rs
[^http-dispatcher-it]: repo:src/rs/vertebra-http/tests/it/dispatcher.rs
