---
type: Spec
parent_flow: perf-headroom
chapter_id: ch05-async-completion-path
title: Async Completion Path
description: Blocking driver calls hand off twice instead of four times, the completion drainer does less per wake and per item, shared cursor helpers stop reallocating, and duplicated bridge code and tests exist once.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch02-duckdb-statement-reuse, ch03-storage-local-fastpath]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Ranked speed-ups; item 7 is the async driver hand-off"
  - id: core-spawn
    resource: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
    title: "Shared spawn helpers, cancellers, and TaskAwaitable"
  - id: core-drainer
    resource: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
    title: "Completion drainer, ensure_completion_ring, and the fallback wake"
  - id: core-queue
    resource: repo:src/rs/vertebra-core/src/notify.rs::AsyncCompletionQueue
    title: "Completion queue, wake arming, and eventfd clearing"
  - id: db-py-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "vertebra-db re-exports of the bridge and its duplicated tests"
  - id: db-py-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache
    title: "Shared plan LRU cache and rows_to_tuples"
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient
    title: "SQLite async client spawn sites and result builders"
  - id: sqlite-worker
    resource: repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool
    title: "SQLite op-id cancellation and the statement facts cache"
  - id: duckdb-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient
    title: "DuckDB async client spawn sites"
  - id: duckdb-cursor
    resource: repo:src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor
    title: "DuckDB async cursor spawn site and in-flight guard"
  - id: storage-multipart
    resource: repo:src/rs/vertebra-storage/src/store/multipart.rs::LocalCreateOnlyUpload
    title: "Storage spawn_blocking sites inside object_store traits"
  - id: mssql-client
    resource: repo:src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue
    title: "MSSQL copy of the sync completion helper"
tags: [async, pyo3, sqlite, duckdb, benchmarks]
---

# Async Completion Path

<!-- truth: start -->
- A new `vertebra-core` helper runs a blocking closure with one `spawn_blocking` and pushes the completion from that thread, so a blocking driver call makes two thread hand-offs instead of four.[^core-spawn]
- The helper's cancel callback sets a `cancel_requested` flag before it runs `on_cancel`. A closure that starts after a cancel or an unawaited drop skips its work and pushes nothing.
- A call site converts only if its work already checks for cancellation before running. 14 sites convert: 13 in SQLite and one in DuckDB, `spawn_cancellable`, which every async DuckDB client statement method calls.
- Sites with no cancel check keep today's path: `AsyncSQLiteClient::close` and DuckDB's `spawn_blocking_op` and `close`. No storage site has the shape.
- The DuckDB async cursor keeps the abort-based spawn, because its in-flight flag would otherwise stay set until a cancelled statement unwinds.[^duckdb-cursor]
- Each converted site keeps its driver error class for a panic; only the panic text loses Tokio's task id.
- The completion drainer reads the eventfd once per wake, calls `cancelled()` once per item, and looks its attribute up with a cached string.[^core-drainer]
- `rows_to_tuples` reuses one cell buffer, `PlanLruCache` promotes a hit in constant time with strict LRU eviction, and SQLite fills presized result lists with a bounds check before every write.[^db-py-cursor]
- MSSQL re-exports `run_sync_with_completion_queue`, and `vertebra-db` keeps only the bridge tests that `vertebra-core` lacks.
- Two Criterion benchmarks are added: `completion_bridge` in `vertebra-core` and `py_cursor` in `vertebra-db`.
- Every build, test, and benchmark runs in the chapter 1 release environment; nothing builds into the shared `.venv`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

An awaited SQLite point select costs about 26.5 us; the same sync call costs 0.73 us.[^headroom] The difference is mostly thread hand-offs and completion work, not SQLite.

One awaited SQLite call today:

1. The loop thread builds the future, the canceller, and the `TaskAwaitable`, then calls `runtime_handle().spawn`.[^core-spawn] Hand-off 1: loop thread to Tokio worker.
2. The Tokio task only awaits `tokio::task::spawn_blocking(..)`.[^sqlite-client] Hand-off 2: Tokio worker to blocking thread.
3. The blocking thread runs the statement and wakes the task. Hand-off 3: blocking thread to Tokio worker.
4. The task boxes the producer and pushes it to the completion queue, which writes the eventfd.[^core-queue] Hand-off 4: Tokio worker to loop thread.
5. The drainer clears the eventfd, drains the queue, calls `cancelled()` twice per item, runs the producer, and sets the result.[^core-drainer] Its final empty drain clears the eventfd a second time.

Hand-offs 2 and 3 do nothing. Running the closure on the blocking pool and pushing from there leaves hand-offs 1 and 4.

### Verified findings

| Finding | Verdict at this commit |
| --- | --- |
| `spawn(async { spawn_blocking(..).await })` in SQLite, Oracle, DuckDB, storage | SQLite: 14 sites, 13 convert. DuckDB: 4 calls, 1 converts. Oracle: none converts; its four sites with the shape have no cancel check. Storage: 5 calls, none is a Python-boundary wrapper.[^storage-multipart] |
| Leading `clear_notifier()` in the drainer is redundant | Confirmed on both wake paths; see Drainer contract. |
| Second `cancelled()` check is redundant | Confirmed. A producer that cancels its own future, as the PostgreSQL replication mapper can, makes `set_result` and `set_exception` raise `InvalidStateError`, which the drainer discards. |
| `getattr(attr_name)` builds a string per spawn | Confirmed in `ensure_completion_ring`. |
| `rows_to_tuples` allocates a `Vec` per row | Confirmed. |
| `PlanLruCache::get` scans on a non-MRU hit | Confirmed: `rposition` plus `VecDeque::remove`. |
| MSSQL has a copy of `run_sync_with_completion_queue` | Confirmed, byte-identical apart from visibility.[^mssql-client] |
| `vertebra-db` bridge tests duplicate `vertebra-core` | 8 of 11 duplicate a core test; 3 are unique. See t11 and t14.[^db-py-async] |

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement | Size | Chapter decision |
| --- | --- | --- | --- |
| R5.1 | A shared helper runs a blocking closure with one `spawn_blocking` and pushes the completion from that closure. | E | `spawn_blocking_task_with_attr_and_cancel` in `vertebra-core` |
| R5.2 | The SQLite async call sites and the DuckDB query path that only wrap `spawn_blocking` and already check for cancellation before running use the helper, with the same driver error class on a panic. A call dropped unawaited or cancelled before its closure starts does not run its blocking work; a call cancelled while running runs the driver's cancel callback and its result is discarded. Call sites with no cancel check keep today's path. | E | 14 sites: 13 SQLite and DuckDB `spawn_cancellable` |
| R5.3 | The completion drainer reads the eventfd once per wake, checks `cancelled()` once per item, and reuses the attribute-name string. | E | All three apply |
| R5.4 | `rows_to_tuples` reuses one cell buffer across rows. | E | Applies |
| R5.5 | SQLite fills a presized result list. | E | One `presized_list` builder for tuples and dicts |
| R5.6 | `PlanLruCache` promotes a hit in constant time and keeps strict LRU eviction order. | E | Slab-indexed linked list |
| R5.7 | A benchmark isolates the completion bridge round trip. | | Criterion `completion_bridge` with embedded Python |
| R5.8 | The MSSQL copy of `run_sync_with_completion_queue` becomes a re-export, and tests duplicated between `vertebra-db` and `vertebra-core` exist once. | | Applies |

### Helper contract (R5.1)

The helper sits in `src/rs/vertebra-core/src/py_async.rs` after `spawn_rust_task_with_attr_and_cancel`. `vertebra-db` re-exports it as `spawn_blocking_db_task_with_attr_and_cancel`.

```rust
pub fn spawn_blocking_task_with_attr_and_cancel<'py, W, R, Finish, T, E, MapOk, MapErr, OnCancel>(
    py: Python<'py>,
    work: W,
    finish: Finish,
    map_ok: MapOk,
    map_err: MapErr,
    on_cancel: OnCancel,
    attr_name: &'static str,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    W: FnOnce() -> R + Send + 'static,
    Finish: FnOnce(Result<R, String>) -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    MapErr: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
    OnCancel: FnOnce() + Send + 'static;
```

- The loop-thread setup of `spawn_rust_task_with_attr_and_cancel` (future, `CustomTaskCanceller`, `TaskAwaitable`, early-cancel check) moves into one private function, `prepare_custom_cancel_task`, that both helpers call. It takes the cancel callback already boxed.
- The blocking helper creates `cancel_requested: Arc<AtomicBool>` and builds, through the private `cancel_flag_callback`, a boxed wrapper callback that stores `true` with `Release` and then runs `on_cancel`. That wrapper is the only callback in the shared cancel slot.
- It then calls `runtime_handle().spawn_blocking` once. The closure calls the private `run_blocking_completion`. It loads `cancel_requested` with `Acquire` first; when set, it returns, dropping `work`, `finish`, both mappers, and the future handle, and pushes nothing. Otherwise it runs `work` under `catch_unwind`, passes `Ok(r)` or `Err(panic_message(payload))` to `finish`, boxes the `OutcomeProducer`, pushes it, and calls `signal_fallback` when the push arms the wake.
- A panic inside `finish` becomes `TaskPanicError`, falling back to `RuntimeError`, exactly as a panic in a spawned future does today.
- Registration failure returns the error before `spawn_blocking`; `work` and `on_cancel` never run.

`finish` runs on the blocking thread. A site that needs state in both the success and the error value, such as the SQLite cursor's `ExecutingGuard`, captures it in `finish`, not in `work`.

### Cancellation (R5.2)

Three paths run the wrapper callback, and the shared slot's `take()` runs it at most once: the future's done callback (`CustomTaskCanceller`) after `task.cancel()` or a timeout, `TaskAwaitable::drop` for an unawaited awaitable, and the early-cancel branch of the setup. The flag is checked once, before `work`.

Today SQLite uses `_and_cancel` (custom callback, no abort), and its statement sites check the op id before running. The DuckDB client uses `spawn_rust_db_task_with_attr`, whose canceller aborts the Tokio task; an abort stops the work only if it lands before a Tokio worker first polls the task. After that poll the blocking closure is queued and runs regardless. Two site groups convert:

- **SQLite**: the 13 converted sites; every one reaches `run_flagged_op` before any statement work.
- **DuckDB queries**: `spawn_cancellable`, whose work reaches `DuckDBInner::execute`, which returns before touching the connection when the cancel flag is set.

A site whose work has no cancel check keeps today's path. With the helper, such a call cancelled while its closure waits for a blocking thread would always skip its work. That pool is shared with other drivers, so under load the skip would become common where today the work almost always runs.

| Moment | Sites | Today | With the helper | Same as today |
| --- | --- | --- | --- | --- |
| Dropped unawaited, before the closure starts | SQLite | `cancel_operation` marks the op id; the closure runs, `begin_op` consumes the mark, and the statement never runs | The flag is set and the op id marked; the closure skips; the mark stays in the bounded 4,096-entry set until evicted | Yes for Python and the database. The leftover mark is what a cancel after completion leaves today; op ids never repeat |
| | DuckDB queries | The abort usually lands before the poll; otherwise the dropped `CancelOnDropGuard` sets the cancel flag and the statement returns before running | The flag is set, `interrupt_matching` sets the cancel flag, and the closure skips | Yes: the statement never runs |
| Cancelled before start (the closure waits for a blocking thread) | SQLite | As above | As above | Yes |
| | DuckDB queries | The abort drops the guard, which sets the cancel flag; the statement returns before running | The closure skips | Yes |
| Cancelled while the closure runs | SQLite | `cancel_operation` interrupts the running statement | Same callback, same effect | Yes |
| | DuckDB queries | The abort drops the guard, which calls `interrupt_matching` | `on_cancel` calls `interrupt_matching` | Yes |
| Cancelled after the closure returns, before the drain | SQLite | A stale op id is recorded, pinned harmless by `test_cancel_of_finished_op_leaves_later_ops_alone` | Same | Yes |
| | DuckDB queries | Aborting a finished task does nothing | `interrupt_matching` sets a flag no worker holds; nothing is interrupted | Yes |
| After the result is set, awaited | Both | `cancelled()` is false in the done callback; nothing runs | Same | Yes |
| After the result is set, dropped unawaited | SQLite | `TaskAwaitable::drop` runs the slot callback whether or not the future is done; `cancel_operation` marks a stale op id | Same | Yes |
| | DuckDB queries | `TaskAwaitable::drop` aborts a finished task; nothing happens | `TaskAwaitable::drop` runs the slot callback; `interrupt_matching` sets a flag no worker holds, which interrupts nothing | Yes |

A skipped closure drops its captures on the blocking thread. Any `Py` they hold is released through PyO3's deferred reference pool, as an aborted task's captures are today. For the SQLite cursor this drops `ExecutingGuard` there, which releases the in-flight flag no later than today's drain of the discarded completion.

### Panic mapping (R5.2)

`finish` keeps each driver's error class. The message changes from Tokio's `task <id> panicked with message "<text>"` to `Rust task panicked: <text>`. No test or caller matches the old text, which carries a per-process task id.

| Site | Today, on a closure panic | `finish` maps `Err(msg)` to |
| --- | --- | --- |
| SQLite client sites other than `close`, and `AsyncSQLiteCursor::spawn_statement` | `SqliteClientError::operational(join_error)` | `SqliteClientError::operational(msg)`, paired with the guard on the cursor |
| DuckDB `spawn_cancellable` | `DuckDBClientError::Operational(join_error)` | `DuckDBClientError::Operational(msg)` |

### Site inventory (R5.2)

A site converts when the future passed to the spawn helper is exactly one `spawn_blocking(closure).await` plus synchronous mapping of the join result, its work checks for cancellation before running, and the Cancellation table holds for it. It does not convert when the block has another `.await`, spawns conditionally, spawns from `Drop` or inside a non-Python async trait, is a test, when dropping the aborted future releases state Python can observe, or when its work has no cancel check.

| Crate | Converts | Stays |
| --- | --- | --- |
| `vertebra-sqlite` | `AsyncSQLiteClient::{spawn_single_call, execute, execute_many, execute_script, execute_pipeline, select_to_arrow, load_from_arrow, backup_to, restore_from, begin, commit, rollback}`, `AsyncSQLiteCursor::spawn_statement` | `AsyncSQLiteClient::close`: no cancel check; today it closes the pool on every cancel |
| `vertebra-duckdb` | `AsyncDuckDBClient::spawn_cancellable`[^duckdb-client] | `AsyncDuckDBClient::spawn_blocking_op` (`savepoint`, `release_savepoint`) and `close`: no cancel check. `AsyncDuckDBCursor::spawn_statement`: abort drops its `ExecutingGuard` at once, releasing the in-flight flag before the interrupted statement returns |
| `vertebra-storage` | none | `LocalCreateOnlyUpload::open`, its `put_part`, `complete`, `abort`, and `Drop`: all run inside `object_store` multipart futures |

### Drainer contract (R5.3)

- `CompletionDrainer::__call__` drops its leading `clear_notifier()`. The `while drain_into` loop exits only through the empty pass, which clears the eventfd under the queue lock and disarms the wake.[^core-queue] Producer panics are caught and Python errors discarded, so no exit skips that pass.
- The fallback path builds its ring with `AsyncCompletionQueue::new(None)`. `clear_notifier` is a no-op there, and the wake is `call_soon_threadsafe(drainer)` per arm transition. Removing the call changes nothing on that path.
- `AsyncCompletionQueue::clear_notifier` has no other caller and is removed.
- The second `is_future_cancelled` call after the producer is removed. A future cancelled before or by its producer rejects `set_result` and `set_exception` with `InvalidStateError`, and the drainer discards that error. Two t03 tests pin it with a mapper that cancels its own future.
- `ensure_completion_ring` gets and sets its attribute through a cached `Py<PyString>`. A single-slot `PyOnceLock<(&'static str, Py<PyString>)>` holds the first name seen; other names use `PyString::intern`.

### Environment and measurement

Every command runs from the worktree root in the release environment that `chapters/ch01-bench-baseline/spec.md` defines under "Release Benchmark Environment". `.venv` links to the shared primary environment; no command here builds into it or tests against it, and `make dev`, `make dev-ext`, and `make install` are not used.

Every verification block starts with `source .tmp/bench-env.sh`. A block that runs `cargo test` or `cargo bench` then exports the embedded-interpreter variables once, as `Makefile::rs-test` does:

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

After a Rust change to an extension, a block rebuilds it with `uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-<ext>/Cargo.toml` and ends with `sha256sum -c .tmp/bench/shared-venv-pth.sha256`.

- Criterion before and after: build the bench with `cargo bench ... --no-run`, copy the printed binary to `.tmp/bench/ch05/`, apply the change, build again, then run the two binaries alternately five times with `--bench <case> --noplot`. Record each median.
- Adapter captures: rebuild the extension in release as above, copy the installed shared object to `.tmp/bench/ch05/`, swap the before and after copies, and capture alternately five times with `--iterations 2000 --warmup 200`.
- Every run follows the Quiet-Host Rule in the chapter 1 spec.
- Keep rule: a change stays only if the median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum across the repetitions. Otherwise the task reverts the change, keeps the benchmark, and records the result.
- Numbers go in the task's commit body.

### Non-Goals / Out-of-Scope

- Caching SQLite column names with `StatementFacts` (root Non-Goals). `SqlitePool::statement_facts` is keyed by SQL text, computed lexically, and cleared only at capacity.[^sqlite-worker]
- Converting sites with no cancel check (`AsyncSQLiteClient::close`, `AsyncDuckDBClient::{spawn_blocking_op, close}`) and `AsyncDuckDBCursor::spawn_statement`.
- Async spawn sites in other drivers (Oracle, MySQL, MSSQL, Sybase, Db2, Databricks, BigQuery, Spanner, PostgreSQL, Redis, Valkey).
- The two Tokio runtimes in `_storage` (root Non-Goals).
- `run_sync_with_completion_queue` itself; only the MSSQL copy goes.

### Failure Modes / Invariants

- A cancel produces `CancelledError` in Python at every moment, and its driver side effect matches the Cancellation table.
- A closure that starts after its cancel callback ran never runs `work` or `finish` and never pushes a completion.
- A closure panic surfaces the driver's error class from the Panic mapping table.
- No completion is lost: a push after the final empty drain re-arms and signals, on both wake paths.
- `PlanLruCache` evicts exactly the least recently used key; `get` and a repeated `insert` both count as use.
- `rows_to_tuples` never carries a cell from one row into the next.
- A presized list never escapes with an empty slot and is never written at or past its length; an iterator that yields more or fewer items than it reports returns an error.

## 3. Documentation & OKF Knowledge Plan

| File | Change | Task |
| --- | --- | --- |
| `knowledge/domains/data/sqlite-limitations.md` | Async hand-off mechanism and the benchmark cases that measure it | t12 |
| `knowledge/domains/data/database-driver-limitations.md` | SQLite async `point_select_1` latency; DuckDB async row if ch02 records one. ch02 and ch03 edit this file first | t12 |
| `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` | Helper family lists the blocking helper | t12 |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R5.1 | ch05:t02, ch05:t13 |
| R5.2 | ch05:t04, ch05:t05 |
| R5.3 | ch05:t03 |
| R5.4 | ch05:t07 |
| R5.5 | ch05:t09 |
| R5.6 | ch05:t08 |
| R5.7 | ch05:t01 |
| R5.8 | ch05:t10, ch05:t11, ch05:t14 |
| Knowledge | ch05:t12 |

## 5. Implementation Plan

t01 lands first, then t02, then t13. t03 follows t13, because both edit the `tests` module of `vertebra-core/src/py_async.rs`. t04 and t05 follow t13. t07 and t10 have no dependency inside the chapter. t08 follows t07, t09 follows t04, t11 follows t02, and t14 follows t11. t12 depends on every other task and runs last.

- [ ] **ch05:t01** — Completion bridge benchmark. ([t01-bridge-benchmark.md](tasks/t01-bridge-benchmark.md))
- [ ] **ch05:t02** — Blocking spawn helper with the cancel skip. ([t02-blocking-spawn-helper.md](tasks/t02-blocking-spawn-helper.md))
- [ ] **ch05:t13** — Blocking helper outcome and wake-path tests. ([t13-blocking-helper-outcome-tests.md](tasks/t13-blocking-helper-outcome-tests.md))
- [ ] **ch05:t03** — Drainer trims. ([t03-drainer-trims.md](tasks/t03-drainer-trims.md))
- [ ] **ch05:t04** — SQLite sites use the helper. ([t04-sqlite-blocking-helper.md](tasks/t04-sqlite-blocking-helper.md))
- [ ] **ch05:t05** — DuckDB query path uses the helper. ([t05-duckdb-blocking-helper.md](tasks/t05-duckdb-blocking-helper.md))
- [ ] **ch05:t07** — One cell buffer in `rows_to_tuples`. ([t07-rows-to-tuples-buffer.md](tasks/t07-rows-to-tuples-buffer.md))
- [ ] **ch05:t08** — Constant-time LRU promotion. ([t08-plan-lru-promotion.md](tasks/t08-plan-lru-promotion.md))
- [ ] **ch05:t09** — Presized SQLite result lists. ([t09-sqlite-presized-lists.md](tasks/t09-sqlite-presized-lists.md))
- [ ] **ch05:t10** — MSSQL re-exports the sync helper. ([t10-mssql-sync-reexport.md](tasks/t10-mssql-sync-reexport.md))
- [ ] **ch05:t11** — Duplicate bridge tests exist once, part one. ([t11-db-bridge-test-dedup.md](tasks/t11-db-bridge-test-dedup.md))
- [ ] **ch05:t14** — Duplicate bridge tests exist once, part two. ([t14-db-bridge-test-dedup-cancel.md](tasks/t14-db-bridge-test-dedup-cancel.md))
- [ ] **ch05:t12** — Knowledge rows record the results. ([t12-knowledge-async-rows.md](tasks/t12-knowledge-async-rows.md))

The checklist is in execution order.

Chapter check, on a warm build:

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-db -p vertebra-sqlite -p vertebra-duckdb -p vertebra-mssql --features vertebra-core/pyo3,vertebra-db/pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-core --features pyo3 --lib -- py_async notify)
(cd src/rs && cargo test -q -p vertebra-db --features pyo3 --lib -- py_async py_cursor)
(cd src/rs && cargo test -q -p vertebra-sqlite --lib -- presized_list)
```

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- The chapter stacks after ch03, in the order ch01, ch02, ch03, ch05. ch02 and ch03 edit the DuckDB driver and `database-driver-limitations.md`; t05 and t12 read their final state.
- Python tests of a native extension need the release rebuild from the Environment section after its Rust change; each worksheet names the command.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^core-spawn]: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
[^core-drainer]: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
[^core-queue]: repo:src/rs/vertebra-core/src/notify.rs::AsyncCompletionQueue
[^db-py-async]: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
[^db-py-cursor]: repo:src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache
[^sqlite-client]: repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient
[^sqlite-worker]: repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool
[^duckdb-client]: repo:src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient
[^duckdb-cursor]: repo:src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor
[^storage-multipart]: repo:src/rs/vertebra-storage/src/store/multipart.rs::LocalCreateOnlyUpload
[^mssql-client]: repo:src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue
