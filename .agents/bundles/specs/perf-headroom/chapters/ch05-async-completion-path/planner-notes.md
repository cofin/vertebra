# Planner Notes: ch05-async-completion-path

## Files Written

- `spec.md`
- `tasks/t01-bridge-benchmark.md`
- `tasks/t02-blocking-spawn-helper.md`
- `tasks/t03-drainer-trims.md`
- `tasks/t04-sqlite-blocking-helper.md`
- `tasks/t05-duckdb-blocking-helper.md`
- `tasks/t07-rows-to-tuples-buffer.md`
- `tasks/t08-plan-lru-promotion.md`
- `tasks/t09-sqlite-presized-lists.md`
- `tasks/t10-mssql-sync-reexport.md`
- `tasks/t11-db-bridge-test-dedup.md`
- `tasks/t12-knowledge-async-rows.md`
- `tasks/t13-blocking-helper-outcome-tests.md`
- `tasks/t14-db-bridge-test-dedup-cancel.md`

## Task Summaries

- t01 — Criterion `completion_bridge` bench in `vertebra-core` (embedded Python, `required-features = ["pyo3"]`) with `async_ready`, `nested_spawn_blocking`, and `nested_spawn_blocking_abort`; records before numbers (R5.7).
- t02 — `spawn_blocking_task_with_attr_and_cancel` with the `cancel_requested` skip, the private `cancel_flag_callback` builder, shared private setup with `spawn_rust_task_with_attr_and_cancel`, `vertebra-db` alias, three cancellation tests, and the `blocking_helper` and `blocking_helper_cancel` bench cases (R5.1).
- t13 — Outcome and wake-path tests for the helper: values, errors, both panic paths, registration failure, loop without `add_reader` (R5.1).
- t03 — Drop the leading `clear_notifier()`, remove `AsyncCompletionQueue::clear_notifier`, drop the second `cancelled()` check behind two mapper-cancel tests, cache the drainer attribute string (R5.3).
- t04 — 13 SQLite sites (12 client, 1 cursor) on the helper; `close` stays (R5.2).
- t05 — DuckDB `spawn_cancellable` on the helper with `interrupt_matching` as `on_cancel`; two new cancel tests; `spawn_blocking_op`, `close`, and the cursor site stay (R5.2).
- t07 — `vertebra-db` `py_cursor` Criterion bench and one reused cell buffer in `rows_to_tuples` (R5.4).
- t08 — `PlanLruCache` as a slab-indexed linked list; strict-LRU tests; three LRU bench cases (R5.6).
- t09 — Bounds-checked `presized_list` for SQLite dict and tuple results, with four Rust tests (R5.5).
- t10 — MSSQL re-exports `run_sync_with_completion_queue` (R5.8).
- t11, t14 — Delete the 8 `vertebra-db` bridge tests that a core test covers, in two parts of five and three; keep 3 (R5.8).
- t12 — Runs last, after every other task. Knowledge text in `sqlite-limitations.md`, `database-driver-limitations.md`, and `pyo3-ffi-and-batch-dispatch.md`.

## Root Spec Issues

- A site converts only if its work checks for cancellation before running. `AsyncSQLiteClient::close` and DuckDB `spawn_blocking_op` and `close` have no such check and keep today's path; Oracle has no qualifying site. The chapter converts 14 sites: 13 SQLite and DuckDB `spawn_cancellable`.
- R5.2's storage sites: none of the five `vertebra-storage` `spawn_blocking` calls is a Python-boundary wrapper; all sit inside `LocalCreateOnlyUpload` and its `object_store` multipart methods. The root wording already omits storage.
- The root ch05 check row matches the chapter check: Clippy, then `py_async` and `notify` tests with the `pyo3` feature and the embedded-interpreter variables. The chapter check also runs the `presized_list` tests in `vertebra-sqlite`.
- t13 holds the helper's outcome tests and t14 holds three of the eight test deletions, so t02 and t11 stay at or under 250 lines. The chapter has 13 tasks; the numbering skips t06.
- The `blocking_helper_cancel` bench case is in t02, because the helper does not exist when t01 runs. t01 adds `nested_spawn_blocking_abort`.
- t04 and t09 run Python test files that contain `from __future__ import annotations` but do not edit them; each worksheet states that adding a test there triggers the annotation rule first.

## Open Questions

- None.
