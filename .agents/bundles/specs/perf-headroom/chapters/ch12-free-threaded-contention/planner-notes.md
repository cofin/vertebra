# Planner Notes: ch12-free-threaded-contention

## Files Written

- `spec.md`
- `tasks/t01-ft-targets-and-path-scenario.md`
- `tasks/t02-ft-baseline.md`
- `tasks/t03-batch-app-binding.md`
- `tasks/t04-path-param-name-table.md`
- `tasks/t05-layout-and-contention-profile.md`
- `tasks/t06-dispatcher-shard-isolation.md`
- `tasks/t07-admission-and-state-isolation.md`
- `tasks/t08-allocator-and-scaling-note.md`

## Task Summaries

- t01 — Adds `vtb-ft-native-1w` and `vtb-ft-native-8w` through a `_ft_native` helper that also sets the strict free-threading flag on all three native targets, plus a `path_param` scenario and an `/items/{item_id:int}` route. Updates two knowledge lines.
- t02 — Rebuilds the GIL side in chapter 1's environment and the free-threaded side in `.venv-ft` and `src/rs/target-ft`, runs five repetitions at one, four, and eight workers or threads, and writes `research/free-threaded-contention.md`. A free-threaded server that cannot start under the strict flag stops the task.
- t03 — Per-batch cached app reference: a private `AppBinding` enum lets requests from a bound batch hold the batch, not a new reference to the application. Drops the `__future__` import from its Python test file.
- t04 — Lock-free interned-name lookup: `PATH_PARAM_NAMES` becomes an append-only `OnceLock` slot array with an `Acquire`/`Release` count. Lookups take no lock; inserts stay behind a mutex.
- t05 — Prints real layouts with nightly `-Zprint-type-sizes`, captures `perf c2c` only when the host allows it, and selects the isolation sites for t06 and t07.
- t03, t04, t06, t07 — Each applies its change, runs an interleaved A/B on `vtb-ft-native-4w` (decides) with the eight-thread and GIL targets as no-loss guards, keeps the change at a 3% gain above the spread, otherwise reverts it, keeps the benchmark, and records the outcome in the note, which each lists in `files:`.
- t06 — Wraps the selected dispatcher shard mutexes in `CacheLine`; with no selected site it records `Outcome: no site selected` and changes no code.
- t07 — Wraps the admission metrics in `CacheLine` or aligns `ServerState`, at the selected sites; with no selected site it records `Outcome: no site selected` and changes no code.
- t08 — Free-threaded allocator probe at 1, 4, 8, and 16 threads against preloaded jemalloc, and CPU attribution for one-to-four-worker scaling with `pidstat` and `mpstat`, judged by fixed verdict rules.

## Root Spec Issues

- The root `research:` list and `sources:` need `research/free-threaded-contention.md` once t02 creates it.
- The root truth block says chapter 12 has "three free-threaded contention candidates"; the chapter now has four change tasks (the isolation candidate splits into t06 and t07 to stay within three source files per worksheet).
- The root section 6 snapshot names `perf c2c` and the paranoid setting; it could add that only the machine owner changes it and that t05 then selects from the layout alone.

Audit claims checked at `plan_commit`:

- `RequestBatch.__getitem__`, `RequestBatch.__iter__`, and `RequestBatchIterator.__next__` each call `clone_ref` on the application, and `Worker._process_batch` binds once per batch.
- `PATH_PARAM_NAMES` is a `Mutex<Vec<SharedName>>` locked and scanned for each name. The plan uses an append-only slot array rather than an `RwLock`, because `RwLock` readers still write the lock word.
- `Arc::clone(&state)` runs inside each `service_fn` call, the shard arrays are unpadded, and `accepted.fetch_add` runs per admission. Rust reorders fields without `repr(C)`, so t05 prints the real layout first.
- `vertebra-http`'s default `python` feature links `vertebra-py`, so a `vertebra-py` change needs both the extension and the server rebuilt.

## Open Questions

- `perf c2c` and `perf record` need `kernel.perf_event_paranoid` at 1 or lower; the host reports 4. t05 asks once whether the machine owner lowers it; otherwise t05 is layout-only and t08 uses `pidstat` and `mpstat` alone.
- The chapter fixes `FT_PYTHON=3.15t`, which is what `make bench-ft` picks by default. 3.14t is installed but not measured.
- The host has 6 cores and 12 hardware threads. Eight free-threaded threads, the server's Tokio threads, and `oha` share them, which is why `vtb-ft-native-8w` only guards against loss.
