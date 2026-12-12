# Planner Notes: ch01-bench-baseline

## Files Written

- `spec.md`
- `tasks/t01-release-environment.md`
- `tasks/t02-router-resolve-bench.md`
- `tasks/t03-rs-bench-static-serving.md`
- `tasks/t04-release-baseline.md`

## Task Summaries

- t01 — Writes `.tmp/bench-env.sh`, records the shared `.venv` `.pth` and distribution checksums and its sorted distribution names, checks for 60 GB of free disk, creates `.tmp/venv-bench`, runs the release `make build` into it, and checks isolation. The benchmark knowledge chapter gains an unnumbered closing section on release benchmarks in a linked worktree.
- t02 — The `router` Criterion group times `Router::resolve_method` on a hit and a miss, each asserted once before timing; the `server_throughput.rs` header names `resolve_method` and `submit_inprocess_batch`.
- t03 — `make rs-bench` runs `server_throughput`, `static_serving`, and `sse_hub` in one `vertebra-http` call. `workflow.md` and the benchmark chapter list the set, and the nonexistent `guards` benchmark leaves the `cargo bench` row.
- t04 — Five quiet-host rounds plus one saved Criterion run, and the `research/baseline_<YYYYMMDD>.md` note, which is the host and drift reference.

## Root Spec Issues

- **Server rebuild command.** `cargo build --release -p vertebra-http --features python,tls,compression,http3` from `src/rs` builds the same binary as `Makefile::build`, but its feature set differs by `vertebra-db`'s empty `default` feature, which only the workspace selection enables. The first single-package build after `make build` recompiles `vertebra-db` and `vertebra-http` with no code difference.
- **Makefile `PATH`.** The `Makefile` puts `.venv/bin` first on `PATH`, and the shared `.venv/bin` holds `python`, `maturin`, and `vtb`. Recipes call Python tools through `uv run`, so they resolve to the sourced environment; a bare `python` or `vtb` in a chapter command would not.
- **`find_server_binary` order.** `VERTEBRA_SERVER_BINARY` wins over `CARGO_TARGET_DIR`. `bench-env.sh` unsets it, so a chapter that points `CARGO_TARGET_DIR` at another target directory gets that directory's binary.
- **ch09 touches both benchmark files.** `static_serving.rs` drives `response::handle_buffered`, which R9.5 may remove as a test-only twin. The dispatch groups in `server_throughput.rs` call `BatchBridge::init(512, 1_048_576, 4, 1)`, whose slab arguments R9.1 removes.

## Open Questions

- The Quiet-Host Rule requires a one-minute load average below `2.0` before each round, rechecked every minute for at most 30 minutes. If the host stays above it, the user chooses to wait longer, run the round as noisy, or stop.
- The worktree's filesystem reports about 2 GB free at planning time, below the 60 GB t01 requires; t01 stops at that check until space exists.
