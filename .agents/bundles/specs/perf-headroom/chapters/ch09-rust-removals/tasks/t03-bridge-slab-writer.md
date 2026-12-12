---
type: Task
id: "perf-headroom:ch09:t03"
chapter_id: ch09-rust-removals
title: Remove the slab writer from BatchBridge
description: Delete WriteRequest, BatchWriter, the write methods, and the arena, slab, write lock, and buffer pool fields from BatchBridge so startup reserves no request slabs, and measure the server's startup memory before and after.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch09:t02"]
read_set:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/lib.rs
  - tools/benchmarks/targets.py
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/lib.rs
tests:
  - src/rs/vertebra-core/src/bridge.rs
estimated_loc: 175
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "Bridge struct, init, and slab write path"
  - id: core-lib
    resource: repo:src/rs/vertebra-core/src/lib.rs
    title: "Crate-root bridge re-exports"
  - id: http-main
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Startup init calls and the mimalloc global allocator"
  - id: bench-targets
    resource: repo:tools/benchmarks/targets.py
    title: "vtb run command for the embedded native app"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release environment and rebuild commands"
tags: [cleanup, ipc, bridge, memory]
---

# ch09:t03 — Remove the Slab Writer from BatchBridge

## Objective & Scope Boundary

After ch09:t02, no live test uses the slab writer. This task deletes it, so `BatchBridge` accepts requests only through `submit_inprocess_batch` and startup reserves no request slabs (R9.1).[^core-bridge] It records the server's startup memory before and after.

In scope: `bridge.rs`, the `WriteRequest` re-export in `lib.rs`, the comments that describe the writer, and the memory reading.

Out of scope: `init` keeps its four parameters until ch09:t04. `DataSlab`, `TransportArena`, `BufferPool`, and `BatchSnapshot::new_pooled` stay in `transport/mod.rs` until ch09:t05 and ch09:t06; they become unused `pub` items, which compile without warnings.

## Bounded Read Manifest

- `bridge.rs`: module doc, `use` block, `WriteRequest`, `BatchBridge` fields, `BatchWriter`, `init`, `submit_inprocess_batch` and its doc, `batch_writer`, `push_request`, `push_request_locked`, `seal_batch`, `seal_batch_locked`, `impl BatchWriter`, and in `mod tests` the helper `make_bridge` and `bridge_recovers_after_poisoned_write_lock`.
- `lib.rs`: the `pub use bridge::{...}` list.[^core-lib]
- `tools/benchmarks/targets.py`: `_vertebra_run` and the `vtb-embedded-native` target.[^bench-targets]

## Symbol & Signature Contracts

Remove from `bridge.rs`:

| Symbol | Kind |
| --- | --- |
| `WriteRequest` | `pub struct` |
| `BatchWriter` and `impl BatchWriter` | `pub struct` |
| `BatchBridge::batch_writer`, `push_request`, `seal_batch` | `pub fn` |
| `BatchBridge::push_request_locked`, `seal_batch_locked` | private `fn` |
| Fields `arena`, `slab`, `write_lock`, `buffer_pool` | struct fields |
| Test `bridge_recovers_after_poisoned_write_lock` | The lock no longer exists. |
| Imports `BufferPool`, `DataSlab`, `TransportArena`, `TransportNode` | Each only if no other use remains. `MutexGuard` stays for `lock_discovery`. |

`init` keeps this signature in this task and stops building the removed fields:

```rust
pub fn init(
    arena_capacity: usize,
    slab_capacity: usize,
    channel_depth: usize,
    max_workers: usize,
) -> Result<(), &'static str>
```

Its first statement is `let _ = (arena_capacity, slab_capacity, channel_depth);`. The body keeps the two channels, `Transport::new_in_process`, every sink field, `request_notifier`, `consumer_sleeping`, and `consumer_count: AtomicUsize::new(max_workers.max(1))`. `make_bridge` in `mod tests` drops the same four fields.

Remove `WriteRequest` from the `pub use bridge::{...}` list in `vertebra-core/src/lib.rs`.

Comments corrected in the same edit:

- Module doc: "In-process batch bridge between the HTTP server and Python workers. Embedded requests are submitted zero-copy as [`InProcessRequest`] batches." The response paragraph stays.
- `submit_inprocess_batch` doc: "Submit a zero-copy in-process request batch."

## Edge Cases & Error Semantics

- Second `init` call: still `Err("bridge already initialized")`.
- `submit_inprocess_batch(vec![])`: still `Err(TransportError::EmptyBatch)`.
- `TransportError::{ArenaFull, SlabFull}` lose their last match in `bridge.rs`; ch09:t05 and ch09:t06 remove the variants.

Removal search, per the chapter spec pattern, for `WriteRequest`, `BatchWriter`, `push_request`, `seal_batch`, `batch_writer`, `write_lock`, `push_request_locked`, and `seal_batch_locked`. After the edit, these hits remain and are allowed:

- `knowledge/domains/ipc/transport-and-rings.md` lines naming `BatchWriter` and `WriteRequest`, rewritten in ch09:t19.
- Two `SAFETY` comments naming `seal_batch()` inside `DataSlab` and `TransportArena` in `transport/mod.rs`, deleted in ch09:t05 and ch09:t06.
- Python locals named `batch_writer` (`src/py/tests/unit/db/adapters/bigquery/test_config.py`) and `write_lock` (`agent/acp/stdio_bridge.py`, `framework/ssr/_ipc.py`, `agent/mcp/stdio.py`), which are unrelated.

The `-w` flag keeps `ShmBatchWriter`, `_BatchWriter`, and `BatchWriteRequest` out of the results.

## Public-Seam Test Blueprint

All `bridge::` tests other than the deleted one pass unchanged after `make_bridge` drops the four fields.

Startup memory. Before the edit, the reservation is `(17 + T) x (1 MiB + 256 x 56 B)` = `(17 + T) x 1,062,912` bytes, where `T` is the server's `config.thread_count` (`nproc` when no thread option is passed).[^http-main] The server's global allocator is mimalloc, which reserves address space in large blocks, so `VmSize` is informational. `VmRSS` and `RssAnon` are the result.

Measure five runs before the edit and five after, rebuilding both artifacts each time inside the release environment.[^bench-env] Define the helper once in the shell:

```bash
source .tmp/bench-env.sh
mkdir -p .tmp/bench/ch09-t03
measure() {
  for r in 1 2 3 4 5; do
    uv run --no-sync vtb run tools.benchmarks.apps.vertebra_app:native_app \
      --host 127.0.0.1 --port 18090 --topology embedded --workers 1 --no-banner &
    job=$!
    until curl -fsS http://127.0.0.1:18090/hello > /dev/null 2>&1; do sleep 0.2; done
    pid=$(ss -Htlnp 'sport = :18090' | sed -E 's/.*pid=([0-9]+).*/\1/')
    { echo "run=$r pid=$pid nproc=$(nproc)"; grep -E '^(VmSize|VmRSS|RssAnon|Threads):' "/proc/$pid/status"; } >> ".tmp/bench/ch09-t03/$1.txt"
    kill "$pid"
    while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
    wait "$job" 2>/dev/null || true
    while ss -Htln 'sport = :18090' | grep -q .; do sleep 0.2; done
  done
}
```

Then:

```bash
(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)
uv run --no-sync maturin develop --uv -r
measure before
# apply the edit
(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)
uv run --no-sync maturin develop --uv -r
measure after
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

The `pid` is the listener's own process, so `kill` stops the server and not only the `uv` wrapper; the loops wait until the process is gone and the port is free before the next run.

Record in the commit body: the run count, `nproc`, the computed reservation in MiB, and the median `VmRSS`, `RssAnon`, and `VmSize` before and after. Report a resident change only as the measured median difference, and write "no resident change" when that difference is inside the larger of the two sides' maximum minus minimum.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features compression -- -D warnings \
  && cargo check -q -p vertebra-core --no-default-features \
  && cargo test -q -p vertebra-core --lib -- bridge::)
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

The memory block above rebuilds the server binary and `_vertebra`; the checksum check proves the shared `.venv` is untouched.

## Acceptance Criteria

- Every Verification command passes.
- `BatchBridge` has no `arena`, `slab`, `write_lock`, or `buffer_pool` field.
- The commit body holds the run count, `nproc`, the computed reservation, and the before and after medians.

## Notes & Discoveries

- `vertebra-http` and `vertebra-py` start the bridge with different sizes; after this task neither size reaches an allocation.

[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
[^core-lib]: repo:src/rs/vertebra-core/src/lib.rs
[^http-main]: repo:src/rs/vertebra-http/src/main.rs
[^bench-targets]: repo:tools/benchmarks/targets.py
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
