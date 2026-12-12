---
type: Task
id: "perf-headroom:ch12:t05"
chapter_id: ch12-free-threaded-contention
title: Layout print and contention profile for cache-line isolation
description: Print the compiler's layout of the four isolation sites, capture a perf c2c profile when the host allows it, and record which sites t06 and t07 change.
status: stable
state: pending
priority: P3
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch12:t04"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response.rs
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
files:
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests: []
estimated_loc: 70
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bridge
    resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
    title: "Embedded correlation shards"
  - id: shm
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
    title: "Shared-memory correlation shards"
  - id: inflight
    resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
    title: "Shard slab written on every insert and take"
  - id: backpressure
    resource: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureController
    title: "Admission controller and its unpadded metrics"
  - id: server-state
    resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
    title: "Server state cloned per request"
  - id: peer-shard
    resource: repo:src/rs/vertebra-http/src/response.rs::handle_with_peer_shard
    title: "Request handler that reads the server state"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments, Quiet-Host Rule, and Outcome Recording"
tags: [free-threading, profiling, cache-lines]
---

# ch12:t05 — Layout Print and Contention Profile for Cache-Line Isolation

## Objective & Scope Boundary

t06 and t07 change only sites that evidence selects. The layouts behind the isolation lead were inferred by hand, so this task prints the real layout first, and profiles cache-line contention when the host allows it. It changes no code.

| Site | Field | Per-request write | Changed by |
| --- | --- | --- | --- |
| `BridgeCorrelation`[^bridge] | `shards: [Mutex<InFlightRequests>; BRIDGE_SHARDS]` | Shard lock; `free_list` length on insert and take[^inflight] | t06 |
| `ShmDispatcher`[^shm] | `correlation_shards: [Mutex<InFlightRequests>; SHM_CORRELATION_SHARDS]` | Same | t06 |
| `BackpressureController`[^backpressure] | `metrics: BackpressureMetrics` | `accepted.fetch_add` beside read-mostly fields | t07 |
| `ServerState`[^server-state] | The `Arc` strong count before the first fields | `Arc::clone(&state)` in each request's `service_fn` call | t07 |

## Bounded Read Manifest

- The six source files in `read_set`, for field names and the functions that touch each field.
- Chapter spec — `Environments`, `Quiet-Host Rule`, and `Outcome Recording`.[^chapter]

## Contracts & Edge Cases

### Layout Print

On the installed nightly toolchain, into a scratch target directory, from the worktree root:

```bash
source .tmp/bench-env.sh
AB=.tmp/ch12; mkdir -p "$AB/t05"; OUT="$(realpath "$AB/t05")"
(cd src/rs && PYO3_PYTHON="$(realpath "$PYO3_PYTHON")" cargo +nightly-2026-04-01 rustc -p vertebra-http --lib --release \
  --target-dir "$OUT/layout-target" -- -Zprint-type-sizes) > "$OUT/type-sizes.txt" 2>&1
grep -E -A40 'type: `[^`]*(BridgeCorrelation|ShmDispatcher|BackpressureController|BackpressureMetrics|ServerState)[^`]*`' "$OUT/type-sizes.txt"
grep -E -A12 'type: `std::sync::Mutex<[^`]*InFlightRequests>`' "$OUT/type-sizes.txt"
```

Record each struct's size, alignment, and field offsets in the note, including `ArcInner<ServerState>` when the print lists it. The print is compiler output for this build; field order can change between builds, so t06 and t07 rerun it after their change.

### Contention Profile

`perf c2c` needs `kernel.perf_event_paranoid` at 1 or lower. The host reports 4, and only the machine owner changes that host-wide security setting. The task does not run `sysctl` or `sudo`.

1. Read `sysctl -n kernel.perf_event_paranoid`. At 1 or lower, go to step 3.
2. Ask the user once, with a structured choice: the machine owner lowers the setting now and the task rereads it, or the task proceeds layout-only. Layout-only skips step 3.
3. For each of `vtb-ft-native-8w` and `vtb-shm-native-4w`, on `hello`, under the Quiet-Host Rule (with `export FT_PYTHON=3.15t` for the free-threaded target):

   ```bash
   "$PYO3_PYTHON" -m tools.benchmarks run -t <target> -s hello -d 30 -w 3 -c 128 -o "$AB/t05/<target>.jsonl" &
   sleep 10
   perf c2c record -p "$(pgrep -d, -x vertebra-server)" -o "$AB/t05/<target>.c2c" -- sleep 12
   wait
   perf c2c report -i "$AB/t05/<target>.c2c" --stdio --full-symbols > "$AB/t05/<target>.c2c.txt"
   ```

   `pgrep -x` matches the process name exactly, so it never matches the shell that runs it.

What each path measures:

- **With the profile:** the cache lines with the most HITM events (a load that hits a line another core modified), with the symbol and offset of each access. That separates false sharing, which isolation removes, from true sharing of one field, which it cannot.
- **Layout-only:** which fields written per request share a 64-byte line with other fields read or written per request. It cannot show whether that line moves between cores under load, so a selected site may gain nothing; the A/B run in t06 or t07 is then the only runtime evidence. The note says the selection is layout-only.

### Selection Rule

With the profile, per site:

- **Selected** when one of the top 10 cache lines by HITM count is accessed by that site's functions at two or more offsets that belong to different fields in the printed layout.
- **Not selected** when the site's line shows accesses at one field only, or when the site's functions do not appear in the top 10 lines.

Functions per site: `register_pending` and the completion paths for `BridgeCorrelation`; the dispatch and completion paths and `InFlightRequests::insert` or `take` for `ShmDispatcher`; `try_acquire` and `try_acquire_for_path` for the metrics; `handle_with_peer_shard` and the `service_fn` closures for `ServerState`.[^peer-shard]

Layout-only, per site: **selected** when the printed layout puts a field written per request in the same 64-byte line as another field read or written per request; otherwise **not selected**.

### How t06 and t07 Use the Selection

The note's selection list tells t06 and t07 which sites to pad. Both tasks still run when none of their sites is selected: each records `Outcome: no site selected` in the note and completes with no code change, per the chapter's `Outcome Recording`.

## Test Matrix

| Check | Expected |
| --- | --- |
| Layout of all four structs and `Mutex<InFlightRequests>` | Recorded in the note |
| Paranoid value and the user's choice | Recorded in the note |
| c2c report for both targets | Recorded in the note, or the note says the selection is layout-only |
| Selection list | One line per site: selected or not, with the evidence |

## Verification

```bash
source .tmp/bench-env.sh
git status --short
flow okf validate
```

## Acceptance Criteria

- The note gains a `Layout and Contention Profile` section with the layouts, the paranoid value, the top cache lines with their symbols and offsets or the layout-only statement, and the selection list.
- No source file changes.

[^bridge]: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
[^shm]: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
[^inflight]: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
[^backpressure]: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureController
[^server-state]: repo:src/rs/vertebra-http/src/server.rs::ServerState
[^peer-shard]: repo:src/rs/vertebra-http/src/response.rs::handle_with_peer_shard
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
