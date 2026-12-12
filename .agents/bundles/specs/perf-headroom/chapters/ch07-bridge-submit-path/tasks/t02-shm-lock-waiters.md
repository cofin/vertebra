---
type: Task
id: "perf-headroom:ch07:t02"
chapter_id: ch07-bridge-submit-path
title: The response lock wakes only waiting threads
description: ShmResponseLock tracks waiters beside the locked flag under one mutex and calls notify_one after unlocking, only when a thread waits; the number of futex wakes that found no sleeper, per request, under strace decides whether the change stays.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch07:t01"]
read_set:
  - src/rs/vertebra-py/src/transport.rs
  - tools/benchmarks/targets.py
  - tools/benchmarks/apps/vertebra_app.py
files:
  - src/rs/vertebra-py/src/transport.rs
tests:
  - src/rs/vertebra-py/src/transport.rs
estimated_loc: 170
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: guard
    resource: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
    title: "Response lock guard and release"
  - id: lock-detached
    resource: repo:src/rs/vertebra-py/src/transport.rs::lock_shm_response_detached
    title: "Blocking acquire"
  - id: lock-test
    resource: repo:src/rs/vertebra-py/src/transport.rs::shm_response_lock_serializes_concurrent_multithreaded_producers
    title: "Existing concurrent producer test"
  - id: targets
    resource: repo:tools/benchmarks/targets.py
    title: "vtb-shm-native targets and the vtb run command line"
  - id: bench-app
    resource: repo:tools/benchmarks/apps/vertebra_app.py
    title: "native_app and its /hello route"
tags: [concurrency, shared-memory, worker-bridge]
---

# ch07:t02 — The Response Lock Wakes Only Waiting Threads

## Objective & Scope Boundary

Today every release of the shared-memory response lock calls `Condvar::notify_one` while holding the mutex, once per submitted batch, single response, or stream frame group.[^guard] Rust's futex-based `notify_one` always makes a `futex` wake system call, waiter or not. After this task a release wakes the condition variable only when a thread waits in `lock_shm_response_detached`.[^lock-detached] Requirement R7.1.

In scope: `ShmResponseLock`, `SHM_RESPONSE_LOCK`, `ShmResponseGuard`, `lock_shm_response`, `lock_shm_response_detached`. Out of scope: every caller, the ring writes, and notification flushing.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs`: the items above, and the test `shm_response_lock_serializes_concurrent_multithreaded_producers`.[^lock-test]
- Callers to scan, not edit: `ResponseSubmitter::submit_raw_inner`, `submit_batch_raw_shm`, `ResponseSubmitter::submit_batch_flushed`, `submit_raw_response`, `submit_shm_stream_frames`.
- `tools/benchmarks/targets.py`: `_vertebra_run` and the `vtb-shm-native-1w` target, for the server command line.[^targets]

## Symbol & Signature Contracts

```rust
struct ShmResponseLockState {
    locked: bool,
    waiters: u32,
}

struct ShmResponseLock {
    state: Mutex<ShmResponseLockState>,
    cv: Condvar,
}

impl ShmResponseLock {
    const fn new() -> Self;
    fn lock(&'static self, py: Python<'_>) -> ShmResponseGuard;
    fn lock_detached(&'static self) -> ShmResponseGuard;
}

struct ShmResponseGuard(&'static ShmResponseLock);

static SHM_RESPONSE_LOCK: ShmResponseLock = ShmResponseLock::new();

fn lock_shm_response(py: Python<'_>) -> ShmResponseGuard;
fn lock_shm_response_detached() -> ShmResponseGuard;
```

- `lock_shm_response` and `lock_shm_response_detached` keep their names and signatures and call `SHM_RESPONSE_LOCK.lock(py)` and `SHM_RESPONSE_LOCK.lock_detached()`. No caller changes.
- `lock(py)`: `try_lock` the mutex; if it succeeds and `!locked`, set `locked = true` and return. Otherwise `py.detach(|| self.lock_detached())`. It never reads or writes `waiters`.
- `lock_detached()`: lock the mutex. If `locked`, add one to `waiters`, loop on `cv.wait` while `locked`, then subtract one. Set `locked = true` and return.
- `Drop for ShmResponseGuard`: lock the mutex, set `locked = false`, read `wake = waiters > 0`, drop the mutex guard, then call `notify_one` only if `wake`.
- Poisoned mutexes recover with `unwrap_or_else(PoisonError::into_inner)` as today.
- A doc comment on `ShmResponseLockState` states the invariant: `waiters` changes only under `state`'s mutex.

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| No contention (GIL builds, one submitting thread) | Fast path; release takes the mutex, finds `waiters == 0`, no `notify_one` |
| Waiter registered before release | Release reads `waiters > 0` under the mutex and wakes it after unlocking; `cv.wait` cannot miss a notify issued after it released the mutex |
| Thread blocked on the mutex, not yet waiting | It acquires the mutex after release, sees `locked == false`, and takes the lock without waiting |
| Woken waiter finds the lock taken by a fast-path thread | It waits again and stays counted; that thread's release wakes one waiter |
| Spurious wake | The `while locked` loop waits again |

## Public-Seam Test Blueprint

Tests live in the `tests` module of `transport.rs`. Each new test uses its own test-local `static LOCK: ShmResponseLock = ShmResponseLock::new();`, so parallel tests never share a lock.

| Test | Assertion |
| --- | --- |
| New `shm_response_lock_wakes_every_registered_waiter` (deterministic) | The main thread takes `LOCK.lock_detached()` and starts four threads that each call `LOCK.lock_detached()`. It polls `LOCK.state` every millisecond, for at most 10 seconds, until `waiters == 4`; at that point all four are inside `cv.wait`. It drops its guard. Each waiter, once it holds the lock, sends its index on an `mpsc` channel and drops its guard. The main thread receives four indices with `recv_timeout(Duration::from_secs(5))` each; a timeout is a lost wake and fails the test. After joining, `LOCK.state` shows `locked == false` and `waiters == 0`. |
| New `shm_response_lock_hands_off_to_every_waiter` (stress) | Six threads call `LOCK.lock_detached()` 2,000 times each and two call `Python::attach(\|py\| LOCK.lock(py))` 500 times each. Inside the section each thread asserts `!IN_SECTION.swap(true)`, calls `std::thread::yield_now()`, clears the flag, and bumps a counter. A coordinator thread sends on an `mpsc` channel when all join; `recv_timeout(Duration::from_secs(60))` timing out fails the test. The counter equals the total, and `LOCK.state` ends with `locked == false` and `waiters == 0`. |
| `shm_response_lock_serializes_concurrent_multithreaded_producers` | Passes unchanged |
| `submit_batch_raw_shm_extracts_before_locking_and_handles_errors` | Passes unchanged (re-entrant fast-path probe) |

## Verification

Fast checks:

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- transport::tests::shm_response_lock transport::tests::submit_batch_raw_shm)
for i in $(seq 10); do (cd src/rs && cargo test -p vertebra-py --lib -q -- shm_response_lock_wakes_every_registered_waiter shm_response_lock_hands_off_to_every_waiter) || break; done
```

### Deciding measurement: empty futex wakes per request

The deciding number is the count of `futex` calls that match `FUTEX_WAKE_PRIVATE, 1) = 0`, divided by the 200 responses `oha` reports. Those are `notify_one` wakes that found no sleeper, which is exactly the call this change removes: about one per batch submit, roughly 0.1 to 0.2 µs, spread over a batch at concurrency 64, likely smaller than the run-to-run spread of requests per second. The total `futex` count per request (Tokio park and unpark in the server, the GIL, ring handshakes, and these wakes) is a secondary column that does not decide.

`strace` must be on the host with `--seccomp-bpf`: `command -v strace` prints a path and `strace --help | grep -q -- --seccomp-bpf` succeeds (`/usr/bin/strace`, version 6.19, on the planning host, passes both). `--seccomp-bpf` first shipped in strace 5.3. If `strace` is missing or older, install the distribution's current `strace` package. If no strace with `--seccomp-bpf` can be installed, the task stops before editing code and reports it to the coordinator: tracing every system call of every thread slows the server enough to change batch sizes, and the server scenarios alone do not decide this change. The trace needs `ptrace` on a child process, which `kernel.yama.ptrace_scope` at 0 or 1 allows.

`-ff` follows every thread and writes one file per thread, so no line is split into `unfinished` and `resumed` halves; `--seccomp-bpf` takes effect only with `-f` or `-ff` and stops a thread only on `futex`. If strace prints a warning that the seccomp-bpf filter could not be set up, it falls back to stopping on every system call; discard that round.

Build both sides with steps 1 to 3 of the chapter's Measurement Procedure, with `S=.tmp/bench/ch07-t02`. Then run five rounds, alternating sides, each round under ch01's Quiet-Host Rule. The server starts under `setsid`, so its whole process tree is one process group; `strace` starts with `-o FILE PROG`, so it blocks `SIGINT` and exits after the server does.

```bash
source .tmp/bench-env.sh
S=.tmp/bench/ch07-t02
EXT="$("$PYO3_PYTHON" -c 'import vertebra._vertebra as m; print(m.__file__)')"
URL=http://127.0.0.1:8010/hello
for r in 1 2 3 4 5; do
  if [ $((r % 2)) -eq 1 ]; then sides="before after"; else sides="after before"; fi
  for side in $sides; do
    cp "$S/$side/$(basename "$EXT")" "$EXT"
    export VERTEBRA_SERVER_BINARY="$PWD/$S/$side/vertebra-server"
    rm -rf "$S/futex-$side-r$r" && mkdir -p "$S/futex-$side-r$r"
    VERTEBRA_WORKERS=1 setsid sh -c 'echo $$ > "$1"; shift; exec "$@"' sh "$S/pgid" \
      strace -ff --seccomp-bpf -e trace=futex -o "$S/futex-$side-r$r/trace" -- \
      "$UV_PROJECT_ENVIRONMENT/bin/vtb" run tools.benchmarks.apps.vertebra_app:native_app \
      --host 127.0.0.1 --port 8010 --topology shm --workers 1 --no-banner &
    timeout 120 sh -c "until curl -sf $URL >/dev/null; do sleep 0.2; done"
    PGID="$(cat "$S/pgid")"
    oha -n 200000 -c 64 --no-tui --output-format json "$URL" > "$S/oha-$side-r$r.json"
    kill -INT -- "-$PGID"
    timeout 60 sh -c "while kill -0 $PGID 2>/dev/null; do sleep 0.2; done"
  done
done
unset VERTEBRA_SERVER_BINARY
```

- If the `until curl` wait times out, or `strace` is still running when the second `timeout` ends, run `kill -KILL -- "-$PGID"`, discard that round, and run it again.
- A round counts only if `statusCodeDistribution["200"]` in its `oha` file is 200,000.
- The trace files cover every process and thread in the tree, including start-up and shutdown; both sides carry the same fixed cost.

Normalise and summarise. `empty` is the deciding column; `total` is secondary:

```bash
"$PYO3_PYTHON" - "$S" <<'EOF'
import json
import statistics
import sys
from pathlib import Path

root = Path(sys.argv[1])
for side in ("before", "after"):
    columns = {"empty": [], "total": []}
    for r in range(1, 6):
        lines = [line for path in (root / f"futex-{side}-r{r}").glob("trace.*") for line in path.read_text().splitlines()]
        ok = json.loads((root / f"oha-{side}-r{r}.json").read_text())["statusCodeDistribution"]["200"]
        columns["empty"].append(sum("FUTEX_WAKE_PRIVATE, 1) = 0" in line for line in lines) / ok)
        columns["total"].append(sum(line.startswith("futex(") for line in lines) / ok)
    for name, values in columns.items():
        print(side, name, [round(v, 4) for v in values], "median", round(statistics.median(values), 4), "spread", round(max(values) - min(values), 4))
EOF
```

### Regression check: server scenarios

Run the server scenarios with step 4 of the Measurement Procedure, five interleaved rounds per side:

```bash
TARGETS=vtb-shm-native-1w,vtb-shm-native-4w SCENARIOS=hello,json \
  BENCH_ARGS="-o $S/server-$side-r$r.jsonl --note ch07-t02-$side-r$r" make bench-run
```

Take the `rps` and `latency_p99_s` fields per target and scenario from the JSONL rows.[^targets][^bench-app]

### Keep rule

The change stays only if both hold:

1. The after median of empty futex wakes per request is lower than the before median by more than the spread, where spread is the larger of the two sides' maximum minus minimum.
2. No `rps` median for `hello` or `json` on `vtb-shm-native-1w` or `vtb-shm-native-4w` is lower on the after side by more than that key's spread.

Otherwise restore `transport.rs` from the parent commit. Both new tests read `ShmResponseLockState`, so they leave with the change; the existing producer test keeps covering today's lock. The numbers then go in the body of an empty commit (`git commit --allow-empty`), so the measured result stays on the branch. Finish with step 7 of the Measurement Procedure.

## Acceptance Criteria

- `notify_one` runs only after the mutex guard is dropped and only when `waiters > 0`.
- When kept, the deterministic test and the stress test pass ten consecutive runs.
- The commit body holds the futex-per-request table (five values, median, and spread per side for the deciding empty-wake column and the secondary total column), the server table, and whether the change was kept.

## Notes & Discoveries

- Root spec Failure Modes require the waiter count under the mutex that guards the lock flag; this design keeps both in one `Mutex<ShmResponseLockState>`.

[^guard]: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
[^lock-detached]: repo:src/rs/vertebra-py/src/transport.rs::lock_shm_response_detached
[^lock-test]: repo:src/rs/vertebra-py/src/transport.rs::shm_response_lock_serializes_concurrent_multithreaded_producers
[^targets]: repo:tools/benchmarks/targets.py — `_vertebra_run`, `vtb-shm-native-1w`, `vtb-shm-native-4w`
[^bench-app]: repo:tools/benchmarks/apps/vertebra_app.py — `native_app`, `/hello`, `/json`
