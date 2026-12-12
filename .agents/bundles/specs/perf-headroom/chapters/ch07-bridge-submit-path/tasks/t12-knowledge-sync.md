---
type: Task
id: "perf-headroom:ch07:t12"
chapter_id: ch07-bridge-submit-path
title: Knowledge chapters match the code
description: Correct the publish_write ordering statement and the active_flags description in the ring chapter, describe the kept response-lock, type-probe, header, and zero-copy rules in the FFI chapter, and keep the micro-benchmark count and case names in the benchmark chapter correct.
status: stable
state: pending
priority: P2
verification_strategy: docs_only
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t01", "perf-headroom:ch07:t02", "perf-headroom:ch07:t03", "perf-headroom:ch07:t04", "perf-headroom:ch07:t05", "perf-headroom:ch07:t08", "perf-headroom:ch07:t09", "perf-headroom:ch07:t10", "perf-headroom:ch07:t11"]
read_set:
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - tools/benchmarks/micro.py
files:
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests: []
estimated_loc: 45
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ring-doc
    resource: repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
    title: "Ring buffer knowledge chapter"
  - id: ffi-doc
    resource: repo:.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: "FFI and GIL discipline knowledge chapter"
  - id: bench-doc
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark knowledge chapter"
  - id: channel
    resource: repo:src/rs/vertebra-core/src/channel.rs
    title: "publish_write"
  - id: micro
    resource: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
    title: "Registered micro cases"
tags: [documentation, knowledge]
---

# ch07:t12 — Knowledge Chapters Match the Code

## Objective & Scope Boundary

The ring chapter says `try_send_with` runs the `wait_write` `SeqCst` `fetch_add` only when `recv_waiters > 0`.[^ring-doc] `publish_write` runs it on every publish and gates only the futex wake; that increment is the store-load barrier a parking receiver pairs with.[^channel] This task corrects that sentence and the `active_flags` description, describes the chapter's kept changes in the FFI chapter,[^ffi-doc] and keeps the micro-benchmark count and case names in the benchmark chapter correct after t01.[^bench-doc]

Write the current state only. A change reverted under the keep rule is not described; the code it would describe does not exist. Benchmark numbers stay in the task commit bodies: this task adds no results table, no results line, and no throughput figure to any of the three chapters, and it does not edit the benchmark chapter's sentence that no throughput figures are recorded outside `tools/benchmarks/results/`.

Earlier chapters in the stack edit the benchmark chapter first: ch01 (t01 and t03), ch02 (t10), and ch06 (t13). Rebase this task's edits on the text they leave. ch04 and ch12 edit the same chapter, and ch04 also adds cases to `micro.py`, later in the stack; they rebase on this task's text. No earlier chapter edits the ring or FFI chapters.

## Bounded Read Manifest

- `ring-buffers-and-shm.md`: the `ShmHeader` paragraph that ends with "`active_flags` records non-empty response tiers", and the **Send** bullet in "`SpscRing` & `SlotView`".
- `ffi-and-gil-discipline.md`: the truth block, "GIL Release, Inline Writes & Buffer Discipline", and the `drive_native_batch` truth bullet.
- `benchmarks-and-free-threaded.md`: the truth bullet that says `tools/benchmarks/micro.py` "tracks 15 hot-path samples", and the `make bench-micro` row of the command table.
- `channel.rs`: `publish_write`, `publish_read`.
- `micro.py`: the `benchmarks` tuple in `run_all_micro_benchmarks`.[^micro]

## Contracts & Edge Cases

`ring-buffers-and-shm.md`:

- **Send** bullet: `try_send_with` stores `write_head` (`Release`), always runs the `wait_write` `SeqCst` `fetch_add`, and issues the futex wake only when `recv_waiters > 0`.
- `ShmHeader` paragraph, if t04 is kept: `active_flags` on the small ring records non-empty medium, large, and xlarge tiers (bits 1 to 3); the small tier is always probed and has no bit. If t04 is reverted, keep today's wording.

`ffi-and-gil-discipline.md`, each item written only if its task kept the change:

- `SHM_RESPONSE_LOCK` release wakes the condition variable only when a thread waits; the waiter count lives under the lock's mutex (t02).
- On Python 3.12, `drive_native_batch` answers `to_fastpath_tuple` and `iter_tasks` probes without building an `AttributeError`, through the function t03 selected (`_PyObject_LookupAttr`, or `_PyType_Lookup` behind the metatype guard). Read the selected design from t03's commit body.
- The JSON, 500, and 413 header constants are `static` and reach the bridge without a heap copy; `FlushedProtocolResponse.headers_raw` is `Cow<'static, [u8]>` and every site builds the struct through `FlushedProtocolResponse::new` (t05, t08).
- Embedded submits share `bytes` bodies of 64 KiB or more through `PyBackedBytes`; mutable buffers and smaller bodies are copied (t09). Extend the **Writable `PyBuffer` Copy Rule** bullet rather than adding a parallel one.
- The truth block stays within 40 lines; each changed truth bullet stays one sentence.

`benchmarks-and-free-threaded.md`:

- Set the micro sample count in the truth bullet and in the `make bench-micro` row to the number of `benchmark_*` entries in the `run_all_micro_benchmarks` tuple. Count them with `awk '/    benchmarks = \(/{f=1;next} f&&/^    \)/{exit} f' tools/benchmarks/micro.py | grep -c "benchmark_"`, which prints 17 before t01 and 19 after it, unless an earlier chapter registered more.
- Name `drive_native_struct_return` and `request_path_access` in the `make bench-micro` row.
- The `cargo bench` row lists bench targets, not groups, so `response_ring/send_drain_frames` needs no edit there.
- Leave every other number in both lines as it is.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `flow okf validate` | No error or warning naming any of the three files |
| `make review-check` | Passes |
| Stale text | The two `grep` commands below find nothing |

## Verification

```bash
source .tmp/bench-env.sh
flow okf validate
make review-check
grep -n "only executes the" .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
grep -n "15 hot-path samples\|15 Python hot-path" .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
```

## Acceptance Criteria

- The three chapters describe the code as it stands after t01 to t11, in present tense, with no history wording.
- No results table, results line, or throughput figure is added to any of them.
- The micro sample count in the benchmark chapter equals the awk count.

[^ring-doc]: repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
[^ffi-doc]: repo:.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
[^bench-doc]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
[^channel]: repo:src/rs/vertebra-core/src/channel.rs — `publish_write`
[^micro]: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
