---
type: Task
id: "perf-headroom:ch09:t19"
chapter_id: ch09-rust-removals
title: Correct IPC, FFI, product, and checklist text
description: Rewrite the IPC, worker FFI, hot-path, domain index, product, and review-checklist sentences so they describe the bridge without a slab writer, codec, or buffer pool and list only the _vertebra functions that still exist.
status: stable
state: pending
priority: P3
verification_strategy: doc_sync
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t01", "perf-headroom:ch09:t03", "perf-headroom:ch09:t04", "perf-headroom:ch09:t05", "perf-headroom:ch09:t06", "perf-headroom:ch09:t07", "perf-headroom:ch09:t15", "perf-headroom:ch09:t18"]
read_set:
  - .agents/bundles/knowledge/domains/ipc/transport-and-rings.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/domains/index.md
  - .agents/bundles/product/product-guidelines.md
  - .agents/skills/review-core/references/checklist.md
files:
  - .agents/bundles/knowledge/domains/ipc/transport-and-rings.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/domains/index.md
  - .agents/bundles/product/product-guidelines.md
  - .agents/skills/review-core/references/checklist.md
tests: []
estimated_loc: 45
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ipc-domain
    resource: repo:.agents/bundles/knowledge/domains/ipc/transport-and-rings.md
    title: "IPC domain chapter"
  - id: ipc-bridge
    resource: repo:.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
    title: "Tiered rings and batch bridge chapter"
  - id: hot-path
    resource: repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: "Hot-path pattern chapter"
  - id: ffi
    resource: repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
    title: "PyO3 FFI chapter"
  - id: domains-index
    resource: repo:.agents/bundles/knowledge/domains/index.md
    title: "Domain chapter index"
  - id: guidelines
    resource: repo:.agents/bundles/product/product-guidelines.md
    title: "Product guidelines"
  - id: review-checklist
    resource: repo:.agents/skills/review-core/references/checklist.md
    title: "Review checklist rule RT-11"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "Bridge after the slab writer removal"
tags: [knowledge, ipc, pyo3]
---

# ch09:t19 — Correct IPC, FFI, Product, and Checklist Text

## Objective & Scope Boundary

After the core and Python lanes, seven files name removed items or describe a removed behaviour (R9.7). This task rewrites those sentences in present tense against the code as it stands.[^core-bridge] It changes no other text in those files. Per the root measurement rule, it adds no measured figure; the startup memory medians stay in the ch09:t03 commit body.

Earlier chapters edit two of these files first: ch05 edits `pyo3-ffi-and-batch-dispatch.md`. This task rebases on ch05's text and changes only the two inventory bullets below. Later chapters edit two others: ch10 edits the `hot-path-and-async-dispatch.md` sentence about `_guard_native_coro`, and ch11 edits PERF-09 in `checklist.md`; this task touches only the `BufferPool` clauses and RT-11.

## Bounded Read Manifest

Each file under `files`, at the lines that match:

```bash
grep -nw -e DataSlab -e TransportArena -e BufferPool -e BatchWriter -e WriteRequest -e ArenaFull -e SlabFull \
  -e submit_results -e stream_file_chunks -e pooled -e 'BatchBridge::init' <file>
grep -n -e 'Spsc(SlotView)' -e 'per sealed batch slab' -e 'transport arenas' -e 'MpmcSlotView`/`SlotView' <file>
```

## Contracts & Edge Cases

| File | Sentence | Present-tense content |
| --- | --- | --- |
| `domains/ipc/transport-and-rings.md`[^ipc-domain] | `CompressionCodec` row | "`None`/`Lz4`/`Zstd`, encoded as `flags::COMPRESSED` plus bits 6-7. `BatchSnapshot` decodes inbound flagged slabs; no request path compresses a batch." |
| same | `Transport`, `Backend`, `InProcessRequest`, `TransportError` row | Drop `ArenaFull` and `SlabFull` from the `TransportError` variant list. |
| same | `TransportNode`, `BatchSnapshot`, `ShmSlotHolder` row | Drop `DataSlab`, `TransportArena`, and `transport::BufferPool` from the symbol list, and `\| Spsc(SlotView)` from the backing list. |
| same | `bridge` row | Drop `BatchWriter` and `WriteRequest`. |
| same | `lib.rs` re-export sentence | Drop `WriteRequest`. `SlotView` stays; the SPSC ring still returns it. |
| same | `transport.rs` FFI row | Drop `submit_results`. |
| `architecture/ipc/tiered-rings-and-batch-bridge.md`[^ipc-bridge] | Truth bullet on `BatchSnapshot` backings | "borrowed SHM slots (`MpmcSlotView`)" in place of "borrowed SHM slots (`MpmcSlotView`/`SlotView`)". |
| same | `TransportNode` & `InProcessRequest` bullet | "no copy into a slab, and no size cap" in place of "no `DataSlab` copy, and no 1 MiB cap". |
| same | `BatchSnapshot` Backings bullet | Backings are `Vec<InProcessRequest>`, a borrowed shared-memory slot (released on `Drop`), a one-shot `VQOV` overflow segment, or an owned `(slab, nodes)` pair from `new`, `new_with_flags`, or `deserialize_from`. The compressed-slot sentence stays. |
| same | `BatchBridge` section opening | "Initialized once via `BatchBridge::init(max_workers)` strictly in `Topology::Embedded`. It reserves no request buffers; `max_workers` seeds the consumer count." |
| `patterns/python/hot-path-and-async-dispatch.md`[^hot-path] | `Request::body` bullet | "...so in-flight I/O never pins a snapshot's backing (an in-process request list or a shared-memory slot)." |
| same | Unpinning bullet | "...so suspended I/O tasks never pin a snapshot's backing (an in-process request list or a shared-memory slot) or pay per-request error-stub allocation on the success path." |
| `architecture/worker/pyo3-ffi-and-batch-dispatch.md`[^ffi] | Protocol and stream drivers bullet | Drop `, and stream_file_chunks`; the list ends with `shutdown_wsgi_executor`. |
| same | Transport bullet | Drop `submit_results` from the closing parenthesis. |
| `domains/index.md`[^domains-index] | IPC entry | "...tiered ring pairs, in-process bridge, batch snapshots, and compression codecs." |
| `product/product-guidelines.md`[^guidelines] | Rust shared memory bullet | Replace ", and recycle `TransportArena` / `DataSlab` allocations through `BufferPool`" with "; embedded ingress hands requests to the bridge as zero-copy `InProcessRequest` batches". |
| `.agents/skills/review-core/references/checklist.md`[^review-checklist] | RT-11 | "**RT-11**: A `BatchSnapshot` returns its borrowed shared-memory slot exactly once, when it drops; no snapshot backing draws from a buffer pool. Verify: `ShmSlotHolder` and the snapshot tests in `transport/mod.rs`." The rule keeps its ID. |

`domains/index.md` is a subdirectory index and stays without frontmatter. Keep every existing footnote id in the knowledge chapters. Add none unless a sentence cites a file the chapter does not cite yet.

## Test Matrix

No code tests. The searches below are the check.

## Verification

```bash
source .tmp/bench-env.sh
grep -rnw -e DataSlab -e TransportArena -e BufferPool -e BatchWriter -e WriteRequest -e ArenaFull -e SlabFull \
  -e submit_results -e stream_file_chunks \
  .agents/bundles/knowledge .agents/bundles/product .agents/skills/review-core/references/checklist.md
grep -rn -e 'Spsc(SlotView)' -e 'per sealed batch slab' -e 'transport arenas' -e 'MpmcSlotView`/`SlotView' \
  .agents/bundles/knowledge .agents/bundles/product
flow okf validate
make review-check
```

The `-w` flag keeps `ShmBatchWriter`, which stays, out of the results.

## Acceptance Criteria

- Both searches print nothing.
- `flow okf validate` reports no finding for the six bundle files, and `make review-check` passes.

[^ipc-domain]: repo:.agents/bundles/knowledge/domains/ipc/transport-and-rings.md
[^ipc-bridge]: repo:.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
[^hot-path]: repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
[^ffi]: repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
[^domains-index]: repo:.agents/bundles/knowledge/domains/index.md
[^guidelines]: repo:.agents/bundles/product/product-guidelines.md
[^review-checklist]: repo:.agents/skills/review-core/references/checklist.md
[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
