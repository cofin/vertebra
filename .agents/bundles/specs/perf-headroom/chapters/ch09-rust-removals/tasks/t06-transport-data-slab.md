---
type: Task
id: "perf-headroom:ch09:t06"
chapter_id: ch09-rust-removals
title: Remove DataSlab
description: Delete DataSlab with its tests and TransportError::SlabFull, drop the imports only it used, and rewrite the transport docs that describe the slab writer.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t05"]
read_set:
  - src/rs/vertebra-core/src/transport/mod.rs
files:
  - src/rs/vertebra-core/src/transport/mod.rs
tests:
  - src/rs/vertebra-core/src/transport/mod.rs
estimated_loc: 155
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode
    title: "Transport node, data slab, and module docs"
tags: [cleanup, ipc, transport]
---

# ch09:t06 — Remove DataSlab

## Objective & Scope Boundary

`DataSlab` was the bridge writer's byte store; after ch09:t03 nothing writes into it (R9.1).[^core-transport] This task deletes it, the variant only it built, and the docs that describe the writer (R9.7). Slab-backed snapshots keep their owned `Vec<u8>` slab, which `new`, `new_with_flags`, and `deserialize_from` build.

## Bounded Read Manifest

- `transport/mod.rs`: module doc, `use` lines, `TransportError`, the `TransportNode` doc, `DataSlab` with its `unsafe impl Send/Sync` and `impl`, and the `InProcessRequest` doc.
- `mod tests`: the `DataSlab tests` block.

## Contracts & Edge Cases

Remove:

| Symbol | Note |
| --- | --- |
| `DataSlab`, its `unsafe impl Send/Sync`, and its `impl` | Whole type, including the `SAFETY` comment that names `seal_batch()`. |
| Tests `slab_*` in the `DataSlab tests` block | They test the removed type only. |
| `TransportError::SlabFull` | Only `DataSlab` built it. |
| `UnsafeCell` and `AtomicUsize` imports | Remove each that has no other use. |

Rewrite these docs in present tense:

- Module doc: "Request transport: batch snapshots, in-process requests, and shared-memory batch framing."
- `TransportNode`: variable-length data lives in the batch slab of a slab-backed or shared-memory snapshot; the node holds only `u32` offsets and lengths.
- `InProcessRequest`: drop the clause about a fixed `DataSlab` and the batch writer mutex.

Removal search, per the chapter spec pattern, for `DataSlab` and `SlabFull`. After the edit, hits may only be `knowledge/domains/ipc/transport-and-rings.md`, `knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md`, and `product/product-guidelines.md` (all rewritten in ch09:t19), and `docs/changelog/`. Any other hit stops the task.

Edge case: `cargo check --no-default-features` still compiles.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `transport::tests::compressed_slab_snapshot_reads_every_field` (ch09:t01) | Passes unchanged. |
| `TransportNode`, snapshot, overflow, and corrupt-segment tests | Pass unchanged. |
| `slab_*` tests | Deleted with the type. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core --all-targets --features compression -- -D warnings \
  && cargo check -q -p vertebra-core --no-default-features \
  && cargo check -q -p vertebra-http --features compression \
  && cargo test -q -p vertebra-core --lib -- transport:: bridge:: \
  && cargo test -q -p vertebra-core --test it -- shm \
  && cargo bench -p vertebra-core --bench shm_transport -- --test \
  && cargo bench -p vertebra-core --features compression --bench codec -- --test)
```

No command links Python. No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- The removal search finds no hit in `src/`, `tools/`, or `docs/` outside `docs/changelog/`.

[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode
