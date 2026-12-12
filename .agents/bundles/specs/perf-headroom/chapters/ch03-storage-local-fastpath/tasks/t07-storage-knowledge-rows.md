---
type: Task
id: "perf-headroom:ch03:t07"
chapter_id: ch03-storage-local-fastpath
title: Record the storage numbers and behaviour in knowledge
description: Update the two storage comparator rows with this chapter's per-call latencies, rebased on the DuckDB rows ch02 writes first, and add object storage truth bullets for the kept root, traversal, read, and put behaviour.
status: stable
state: pending
priority: P2
verification_strategy: docs_only
worksheet_format: compact
depends_on: ["perf-headroom:ch03:t02", "perf-headroom:ch03:t05", "perf-headroom:ch03:t06"]
read_set:
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
  - .agents/bundles/specs/perf-headroom/chapters/ch03-storage-local-fastpath/spec.md
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/tasks/t10-knowledge-sync.md
files:
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
tests: []
estimated_loc: 35
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: driver-limits
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "Adapter Results Against Third-Party Drivers table"
  - id: storage-limits
    resource: repo:.agents/bundles/knowledge/domains/storage/object-storage-limitations.md
    title: "Object storage truth block"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch03-storage-local-fastpath/spec.md
    title: "Chapter contracts and Verified Path Behaviour table"
  - id: ch02-knowledge
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/tasks/t10-knowledge-sync.md
    title: "ch02 edits the same adapter results table first"
tags: [knowledge, storage, benchmarks]
---

# ch03:t07 — Record the Storage Numbers and Behaviour in Knowledge

## Objective & Scope Boundary

The knowledge chapters state the storage per-call latencies and the behaviour this chapter measured and kept.[^chapter] Numbers come from the commit bodies of ch03:t02, ch03:t05, and ch03:t06, and from one comparator capture. No code changes.

ch02-duckdb-statement-reuse edits `database-driver-limitations.md` first, in ch02:t10: it rewrites the DuckDB rows of the same table and adds a dated sentence below it.[^ch02-knowledge] This task rebases on that text and leaves the DuckDB rows and their sentence as ch02 wrote them.

## Bounded Read Manifest

- `database-driver-limitations.md` — the `## Adapter Results Against Third-Party Drivers` intro line, the sentence ch02:t10 adds below the table, and the `Storage file:// sync get` and `Storage memory:// sync put` rows.[^driver-limits]
- `object-storage-limitations.md` — the truth block and its `sources`.[^storage-limits]
- The commit bodies of ch03:t02, ch03:t05, and ch03:t06.

## Contracts & Edge Cases

- Take Vertebra numbers from the last kept change for each row. `file://` get uses the after median of the latest kept task among t05 and t02, or t02's before median when both reverted. `memory://` put uses t06's after median when kept, else its before median.
- Take the `obstore` figures from one round of the chapter's local and memory captures without `--no-external`, after `source .tmp/bench-env.sh`, launched with `"$PYO3_PYTHON"`. If `obstore` is not importable there, keep the current comparator figure.
- Each row's Status is `at or ahead` or `behind` by comparing medians. The cause column names what remains, in one or two sentences, for example the `realpath` walk and the native read.
- Below the table, extend the sentence ch02:t10 adds with one clause: the storage rows were measured on `<date>` in ch01's release environment, five interleaved rounds, 500 iterations (50 warmup). The table keeps one dated note, and no new table, section, or throughput figure is added.
- In `object-storage-limitations.md`, add truth bullets only for kept behaviour, each with an existing footnote (`py-store`, `storage-store-rs`, or `storage-lib-rs`):
  - The root resolved once per store, shared by stores derived with `to_async` and `to_sync`, and matching native `LocalFileSystem::new_with_prefix`.
  - The traversal fix: when the root link is re-pointed after open, a key that escapes through the original root raises the traversal `ValueError` instead of being written outside the root through that root's link. A key that escapes only through the new target is accepted and lands under the original root.
  - The 3.12 symlink-loop `RuntimeError`, raised for `ELOOP` and for Windows `winerror` 1921, against the 3.13+ native error.
  - Calling-thread sync reads with the GIL released, only outside a Tokio runtime.
  - The one-call result for default sync puts.
- When ch03:t02 reverted, the first three bullets are omitted, and the `file://` row's cause keeps naming the per-call root resolution.
- Write in present tense and keep the truth block at 40 lines or fewer.

## Test Matrix

| Check | Assertion |
| --- | --- |
| `flow okf validate` | No error or warning names either edited file |
| Read-through | Every number appears once, each bullet matches the kept code, and the DuckDB rows match ch02:t10's text |

## Verification

Run from the worktree root:

```bash
flow okf validate
```

## Acceptance Criteria

- Both storage rows show per-call latencies from this chapter and an accurate cause.
- The limitations chapter describes only behaviour that is in the tree, including the traversal fix when ch03:t02 is kept.
- The DuckDB rows and the sentence ch02:t10 wrote are unchanged apart from the added storage clause.

[^driver-limits]: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md — storage rows in the adapter results table.
[^storage-limits]: repo:.agents/bundles/knowledge/domains/storage/object-storage-limitations.md — truth block.
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch03-storage-local-fastpath/spec.md — contracts and Verified Path Behaviour.
[^ch02-knowledge]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/tasks/t10-knowledge-sync.md — the adapter results table edits and the dated sentence below it.
