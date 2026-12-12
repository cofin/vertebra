---
type: Task
id: "perf-headroom:ch09:t09"
chapter_id: ch09-rust-removals
title: Remove zero-caller vertebra-http items and the bench support module
description: Delete RequestTags, BatchLimit::batch_size, ShmDispatcher::ring_pairs, ShmDispatcher::shard_count with the test line that only names it, SseEvent::encode_into, and the uncompiled benches/support/mod.rs.
status: stable
state: pending
priority: P3
verification_strategy: static_check
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-http/src/batcher.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/benches/support/mod.rs
  - src/rs/vertebra-http/Cargo.toml
files:
  - src/rs/vertebra-http/src/batcher.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/benches/support/mod.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
estimated_loc: 205
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-batcher
    resource: repo:src/rs/vertebra-http/src/batcher.rs::RequestTags
    title: "Unused request tag struct and batch size accessor"
  - id: http-shm
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
    title: "Unused ring pair and shard count accessors"
  - id: http-sse
    resource: repo:src/rs/vertebra-http/src/sse.rs::SseEvent
    title: "Unused public encoder wrapper"
  - id: http-dispatch-tests
    resource: repo:src/rs/vertebra-http/src/dispatcher/tests.rs
    title: "Anchor line that names ShmDispatcher::shard_count"
  - id: http-bench-support
    resource: repo:src/rs/vertebra-http/benches/support/mod.rs
    title: "Benchmark helper module that no target compiles"
  - id: http-cargo
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "The three [[bench]] targets"
tags: [cleanup, http]
---

# ch09:t09 — Remove Zero-Caller vertebra-http Items and the Bench Support Module

## Objective & Scope Boundary

Five `pub` items in `vertebra-http` have no caller in any crate, test, benchmark, or tool (R9.5).[^http-batcher][^http-shm][^http-sse] `dispatcher/tests.rs` names one of them in `let _ = ShmDispatcher::shard_count;`, an anchor line that asserts nothing.[^http-dispatch-tests] Deleting `ShmDispatcher::ring_pairs` also deletes its stale "for the response reader" doc comment (R9.7).

`benches/support/mod.rs` is dead: the crate's three `[[bench]]` targets are `server_throughput`, `static_serving`, and `sse_hub`, and no file declares `mod support`, so nothing compiles it.[^http-bench-support][^http-cargo] It goes too, and ch09:t20 rewrites the two knowledge sentences that cite it.

Source files edited: `batcher.rs`, `dispatcher/shm.rs`, and `sse.rs`. `dispatcher/tests.rs` is a test module and `benches/support/mod.rs` is an uncompiled file deleted whole.

This task runs before ch09:t10 and ch09:t12, which also edit `dispatcher/tests.rs`.

## Bounded Read Manifest

- `batcher.rs`: `BatchLimit`, `impl BatchLimit`, `RequestTags`, `impl RequestTags`, `method_tag`, `http_version_tag`.
- `dispatcher/shm.rs`: `ShmDispatcher::shard_count`, `ShmDispatcher::ring_pairs`, `ShmDispatcher::correlation_shard`.
- `sse.rs`: `SseEvent::encode_into`, `encode_into_with_id`, `encode`.
- `dispatcher/tests.rs`: the test that ends with `let _ = ShmDispatcher::shard_count;`.
- `Cargo.toml`: the `[[bench]]` entries.
- `benches/support/mod.rs`: its module doc, to confirm it holds only benchmark helpers.

## Contracts & Edge Cases

| Remove | Keep |
| --- | --- |
| `RequestTags` and its `impl` | `method_tag` and `http_version_tag` free functions, which other code calls. |
| `BatchLimit::batch_size` | `BatchLimit::new`, `max`, `Default`, `From<usize>`. |
| `ShmDispatcher::shard_count` | `SHM_CORRELATION_SHARDS` and `correlation_shard`. |
| The `let _ = ShmDispatcher::shard_count;` line and its comment in `dispatcher/tests.rs` | Every assertion of that test. Drop the `ShmDispatcher` import in that test only if nothing else there uses it. |
| `ShmDispatcher::ring_pairs` and its doc comment | The `workers` field. |
| `SseEvent::encode_into` | `encode_into_with_id`, which `encode` calls. |
| `benches/support/mod.rs` and the empty `benches/support/` directory | The three bench targets. |

Removal searches, run before and after the edit. Expected hits are from the plan commit:

| Symbol | Pattern | Hits before the edit | Hits after the edit |
| --- | --- | --- | --- |
| `RequestTags` | chapter spec pattern with `-e RequestTags` | `batcher.rs`: the struct and its `impl`. | None. |
| `batch_size` | `grep -rn '\.batch_size()\|fn batch_size' src/rs tools` | `batcher.rs`: `BatchLimit::batch_size`. Python and other `batch_size` names are unrelated. | None. |
| `ring_pairs` | `grep -rn '\.ring_pairs()\|fn ring_pairs' src/rs tools` | `dispatcher/shm.rs`: the definition. Locals and parameters named `ring_pairs` are unrelated. | None. |
| `shard_count` | `grep -rnw --exclude-dir=target shard_count src/rs/vertebra-http` | `dispatcher/shm.rs` definition; `dispatcher/tests.rs` anchor line; `benches/support/mod.rs` (its own method); the `shard_count` parameter and its two uses in `batcher.rs`; the `shard_count` local and its use in `main.rs`. | Only the `batcher.rs` parameter lines and the `main.rs` local lines. |
| `encode_into` | `grep -rn '\.encode_into(\|fn encode_into\b' src/rs/vertebra-http` | `sse.rs`: the `SseEvent` definition. | None. |
| Bench helpers | `grep -rn --exclude-dir=target 'AdaptiveWorkerConfig\|DirectWorkerPool\|run_adaptive_worker\|benches/support' src/rs tools docs .agents/bundles/knowledge .agents/bundles/product` | `benches/support/mod.rs` itself; `knowledge/domains/http/server-and-dispatch.md` and `knowledge/architecture/http/protocol-and-offload-modules.md`, rewritten in ch09:t20. | Only the two knowledge lines. |

`shard_count` methods in `vertebra-resp`, `vertebra-valkey`, and Python modules are outside `vertebra-http` and unrelated. If any other hit appears, keep that item and record the hit in the commit body.

## Test Matrix

No assertion changes. Existing `batcher`, `dispatcher::shm`, `dispatcher::tests`, and `sse` tests pass, and Clippy's `--all-targets` run compiles all three benchmark targets.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,compression -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- batcher:: dispatcher:: sse::
)
```

No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- Each removal search returns exactly the "after" hits in the table.
- `src/rs/vertebra-http/benches/support/` no longer exists.

[^http-batcher]: repo:src/rs/vertebra-http/src/batcher.rs::RequestTags
[^http-shm]: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
[^http-sse]: repo:src/rs/vertebra-http/src/sse.rs::SseEvent
[^http-dispatch-tests]: repo:src/rs/vertebra-http/src/dispatcher/tests.rs
[^http-bench-support]: repo:src/rs/vertebra-http/benches/support/mod.rs
[^http-cargo]: repo:src/rs/vertebra-http/Cargo.toml
