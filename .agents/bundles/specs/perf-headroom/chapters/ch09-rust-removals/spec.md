---
type: Spec
parent_flow: perf-headroom
chapter_id: ch09-rust-removals
title: Rust Removals
description: Delete the unused slab batch writer and the startup memory it reserves, uncalled vertebra-core methods, unreferenced _vertebra functions, test-only vertebra-http twins, and unused build entries, then correct the code comments, knowledge text, and review checklist that name them.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch06-http-ingress, ch07-bridge-submit-path]
planning_quality: standard
planning_degraded_reason: null
replan_trigger: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Removals table and startup reservation estimate"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "In-process batch bridge and its unused slab writer"
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
    title: "Snapshot backings, slab types, and buffer pool"
  - id: http-main
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Server startup and the three BatchBridge::init calls"
  - id: http-compression
    resource: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
    title: "Offload compression and the unused second implementation"
  - id: http-routing
    resource: repo:src/rs/vertebra-http/src/routing.rs::Router
    title: "Router resolve_method and its test-only twins"
  - id: http-correlation
    resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
    title: "Correlation slab and its test-only completion helpers"
  - id: http-shm-reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
    title: "Response reader registry and its spawn wrappers"
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer
    title: "Buffered ingress handler used by HTTP/3"
  - id: py-lib
    resource: repo:src/rs/vertebra-py/src/lib.rs
    title: "_vertebra function registrations"
  - id: py-stub
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "_vertebra type stub"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::init_transport
    title: "Worker-side bridge init and its sizing arguments"
  - id: ffi-test
    resource: repo:src/py/tests/unit/ffi/test_ffi.py
    title: "Python tests of native transport functions"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace profiles"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment and rebuild commands"
tags: [cleanup, dead-code, rust, ipc, http, pyo3]
---

# Rust Removals

<!-- truth: start -->
- `BatchBridge` holds no arena, slab, write lock, buffer pool, or codec; requests reach it only through `submit_inprocess_batch`.
- `BatchBridge::init(max_workers)` replaces the four-argument form at every call site and reserves no request slabs at startup.
- `init_transport` keeps its `slot_size`, `slots`, and `batch_size` arguments, and `worker.py` keeps reading `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, and `VERTEBRA_BATCH_SIZE`; the values size nothing.
- `DataSlab`, `TransportArena`, `BufferPool`, `BatchSnapshot::new_pooled`, `WriteRequest`, and `BatchWriter` no longer exist.
- The slab snapshot backing stays, so shared-memory batches still decode, compressed or not.
- A snapshot test decodes LZ4 and zstd slabs through `new_with_flags`, `deserialize_from`, and `from_mpmc_slot`.
- The `compression` feature keeps its name and meaning on `vertebra-core` and `vertebra-http`.
- `Transport::notify_request`, `BatchSnapshot::from_spsc_slot`, `BatchSnapshot::body_bytes_owned`, and `BatchBridge::submit_responses_async` are removed.
- `BatchBridge::try_recv_responses` stays, because kept `vertebra-http` integration tests drain the fallback channel with it.
- Seven `_vertebra` functions are removed with their stub entries; `_synthetic_webtransport_pair` stays as a test hook.
- `vertebra-http` has one compression implementation, one route lookup, and no test-only twins of correlation, reader, or buffered-ingress paths.
- The uncompiled `vertebra-http/benches/support/mod.rs` is deleted.
- Each twin's tests run against the production function with the same assertions before the twin is deleted.
- `tokio-test` and `[profile.ci]` are gone; no make target, CI job, or tool used them.
- Every build and test runs in the ch01 release environment; no task builds into the shared `.venv`.
- Code comments, knowledge chapters, and review check RT-11 name only items that exist.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The research note counts about 200 lines and a startup reservation behind a batch writer that no production path calls.[^headroom] Embedded ingress submits zero-copy `InProcessRequest` batches, and nothing else in the workspace writes into the bridge's slab.[^core-bridge]

Each of the three startup calls passes 256 nodes, 1 MiB slabs, depth 16, and the thread count.[^http-main] `init` then builds one live slab and arena plus a pool of `16 + T` more pairs, where `T` is `config.thread_count`.[^core-transport] The reservation is `(17 + T) x (1 MiB + 256 x 56 B)`, or `(17 + T) x 1,062,912` bytes. The slabs come from `vec![0u8; n]` and the server allocates through mimalloc, which reserves address space in large blocks. `VmSize` therefore reflects reservations, and ch09:t03 reports `VmRSS` and `RssAnon` as its result.

`vertebra-http` keeps a second compression implementation beside `CompressionOffloadConfig::compress_if_eligible`.[^http-compression] It also keeps wrappers that only tests call: `Router::lookup`, three `InFlightRequests` helpers, four reader spawn functions, and `handle_buffered`.[^http-routing][^http-correlation][^http-shm-reader][^http-response]

The `_vertebra` module registers functions that no Python code, tool, document, or other extension looks up.[^py-lib][^py-stub] The workspace manifest declares a `[profile.ci]` that nothing selects.[^workspace-cargo]

### Verified leads

| Lead | Result at the plan commit |
| --- | --- |
| Slab writer in `BatchBridge` | Confirmed. Callers exist only in `bridge.rs` tests. |
| `compression` feature exists only for the writer | Partly wrong. The core feature also gates decoding of `flags::COMPRESSED` batches, which the shared-memory format carries. |
| `_vertebra` functions unreferenced | Seven confirmed. `synthetic_webtransport_pair` is registered as `_synthetic_webtransport_pair`, stubbed, and used by `test_webtransport.py` through `vars(_native)`. |
| `try_recv_responses` is test-only | Confirmed, but `tests/it/server.rs` and `tests/it/dispatcher.rs` in `vertebra-http` use it to drain stale responses. It stays. |
| `spawn_response_readers*` used by tests | `spawn_response_readers` has seven test callers. `spawn_response_readers_with_ready` has one: `shm_reader_and_sweeper_exit_on_cancellation` in `tests/it/dispatcher.rs`, which ch06 keeps passing. |
| Zero-caller `vertebra-http` items | Confirmed for `RequestTags`, `BatchLimit::batch_size`, `Router::lookup_method`, `ShmDispatcher::ring_pairs`, `ShmDispatcher::shard_count`, and `SseEvent::encode_into`. `dispatcher/tests.rs` names `ShmDispatcher::shard_count` in an anchor line that asserts nothing. |
| `vertebra-http/benches/support/mod.rs` | Dead. No `[[bench]]` target and no `mod support` declaration compiles it. |
| `tokio-test` and `[profile.ci]` unused | Confirmed across `src/rs`, `Makefile`, `.github`, and `tools`. |
| `init_transport` sizing arguments | They feed only the removed slab in `mode="inprocess"` and nothing in `mode="shm"`. No page under `docs/` names the three `VERTEBRA_*` sizing variables. |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

| ID | Requirement | Decision |
| --- | --- | --- |
| R9.1 | The slab-backed batch writer, its buffer pool, arena, and codec passthrough are removed, and server startup no longer preallocates their slabs. | `init` shrinks to `init(max_workers)`, because `channel_depth` fed only the pool size. Four bridge tasks and two transport tasks keep each step small and compiling. |
| R9.2 | The `compression` cargo feature name still builds on every crate that accepts it today, and `vertebra-core` still decodes compressed shared-memory batches. | Both feature lines stay as they are. A snapshot test covers decoding before the bridge's compression path goes. |
| R9.8 | `init_transport` sizing arguments and the `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, and `VERTEBRA_BATCH_SIZE` variables stay accepted and have no effect. | Signature, defaults, and `worker.py` stay. A Python test calls `init_transport` with all four keywords. |
| R9.3 | Uncalled `vertebra-core` methods are removed. | Remove the four listed in the truth block, plus items that become unreachable with them. |
| R9.4 | Native functions in `_vertebra` that nothing references are removed with their stub entries; test hooks stay. | Remove seven; keep `_synthetic_webtransport_pair`. `ResponseSubmitter::submit_batch_raw_inner` goes with `submit_results`, its only caller. |
| R9.5 | In `vertebra-http`, the second compression implementation, zero-caller items, and test-only twins of production paths are removed after their tests move to the production functions. | Port first, delete second, in the same task. The uncompiled `benches/support/mod.rs` goes with the zero-caller items. |
| R9.6 | The unused `tokio-test` dev-dependency and `[profile.ci]` are removed. | Remove both and refresh `Cargo.lock`. |
| R9.7 | Comments and knowledge text that describe removed or renamed paths are corrected. | Code comments change in the task that removes the code; knowledge and review-checklist text change in two closing tasks. |

### `BatchBridge` contract after R9.1

```rust
impl BatchBridge {
    pub fn init(max_workers: usize) -> Result<(), &'static str>;
}
```

- `max_workers` seeds `consumer_count` exactly as today (`max_workers.max(1)`).
- The second call still returns `Err("bridge already initialized")`.
- `submit_inprocess_batch`, polling, sinks, and the Dekker notifier are unchanged.
- Between ch09:t03 and ch09:t04, `init` keeps its four parameters and ignores the first three, so each task compiles alone.

### `init_transport` contract after R9.8

`init_transport` keeps `#[pyo3(signature = (mode="inprocess", slot_size=4096, slots=64, batch_size=64))]` and its parameter names, because PyO3 takes the Python keyword names from them.[^py-transport] Its in-process arm calls `BatchBridge::init(1)` and maps `"bridge already initialized"` to `Ok(())` as today. Its doc states that `slot_size`, `slots`, and `batch_size` are accepted for compatibility and size nothing.

`worker.py` keeps reading the three `VERTEBRA_*` sizing variables and passing them by keyword; no Python source changes. `test_init_transport_accepts_sizing_keywords` in `src/py/tests/unit/ffi/test_ffi.py` calls `init_transport(mode="inprocess", slot_size=1, slots=1, batch_size=1)` and then a large set of sizes, and checks the bridge still answers `prepare_request_sleep`.[^ffi-test] The existing Rust test passes the sizes by position, and `test_worker.py` replaces the function with a stub, so neither covers the keywords.

### `compression` feature after R9.2

| Crate | Declaration | What it enables after this chapter |
| --- | --- | --- |
| `vertebra-core` | `compression = ["dep:lz4_flex", "dep:zstd"]`, in `default` | `protocol::codec::{compress, decompress}`, decoding of `flags::COMPRESSED` slabs in `BatchSnapshot`, and the `codec` bench. `BatchBridge` no longer reads it. |
| `vertebra-http` | `compression = ["vertebra-core/compression"]` | The same core feature. The crate already depends on `vertebra-core` with default features, so the flag adds nothing to the build; it stays because make targets, CI, release workflows, `build_server_binary.py`, and `rust_pgo.py` pass it. |

No other crate declares `compression`. Workspace commands that pass `--features compression` apply it to these two crates.

### Command environment

Every Verification block and the chapter check run from the worktree root and start with `source .tmp/bench-env.sh`, the ch01 Release Benchmark Environment.[^bench-env] Python commands go through `uv run --no-sync`, which that file points at the isolated environment.

Rebuilds use only ch01's release commands. This chapter changes no companion extension, so it needs two:

| Artifact | Command |
| --- | --- |
| `_vertebra` (root `[tool.maturin]`, no `-m`) | `uv run --no-sync maturin develop --uv -r` |
| Server binary | `(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)` |

A block that rebuilds ends with `sha256sum -c .tmp/bench/shared-venv-pth.sha256`.

`vertebra-http` enables its `python` feature by default, so its test and bench binaries link the interpreter, as do `vertebra-py` tests. Those commands run in one subshell per block that exports the embedded-interpreter variables once, as ch01 defines. The subshell keeps `PYTHONHOME` away from later `uv run` commands:

```bash
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo test ...
)
```

`cargo check`, `cargo clippy`, and `vertebra-core` tests without the `pyo3` feature run outside it.

### Removal search

Every removal task runs this search per symbol before deleting it and again after:

```bash
grep -rnw --exclude-dir=target --exclude-dir=node_modules -e '<symbol>' \
  src/rs src/py tools docs .agents/bundles/knowledge .agents/bundles/product
```

A removal goes ahead when every hit is one of: the definition, the item's own tests, a call site the task ports, a hit the worksheet lists as unrelated, or a knowledge line that a closing task rewrites. Hits under `docs/changelog/` and in any `log.md` are release history and do not block. For a `_vertebra` function, the same search also runs on the registered Python name as a quoted string.

### Kept on purpose

| Item | Reason |
| --- | --- |
| `BatchBridge::try_recv_responses` | Kept `vertebra-http` integration tests drain the fallback channel with it; no non-blocking production receive exists. |
| `_synthetic_webtransport_pair` | Test hook used by `src/py/tests/unit/server/test_webtransport.py`. |
| `call_vectorcall`, `max_stream_frame_payload`, `_set_stream_sink`, `_sse_capture`, `_sse_captured`, `_sse_push_detached`, `splice_prefix_tokens`, pgvector `f16` and `bit` codecs, `gcp_http2_*` | Test hooks. |
| `BatchSnapshot::new`, `new_with_flags`, and the `Slab` backing | `deserialize_from`, `ring_pair.rs`, `vertebra-py`, and benches build slab snapshots. |
| `vertebra_db::postgres::strip_pg_jsonb_header`, `vertebra_db::dialer::decode_alloydb_metadata_response` | `vertebra-postgres` and the AlloyDB dialer call them; only the Python wrappers go. |
| `vertebra_core::id::uuid4_str` | `vertebra-bigquery` calls it. |
| `ResponseCodec`, `negotiate_response_codec_for` | `compress_if_eligible` uses them. |
| `ShmDispatcher::sweep_expired`, `BridgeCorrelation::sweep_expired`, `handle_buffered_with_peer` | Production paths. |
| `ResponseReaderRegistry::spawn_all_with_ready` | Production entry that `spawn_all` calls; the ported cancellation test calls it directly. |
| `init_transport` sizing arguments and the three `VERTEBRA_*` sizing variables | R9.8. |

### Architecture

No component gains a responsibility. Removal order inside `vertebra-core` is bridge first, slab types second, uncalled methods third, because each step removes the last user of the next. Inside the bridge, coverage moves first: the compressed-snapshot test lands with the compression path's removal, and the live bridge tests move to `submit_inprocess_batch` before the writer goes.

ch06 and ch07 change these crates first. Worksheets name code by symbol, not line, and touch none of the symbols those chapters list as changed except where a port calls them unchanged (`take_expired`, `take_for_worker`, `compress_if_eligible`).

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| Client-identity and forwarded-certificate parsing in `tls.rs` (`normalize_trusted_proxy_headers`, `parse_xfcc_fields`, the DER parsers, `TlsAcceptor::peer_identity`) | Knowledge chapters list client identity as a capability; wiring or removing it is a product decision. |
| WebSocket mount configuration (`WsMount`, `with_ws_*`, `ws_mounts`) | Knowledge chapters list it as a capability; same reason. |
| Non-`python` `cfg` branches in `main.rs` | A manual check builds them. This chapter only updates the `init` call inside them. |
| Pointing the router benchmark at `resolve_method`, and wiring `static_serving` into make targets | Owned by ch01. |
| The `server_throughput.rs` header bullets | ch01 rewrites them; ch09:t04 only drops ", no arena" from one inline comment. |
| `Request.cached_headers` | Owned by ch07 (R7.7). |
| Release profile values in `[profile.release]` and PERF-09 | Owned by ch11. |
| Other uncalled code outside the listed leads | Not verified here; a later spec can take it. |
| `docs/changelog/` text and `log.md` entries | History. |

### Failure Modes / Invariants

- A `_vertebra` function removed while Python still looks it up by name fails at call time, not import time. The removal search covers quoted names, and stubtest on `vertebra._vertebra` must pass.
- Compressed shared-memory batches must still decode. ch09:t01 adds the snapshot test before the bridge's compression path goes.
- `BatchBridge::init` called twice still fails the second time with the same message, and `init_transport` still treats that as success.
- A deleted private helper must not leave a dead neighbour: `ShmSlotHolder::Spsc`, `format_uuid_hex`, `FileRangeError`, `TransportError::{ArenaFull, SlabFull}`, the test helper `wr`, and newly unused imports go in the same task. Clippy runs with `-D warnings`.
- A ported test keeps every assertion of the test it replaces, except assertions about behaviour that only the removed item had; each worksheet names those.
- No command builds into or tests against the shared `.venv`; every rebuild block ends with the shared-environment checksum check.

## 3. Documentation & OKF Knowledge Plan

| File | Change | Task |
| --- | --- | --- |
| `knowledge/domains/ipc/transport-and-rings.md` | Drop `DataSlab`, `TransportArena`, `BufferPool`, `BatchWriter`, `WriteRequest`, `ArenaFull`, `SlabFull`, `submit_results`, and the SPSC holder; the codec row says snapshots decode inbound compressed slabs | ch09:t19 |
| `knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md` | `init(max_workers)` reserves no request buffers; no pooled backing; no `DataSlab` or `SlotView` snapshot backing | ch09:t19 |
| `knowledge/patterns/python/hot-path-and-async-dispatch.md` | Snapshots pin their backing, not a `BufferPool` | ch09:t19 |
| `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` | Drop `stream_file_chunks` and `submit_results`; rebases on ch05's text | ch09:t19 |
| `knowledge/domains/index.md` | IPC entry names batch snapshots instead of transport arenas | ch09:t19 |
| `product/product-guidelines.md` | Shared-memory bullet without `TransportArena`, `DataSlab`, `BufferPool` | ch09:t19 |
| `.agents/skills/review-core/references/checklist.md` | RT-11 names snapshot slot release instead of `BufferPool` | ch09:t19 |
| `knowledge/domains/http/server-and-dispatch.md` | `resolve_method`, no `RouterError`, `handle_buffered_with_peer`, current `InFlightRequests` methods, no `spawn_response_readers`, no benchmark helper module | ch09:t20 |
| `knowledge/architecture/http/ingress-and-routing.md` | Route lookup step names `resolve_method`; buffered handler name; rebases on ch06's text | ch09:t20 |
| `knowledge/architecture/http/batching-dispatch-and-backpressure.md` | Diagram node names `Router::resolve_method` | ch09:t20 |
| `knowledge/architecture/http/protocol-and-offload-modules.md` | Buffered handler name; no benchmark helper module; rebases on ch06's text | ch09:t20 |
| `knowledge/workflow.md` | Drop the `[profile.ci]` description; rebases on ch01's text | ch09:t14 |

No page under `docs/` other than the changelog names a removed item.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R9.1 | ch09:t01, ch09:t02, ch09:t03, ch09:t04, ch09:t05, ch09:t06 |
| R9.2 | ch09:t01, ch09:t05, ch09:t06, ch09:t14 |
| R9.8 | ch09:t04 |
| R9.3 | ch09:t07, ch09:t16 |
| R9.4 | ch09:t15, ch09:t16, ch09:t17, ch09:t18 |
| R9.5 | ch09:t08, ch09:t09, ch09:t10, ch09:t11, ch09:t12, ch09:t13 |
| R9.6 | ch09:t14 |
| R9.7 | ch09:t03, ch09:t04, ch09:t06, ch09:t09, ch09:t13, ch09:t14, ch09:t19, ch09:t20 |

## 5. Implementation Plan

Three lanes run side by side and join only through the `depends_on` links below; every pair of tasks that shares a file is ordered by them. t04 shares `tests/it/{dispatcher,server,streaming_body}.rs` with t11, t12, and t13, and `vertebra-py/src/transport.rs` with t18.

- Core lane: t01, t02, t03, and t04 in order; t05 and t06 follow t03; t07 follows t04 and t06.
- HTTP lane: t08 and t09 start at once; t10 follows t09; t11 follows t04; t12 follows t04, t10, and t11; t13 follows t07.
- Python lane: t15, t16, and t17 in order; t18 follows t04 and t17.
- t14 runs at any time. t19 and t20 run last.

t04 is the chapter's one exception to the three-source-file limit. It edits four source files (`vertebra-core/src/bridge.rs`, `vertebra-http/src/main.rs`, `vertebra-http/src/dispatcher/bridge.rs`, `vertebra-py/src/transport.rs`) plus the `server_throughput` bench, five integration test files, and `test_ffi.py`, because the `BatchBridge::init` signature cannot change in parts: every caller must move in the same commit for the workspace to compile. Its estimate stays under 250 lines.

- [ ] **ch09:t01** — Test compressed batches at the snapshot; the bridge stops compressing. ([t01-compressed-batch-coverage.md](tasks/t01-compressed-batch-coverage.md))
- [ ] **ch09:t02** — Bridge tests submit in-process batches. ([t02-bridge-tests-inprocess.md](tasks/t02-bridge-tests-inprocess.md))
- [ ] **ch09:t03** — Remove the slab writer from `BatchBridge`. ([t03-bridge-slab-writer.md](tasks/t03-bridge-slab-writer.md))
- [ ] **ch09:t04** — `BatchBridge::init` takes only `max_workers`. ([t04-bridge-init-signature.md](tasks/t04-bridge-init-signature.md))
- [ ] **ch09:t05** — Remove `BufferPool`, the pooled backing, and `TransportArena`. ([t05-transport-pool-and-arena.md](tasks/t05-transport-pool-and-arena.md))
- [ ] **ch09:t06** — Remove `DataSlab`. ([t06-transport-data-slab.md](tasks/t06-transport-data-slab.md))
- [ ] **ch09:t07** — Remove uncalled `vertebra-core` methods. ([t07-core-uncalled-methods.md](tasks/t07-core-uncalled-methods.md))
- [ ] **ch09:t08** — One compression implementation in `vertebra-http`. ([t08-http-compression-twin.md](tasks/t08-http-compression-twin.md))
- [ ] **ch09:t09** — Remove zero-caller `vertebra-http` items and the bench support module. ([t09-http-zero-caller-items.md](tasks/t09-http-zero-caller-items.md))
- [ ] **ch09:t10** — Route tests use `resolve_method`; remove `lookup`. ([t10-http-router-twins.md](tasks/t10-http-router-twins.md))
- [ ] **ch09:t11** — Correlation tests use the take methods. ([t11-http-correlation-twins.md](tasks/t11-http-correlation-twins.md))
- [ ] **ch09:t12** — Reader tests use `ResponseReaderRegistry`. ([t12-http-reader-twins.md](tasks/t12-http-reader-twins.md))
- [ ] **ch09:t13** — Buffered-ingress tests use `handle_buffered_with_peer`. ([t13-http-buffered-twin.md](tasks/t13-http-buffered-twin.md))
- [ ] **ch09:t14** — Remove `tokio-test` and `[profile.ci]`. ([t14-build-manifest-cleanup.md](tasks/t14-build-manifest-cleanup.md))
- [ ] **ch09:t15** — Remove `stream_file_chunks`. ([t15-py-stream-file-chunks.md](tasks/t15-py-stream-file-chunks.md))
- [ ] **ch09:t16** — Remove the unused UUID string wrappers. ([t16-py-uuid-wrappers.md](tasks/t16-py-uuid-wrappers.md))
- [ ] **ch09:t17** — Remove the database codec wrappers. ([t17-py-db-codec-wrappers.md](tasks/t17-py-db-codec-wrappers.md))
- [ ] **ch09:t18** — Remove `submit_results`. ([t18-py-submit-results.md](tasks/t18-py-submit-results.md))
- [ ] **ch09:t19** — Correct IPC, FFI, product, and checklist text. ([t19-knowledge-ipc-and-ffi.md](tasks/t19-knowledge-ipc-and-ffi.md))
- [ ] **ch09:t20** — Correct HTTP knowledge text. ([t20-knowledge-http.md](tasks/t20-knowledge-http.md))

Chapter check (warm build, under 60 seconds):

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo fmt --all -- --check \
  && cargo clippy -q -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features compression -- -D warnings \
  && cargo test -q -p vertebra-core --lib -- bridge:: transport::)
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi
```

The startup memory measurement, stubtest, integration test binaries, Python tests, and benchmarks run inside the task that needs them, never in this check.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- The chapter starts after ch06 and ch07 land, because both change `compression.rs`, `response.rs`, `shm_reader.rs`, `correlation.rs`, and `vertebra-py/src/transport.rs` first.
- ch09:t10 also needs ch01's router benchmark change, so no benchmark calls `Router::lookup`.
- Worksheets name code by symbol, so they apply after those chapters regardless of line drift.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
[^http-main]: repo:src/rs/vertebra-http/src/main.rs
[^http-compression]: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
[^http-routing]: repo:src/rs/vertebra-http/src/routing.rs::Router
[^http-correlation]: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
[^http-shm-reader]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
[^http-response]: repo:src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer
[^py-lib]: repo:src/rs/vertebra-py/src/lib.rs
[^py-stub]: repo:src/py/vertebra/_vertebra.pyi
[^py-transport]: repo:src/rs/vertebra-py/src/transport.rs::init_transport
[^ffi-test]: repo:src/py/tests/unit/ffi/test_ffi.py
[^workspace-cargo]: repo:src/rs/Cargo.toml
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
