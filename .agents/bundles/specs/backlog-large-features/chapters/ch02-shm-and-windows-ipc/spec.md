---
type: Spec
flow_id: backlog-large-features
parent_flow: backlog-large-features
chapter_id: ch02-shm-and-windows-ipc
title: "Windows SHM Transport and TTL-Aware SHM Cache Eviction"
description: "Implement Windows named shared memory, Named Pipe broker attach, SharedQueue, and SHM worker transport (#418), plus TTL-first and CLOCK-aware SharedCache arena eviction (#419)."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch02-shm-and-windows-ipc
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: f2ff9008b
created_at: "2026-12-16T01:10:36Z"
tags:
  - shm
  - windows
  - ipc
  - cache
  - broker
  - queues
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Stacked PR Suite Root Specification"
  - id: core-shm
    resource: "repo:src/rs/vertebra-core/src/shm.rs::ShmRegion"
    title: "Cross-platform shared-memory region mapping and ownership header"
  - id: core-attach
    resource: "repo:src/rs/vertebra-core/src/broker_attach.rs::BrokerAttachServer"
    title: "Authenticated broker attachment server and client handshake"
  - id: core-notify
    resource: "repo:src/rs/vertebra-core/src/notify.rs::Notifier"
    title: "Cross-platform async notification primitive"
  - id: core-cache-mod
    resource: "repo:src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache"
    title: "SharedCache layout binding and overflow arena allocator"
  - id: core-cache-ops
    resource: "repo:src/rs/vertebra-core/src/broker/cache/ops.rs::SharedCache::set"
    title: "SharedCache lookup, insertion, and invalidation operations"
  - id: ring-pair
    resource: "repo:src/rs/vertebra-core/src/transport/ring_pair.rs::RingPair"
    title: "Bidirectional SHM worker ring pair and inherited handle descriptors"
  - id: http-factory
    resource: "repo:src/rs/vertebra-http/src/workers/factory.rs::RingFactory"
    title: "Multi-process SHM ring factory and worker lifecycle supervision"
  - id: pyo3-queue
    resource: "repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue"
    title: "PyO3 SharedQueue SHM ring and record store"
  - id: pyo3-broker
    resource: "repo:src/rs/vertebra-py/src/broker.rs::LeaseBroker"
    title: "PyO3 LeaseBroker, StatementCache, SharedCache, and attach bindings"
  - id: py-registry
    resource: "repo:src/py/vertebra/db/registry.py::DatabaseRegistry"
    title: "Process-wide default shared-memory broker resolution"
  - id: py-queues-base
    resource: "repo:src/py/vertebra/framework/queues/base.py::QueueBackendSettings"
    title: "Queue backend default kind and settings contract"
  - id: py-launch
    resource: "repo:src/py/vertebra/cli/launch.py::ServerLaunchEnv"
    title: "CLI server launch topology and environment resolution"
---

# Chapter 02: Windows SHM Transport and TTL-Aware SHM Cache Eviction

<!-- truth: start -->
- Implements issues `#418` and `#419` across `vertebra-core`, `vertebra-http`, `vertebra-py`, Python runtime seams, and Windows CI in one stacked chapter PR built atop `backlog-fixes` [^root-spec].
- `SharedCache` (`#419`) replaces blind FIFO arena wraparound with extent-aware allocation in `cache/{layout,mod,ops}.rs` that reclaims expired arena entries first, selects unreferenced and soonest-expiring live victims via CLOCK, and keeps `stats().evictions` accurate [^core-cache-mod] [^core-cache-ops].
- Windows named SHM (`#418`) adds `CreateFileMappingW`, `OpenFileMappingW`, `ShmOwnerPage` readiness, `is_pid_alive`, and temp-backed overflow files in `shm.rs` while `broker_attach.rs` implements current-user-SID Named Pipe attachment with `DuplicateHandle` [^core-shm] [^core-attach].
- Cross-process Windows signaling and worker rings (`#418`) back `Notifier` with inheritable Win32 Events in `notify.rs`, enable `RingPair` handle inheritance in `ring_pair.rs`, and run `Topology::Shm` in `vertebra-http` and `init_transport(mode="shm")` [^core-notify] [^ring-pair] [^http-factory].
- `SharedQueue`, `QueueBackendSettings`, `LeaseBroker`, `StatementCache`, `SharedCache`, and `DatabaseRegistry._resolve_default_broker` run over shared memory on `win32` without `NotImplementedError` or `RuntimeError` fallbacks [^pyo3-queue] [^pyo3-broker] [^py-registry] [^py-queues-base].
- All 15 tasks maintain separate ready `files:` and `tests:` sets (`<= 3` source files, `<= 250` LOC each) and establish the `ch02 -> ch03` boundary on `src/py/tests/unit/extensions/broker/test_shm_broker.py` and SHM broker transport contracts [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Issue Mapping

This chapter delivers two large-feature issues (`#418` and `#419`) on top of the `backlog-fixes` `ch08` baseline (`queue_ring.rs` payload spill, `ShmLeaseTable` configurable partitions, `cleanup.rs` configurable segment tracking, and `SharedCache` prefix invalidation framing) [^root-spec]:

- **`#419` (`ch02:t01`–`ch02:t02`)**: Replace blind FIFO overwrite in `SharedCache` overflow arena storage (`> 856` bytes up to `max_value_bytes`) with TTL-first reclamation and CLOCK + soonest-expiry victim selection across Rust and Python cache suites [^core-cache-mod] [^core-cache-ops].
- **`#418` (`ch02:t03`–`ch02:t15`)**: Enable full Windows shared-memory IPC across `vertebra-core`, `vertebra-http`, `vertebra-py`, and Python. This covers `ShmRegion` named and overflow mappings, Named Pipe `BrokerAttachServer`/`BrokerAttachClient`, inheritable Win32 Event `Notifier`, `RingPair` handle inheritance, `Topology::Shm` multi-worker `vtb run`, `SharedQueue`, `LeaseBroker`, `StatementCache`, `SharedCache`, `DatabaseRegistry`, and Windows CI verification [^core-shm] [^core-attach] [^core-notify] [^ring-pair] [^http-factory] [^pyo3-queue] [^pyo3-broker] [^py-registry] [^py-queues-base] [^py-launch].

### 1.2 Coordination & File Ownership

- Tasks touching `src/rs/vertebra-core/src/broker/cache/mod.rs` (`ch02:t01` -> `ch02:t06`) are sequenced strictly via `depends_on` so `#419` arena allocation lands before `#418` Windows `SharedCache` attach enablement.
- Every task in `ch02` owns `<= 3` source files, and no two ready tasks share any entry in `files:` or `tests:`.
- `ch03-broker-and-change-streams` depends on `ch02-shm-and-windows-ipc` so `src/py/tests/unit/extensions/broker/test_shm_broker.py` (touched by `ch02:t13` and `ch03:t17`) and SHM broker transport contracts remain single-writer across stacked PRs [^root-spec].

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C2.R1`..`C2.R7`)

- **`C2.R1` (`#419` -> `ch02:t01`–`ch02:t02`)**: `SharedCache` overflow arena allocation (`> 856` bytes) must reclaim expired arena entries first (updating `expirations` without incrementing `evictions`) and reuse free extents before evicting live entries. When eviction is necessary, select unreferenced (`CLOCK_REF_BIT == 0`) and closest-to-expiry (`expiry_ns > 0` ascending, then immortal oldest) live entries while keeping `evictions`, `slot.seq`, and `XxHash3_64` checks accurate [^core-cache-mod] [^core-cache-ops].
- **`C2.R2` (`#418` -> `ch02:t03`)**: `ShmRegion` (`src/rs/vertebra-core/src/shm.rs`) and `cleanup.rs` must support Windows named segments (`Local\...` via `CreateFileMappingW`/`OpenFileMappingW` + `ShmOwnerPage` readiness), real `is_pid_alive`, `unlink_now` (handle close keeping mapped view readable), `backing_len`, and `%TEMP%\vtb-*` file-backed overflow mappings with `FILE_SHARE_DELETE` [^core-shm].
- **`C2.R3` (`#418` -> `ch02:t04`)**: `BrokerAttachServer` and `BrokerAttachClient` (`src/rs/vertebra-core/src/broker_attach.rs`) must authenticate and transfer SHM handles on Windows over current-user-SID DACL Named Pipes (`\\.\pipe\vtb-attach-*`) using `GetNamedPipeClientProcessId` and `DuplicateHandle`, while `Notifier` (`notify.rs`) uses inheritable Win32 Event handles (`CreateEventW`/`SetEvent`/`ResetEvent`/`WaitForSingleObject`) and `process::make_inheritable` sets `HANDLE_FLAG_INHERIT` [^core-attach] [^core-notify].
- **`C2.R4` (`#418` -> `ch02:t05`–`ch02:t07`)**: Named `ShmLeaseTable`, `ShmStatementCache`, `SharedCache`, `SharedGrantTable`, `Snapshot` overflow envelopes, and `RingPair` (`RingPairFds`, `from_env`, `from_inherited`, `to_env_vars`) must operate on Windows without `#[cfg(unix)]` blocks [^ring-pair].
- **`C2.R5` (`#418` -> `ch02:t08`–`ch02:t09`)**: `RingFactory`, `Supervisor`, `ServerConfig::from_env`, and `vertebra-http/src/main.rs` must select and supervise `Topology::Shm` multi-process Python workers on Windows (keeping `SO_REUSEPORT` `EmbeddedSupervisor` POSIX-only) [^http-factory].
- **`C2.R6` (`#418` -> `ch02:t10`–`ch02:t12`)**: PyO3 `SharedQueue` (persisting across handle drops via `%TEMP%\vtbq_<digest>.shm` on Windows), `BrokerAttachServer`, `BrokerAttachClient` (adding `close_handle`), `LeaseBroker`, `StatementCache`, `SharedCache`, `init_transport(mode="shm")`, `discovery_publish`/`discovery_withdraw`, and `sse_drain_detached` must run on Windows without raising `NotImplementedError` or `RuntimeError` [^pyo3-queue] [^pyo3-broker].
- **`C2.R7` (`#418` -> `ch02:t13`–`ch02:t15`)**: Python `DatabaseRegistry._resolve_default_broker`, `SyncBrokerTransport._attach_unix_socket`, `QueueBackendSettings` (`"shm"` default on `win32`), `ServerLaunchEnv.to_environ` (`"shm"` topology on `win32` with `workers > 1`), cross-platform test support, and a `windows-latest` CI job in `.github/workflows/ci-full.yml` must verify cross-process SHM `vtb run`, `SharedQueue`, and `LeaseBroker` behavior [^py-registry] [^py-queues-base] [^py-launch].

### Non-Goals

- Do not add Windows `SO_REUSEPORT` multi-process `EmbeddedSupervisor` (`Topology::Shm` is the Windows multi-worker architecture).
- Do not modify `.agents/bundles/knowledge/**` limitation chapters directly (`ch07-live-cloud-and-db-tests` owns final OKF knowledge updates); record Windows CI runtime caveats in task notes for `ch07` handoff.
- Do not re-plan `backlog-fixes` `ch08` tasks (`spill_dir`, `max_partitions`, `max_tracked_segments`, `invalidate_prefix` sentinel, or `pubsub_publish` overflow framing).

### Failure Modes

- **Windows kernel object evaporation on handle close**: Pagefile-backed `Local\...` mappings vanish as soon as the last `HANDLE` closes, breaking drop-then-reopen `SharedQueue` workflows and one-shot overflow regions. Use `%TEMP%` file-backed mappings with `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE` for `SharedQueue` and `create_overflow_region`, and `CloseHandle`-based `unlink_now` for `ShmRegion` named segments.
- **CRT `os.close` on Win32 `HANDLE`**: Passing a Win32 section `HANDLE` from `BrokerAttachClient.attach` into `os.close()` fails with `EBADF` on `win32`. Provide `BrokerAttachClient.close_handle(handle)` backed by `CloseHandle` on Windows and `libc::close` on Unix.
- **Lapped arena readers during TTL-aware eviction (`#419`)**: Replacing FIFO `cursor - ticket < arena_size` with non-FIFO free-extent reuse could allow stale reads if `ticket` collided across reuses. Pack `(alloc_seq << 32) | byte_off` into `ticket` (`arena_size <= 256 MiB < 2^32`), tombstone evicted slots under seqlock before overwriting arena words, and verify `alloc_seq`, `slot.seq`, and `XxHash3_64` digest on `get`.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Windows `BrokerAttach` & Handle Passing (`#418`) | Named Pipes (`\\.\pipe\vtb-attach-*`) with current-user-SID DACL, `GetNamedPipeClientProcessId`, and server `DuplicateHandle` inside `broker_attach.rs` [^core-attach] | (B) Localhost TCP loopback socket passing named SHM strings; (C) Separate Windows-only `WindowsAttachServer` class in Python | **Depth:** high (reuses `VTBA` protocol and `BrokerAttachServer`/`BrokerAttachClient` signatures); **Locality:** isolated to `broker_attach.rs` and 1 `close_handle` call in `transport.py`; **Adapters:** `0` new Python or protocol adapters, avoiding port collisions/cleartext name leaks of (B) and caller splits of (C). |
| Windows Cross-Process `Notifier` (`#418`) | Inheritable Win32 manual-reset Event `HANDLE` (`CreateEventW`) wrapped directly in `src/rs/vertebra-core/src/notify.rs::Notifier` [^core-notify] | (B) Keep `AtomicU32` inside a separate SHM page; (C) Windows Named Pipe per notifier | **Depth:** high (`Notifier` keeps identical `notify`/`clear`/`wait` API and handle inheritance alongside `eventfd`/pipes); **Locality:** confined to `notify.rs`, `process.rs`, and `ring_pair.rs`; **Adapters:** `0` extra SHM regions or pipe threads. |
| TTL-Aware `SharedCache` Arena Eviction (`#419`) | Free-extent scan over `slots[0..capacity]` under `arena_lock` in `ShmCacheHeader::_pad2`, reclaiming expired slots first and evicting CLOCK/soonest-TTL victims [^core-cache-mod] [^core-cache-ops] | (B) Maintain a separate min-heap + doubly-linked free list inside a v3 SHM layout; (C) Keep FIFO ring and copy live entries forward on wrap | **Depth:** high (`ShmCacheHeader` stays 128B ABI-compatible with zero extra data structures); **Locality:** isolated to `broker/cache/{layout,mod,ops}.rs`; **Adapters:** `0` ABI breaks, avoiding pointer corruption bugs of (B) and double-copy write amplification of (C). |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 chapter doc handoff planned]`

| Target | Planned Update | Owning Task |
| --- | --- | --- |
| `ch07-live-cloud-and-db-tests` handoff notes | Record Windows SHM/Named-Pipe/SharedQueue/TTL-eviction resolution and note any `windows-latest` runtime verification deferred to GitHub Actions CI for `ch07` updates to `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md` and `gotchas/shm-and-cross-platform-ipc.md` | `ch02:t02`, `ch02:t15` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Target Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C2.R1` TTL-aware arena eviction | `#419` | `ch02:t01` | `broker/cache/{layout,mod,ops,tests}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::cache` |
| `C2.R1` Python TTL arena eviction tests | `#419` | `ch02:t02` | `tests/unit/cache/test_cache.py` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py -q --tb=short` |
| `C2.R2` Windows named SHM & overflow | `#418` | `ch02:t03` | `src/rs/Cargo.toml`, `shm.rs`, `cleanup.rs`, `tests/it/shm.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core shm && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R3` Windows Named Pipe attach & Event Notifier | `#418` | `ch02:t04` | `broker_attach.rs`, `notify.rs`, `process.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker_attach notify process && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R4` Windows named lease & stmt cache | `#418` | `ch02:t05` | `broker/mod.rs`, `broker/lease/{mod,tests}.rs`, `broker/statement_cache.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::lease && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R4` Windows SharedCache, grants & req overflow | `#418` | `ch02:t06` | `broker/cache/mod.rs`, `realtime.rs`, `transport/snapshot.rs`, `tests/it/broker.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R4` Windows RingPair handle inheritance | `#418` | `ch02:t07` | `channel/{mpmc,spsc}.rs`, `transport/{ring_pair,tests}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core transport && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R5` Windows RingFactory & Supervisor | `#418` | `ch02:t08` | `vertebra-http/src/workers/{factory,supervisor}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http workers && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R5` Windows Topology::Shm config & main | `#418` | `ch02:t09` | `vertebra-http/src/{config/mod,config/tests,main}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http config && cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features` |
| `C2.R6` PyO3 SharedQueue on Windows | `#418` | `ch02:t10` | `vertebra-py/src/queue_ring.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py queue_ring` |
| `C2.R6` PyO3 LeaseBroker, cache & attach on Windows | `#418` | `ch02:t11` | `vertebra-py/src/broker.rs`, `_vertebra.pyi`, `shm_test_support.py`, `test_lease_broker.py` | `make dev-ext EXT=core && uv run --no-sync mypy.stubtest vertebra._vertebra && uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py -q --tb=short` |
| `C2.R6` PyO3 init_transport, discovery & sse | `#418` | `ch02:t12` | `vertebra-py/src/{transport/mod,discovery,sse}.rs`, `test_pubsub_bridge.py` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/server/test_pubsub_bridge.py -q --tb=short` |
| `C2.R7` Python broker attach & registry on win32 | `#418` | `ch02:t13` | `extensions/broker/transport.py`, `db/registry.py`, `test_registry.py`, `test_shm_broker.py` | `uv run --no-sync pytest src/py/tests/unit/db/test_registry.py src/py/tests/unit/extensions/broker/test_shm_broker.py -q --tb=short` |
| `C2.R7` QueueBackendSettings & launch SHM defaults | `#418` | `ch02:t14` | `queues/base.py`, `cli/launch.py`, `test_queue_backends_and_channels.py`, `test_cli_commands.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/cli/test_cli_commands.py -q --tb=short` |
| `C2.R7` Windows CI & multi-worker vtb run test | `#418` | `ch02:t15` | `.github/workflows/ci-full.yml`, `tests/integration/server/{conftest,test_vertebra_server}.py` | `uv run --no-sync pytest src/py/tests/integration/server/test_vertebra_server.py -k shm -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [cdb3f5b] `ch02:t01` — Implement TTL-first and CLOCK-aware arena eviction in `SharedCache` (`#419`)
- [x] [cdb3f5b] `ch02:t02` — Add Python `SharedCache` and `SyncCacheStore`/`AsyncCacheStore` tests for TTL-aware large-value eviction (`#419`)
- [x] [cdb3f5b] `ch02:t03` — Implement Windows named SHM mappings, `ShmOwnerPage`, temp-backed overflow, and `is_pid_alive` (`#418`)
- [x] [cdb3f5b] `ch02:t04` — Implement Windows Named Pipe `BrokerAttach` and inheritable Win32 Event `Notifier` (`#418`)
- [x] [cdb3f5b] `ch02:t05` — Enable named `ShmLeaseTable` and `ShmStatementCache` on Windows (`#418`)
- [x] [cdb3f5b] `ch02:t06` — Enable named `SharedCache`, `SharedGrantTable`, and SHM request overflow on Windows (`#418`)
- [x] [cdb3f5b] `ch02:t07` — Enable Windows `RingPair` handle inheritance and overflow responses (`#418`)
- [x] [cdb3f5b] `ch02:t08` — Enable Windows `RingFactory` worker spawning, respawn, and shutdown in `vertebra-http` (`#418`)
- [x] [cdb3f5b] `ch02:t09` — Enable `Topology::Shm` and multi-worker SHM orchestration on Windows in `vertebra-http` (`#418`)
- [x] [cdb3f5b] `ch02:t10` — Enable PyO3 `SharedQueue` on Windows using persistent temp-backed mappings (`#418`)
- [x] [cdb3f5b] `ch02:t11` — Enable PyO3 `BrokerAttach`, `LeaseBroker`, `StatementCache`, and `SharedCache` on Windows (`#418`)
- [x] [cdb3f5b] `ch02:t12` — Enable PyO3 `init_transport(mode="shm")`, SHM `discovery`, and SHM `sse_drain_detached` on Windows (`#418`)
- [x] [cdb3f5b] `ch02:t13` — Wire Windows SHM broker attachment and `DatabaseRegistry` sharing in Python (`#418`)
- [x] [cdb3f5b] `ch02:t14` — Default `QueueBackendSettings` and multi-worker `vtb run` topology to `"shm"` on Windows (`#418`)
- [x] [cdb3f5b] `ch02:t15` — Add Windows CI cross-process SHM job and multi-worker `vtb run` integration test (`#418`)

### Chapter Verification Checkpoint

After `ch02:t15` lands, run `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core -p vertebra-http -p vertebra-py --all-targets -- -D warnings)`, run `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features` and `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --target x86_64-pc-windows-msvc --no-default-features`, run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http`, rebuild `_vertebra` via `make dev-ext EXT=core`, run `uv run --no-sync mypy.stubtest vertebra._vertebra`, run Ruff and Mypy on touched Python files, and run targeted pytest suites across `cache/`, `extensions/broker/`, `db/test_registry.py`, `framework/test_queue_backends_and_channels.py`, `cli/test_cli_commands.py`, `server/test_pubsub_bridge.py`, and `integration/server/test_vertebra_server.py`.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch02-shm-and-windows-ipc` is complete across all 15 tasks covering `#418` and `#419`, with TTL-first and CLOCK-aware `SharedCache` arena eviction, Windows named shared-memory mappings, Named Pipe broker attachment, cross-process `SharedQueue`, and `Topology::Shm` multi-worker orchestration verified locally on Linux plus `x86_64-pc-windows-msvc` library cross-check on `vertebra-core`. Runtime execution of Windows-only branches awaits `windows-latest` CI in `.github/workflows/ci-full.yml`.
