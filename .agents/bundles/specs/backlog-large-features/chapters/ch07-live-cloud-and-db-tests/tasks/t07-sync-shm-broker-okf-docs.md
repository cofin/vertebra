---
type: Task
id: "ch07:t07"
chapter_id: ch07-live-cloud-and-db-tests
title: "Sync Windows SHM, TTL cache eviction, and broker capsule pinning OKF docs (#417, #418, #419)"
description: "Update shm-broker-limitations.md, shm-and-cross-platform-ipc.md, and broker-and-shm-leases.md for Windows named SHM/Named-Pipe IPC, TTL-first SharedCache eviction, and per-lease pinned transactions across all 7 non-Postgres capsules."
worksheet_format: compact
status: complete
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/data/shm-broker-limitations.md:58-87"
  - ".agents/bundles/knowledge/gotchas/shm-and-cross-platform-ipc.md:91-136"
  - ".agents/bundles/knowledge/domains/data/broker-and-shm-leases.md:101-145"
files:
  - .agents/bundles/knowledge/domains/data/shm-broker-limitations.md
  - .agents/bundles/knowledge/gotchas/shm-and-cross-platform-ipc.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
tests: []
estimated_loc: 130
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: shm-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/shm-broker-limitations.md"
    title: "Shared-Memory Broker and Cross-Process Limitations chapter"
  - id: shm-gotchas
    resource: "repo:.agents/bundles/knowledge/gotchas/shm-and-cross-platform-ipc.md"
    title: "Shared-Memory Rings and Cross-Platform IPC Gotchas chapter"
  - id: broker-domain
    resource: "repo:.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md"
    title: "Shared-Memory Connection Broker and Statement Cache chapter"
  - id: core-shm
    resource: "repo:src/rs/vertebra-core/src/shm.rs::ShmRegion"
    title: "Cross-platform SHM region mapping"
  - id: core-cache
    resource: "repo:src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache"
    title: "TTL-aware SharedCache overflow arena"
tags:
  - okf-docs
  - shm
  - windows
  - broker
  - cache
---

## Objective & Scope Boundary

Sync `shm-broker-limitations.md` [^shm-limits], `shm-and-cross-platform-ipc.md` [^shm-gotchas], and `broker-and-shm-leases.md` [^broker-domain] with `ch02` (`#418`, `#419`) [^core-shm] [^core-cache] and `ch03` (`#417`) changes.

Scope boundaries:
- Edit only `shm-broker-limitations.md`, `shm-and-cross-platform-ipc.md`, and `broker-and-shm-leases.md`.
- Verify live post-`ch02`/`ch03` symbols (`BrokerAttachServer`, `SharedCache`, `BrokerEngineDiscovery`) before editing.
- Record any `windows-latest` CI-only verification limits explicitly.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md:58-87` — Unix-only SHM, FIFO cache, and non-Postgres `pool_size=1` limitations [^shm-limits]
- `.agents/bundles/knowledge/gotchas/shm-and-cross-platform-ipc.md:91-136` — POSIX SHM and container `/dev/shm` gotchas [^shm-gotchas]
- `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md:101-145` — SHM broker architecture and capsule list [^broker-domain]

## Contracts & Edge Cases

1. **Windows SHM & Named Pipe IPC (`#418`)**:
   - Remove stale "`#[cfg(unix)]`-only" and `AttachError::UnsupportedPlatform` claims from `shm-broker-limitations.md` and `broker-and-shm-leases.md`.
   - Document Windows `CreateFileMappingW` / `OpenFileMappingW` (`Local\...`), `%TEMP%\vtb-*` file-backed overflow for `SharedQueue` and `create_overflow_region`, Named Pipe (`\\.\pipe\vtb-attach-*`) current-user-SID DACL + `DuplicateHandle` + `BrokerAttachClient.close_handle`, Win32 Event `Notifier`, and `Topology::Shm` multi-worker supervision (noting `EmbeddedSupervisor` `SO_REUSEPORT` stays POSIX-only and Windows runtime SHM execution is verified on `windows-latest` CI rather than Linux workstations).
2. **TTL-Aware `SharedCache` Eviction (`#419`)**:
   - Replace the stale "blind FIFO-by-overwrite regardless of TTL or CLOCK reference bits" description with extent-aware allocation reclaiming expired entries first (`expirations` vs `evictions`), CLOCK + soonest-expiry live victim selection, and `(alloc_seq << 32) | byte_off` ABA tickets.
3. **Broker Capsules & Pinning (`#417`)**:
   - Remove the stale `pool_size=1` limit for MySQL, Oracle, MSSQL, DuckDB, SQLite, Db2, and Sybase `BrokerEngineCapsule` backends; document per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing across all 7 non-Postgres capsules (preserving SQLite plain `:memory:` writer-fencing caveats and noting BigQuery, Spanner, MongoDB, Databricks, Redis, and Valkey export no `BrokerEngineCapsule`).

## Test Matrix

- Run `bb validate --okf --strict --json` and `make review-check`.

## Verification

- `bb validate --okf --strict --json`
- `make review-check`

## Acceptance Criteria

- All three SHM/broker OKF chapters match post-`ch02`/`ch03` behavior, retain `<= 40`-line truth blocks, and explicitly record Windows CI and non-capsule boundaries.
