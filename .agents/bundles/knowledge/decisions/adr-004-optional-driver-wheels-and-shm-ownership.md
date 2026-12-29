---
type: Decision
title: 'ADR-004: Optional Driver Wheels and Shared-Memory Ownership'
description: "Database client dependency isolation and producer-owned Arrow mapping transfer across independently linked PyO3 extensions."
status: stable
tags:
- decisions
- adr
- packaging
- database
- pyo3
- shm
- ownership
generated:
  by: flow/0.26.0
  at: '2026-11-05T00:14:04Z'
verified:
- by: agent:flow-archive
  at: "2026-12-13T16:44:30Z"
  commit: 4e918cc9
- by: agent:flow-executor
  at: '2026-11-17T08:15:00Z'
  commit: 5a833832
- by: agent:flow-learn
  at: '2026-11-14T17:15:00Z'
  commit: 1b191388
- by: agent:flow-learn
  at: '2026-11-08T18:26:31.591504Z'
  commit: 067fa901
sources:
- id: extension-builds
  resource: repo:Makefile
  title: Companion extension inventory, build commands and wheel checks
- id: src-python-packaging
  resource: repo:pyproject.toml
  title: Core distribution and optional engine dependencies
- id: src-db-manifest
  resource: repo:src/rs/vertebra-db/Cargo.toml
  title: Shared Rust primitives and optional GCP and PyO3 features
- id: src-db-py-async
  resource: repo:src/rs/vertebra-db/src/py_async.rs
  title: Independent completion queues and producer-owned capsule callbacks
- id: src-core-shm
  resource: repo:src/rs/vertebra-core/src/shm.rs
  title: C ABI capsule and shared-memory mapping lifetime
- id: src-py-arrow-cursor
  resource: repo:src/rs/vertebra-py/src/db/cursor.rs
  title: Core ArrowCursor adoption of a producer-owned mapping
- id: src-named-arrow-allocation
  resource: repo:src/rs/vertebra-db/src/arrow_shm.rs::allocate_shm_region
  title: Required named Arrow allocation
- id: src-python-arrow-construction
  resource: repo:src/py/vertebra/db/arrow.py::ArrowCursor.from_rows
  title: Real IPC and native SHM construction
---

# ADR-004: Optional Driver Wheels and Shared-Memory Ownership

<!-- truth: start -->
- Core install extras select 14 optional database and cache wheels. `vertebra-bundler` and `vertebra-storage` bring the companion count to 16 [^src-python-packaging][^extension-builds].
- Every companion crate pins `vertebra-core==<version>` via `tools/scripts/bump_version.py`, sets `python-packages = []`, includes only its own relocated `_native.pyi` stub (`vertebra/build/_native.pyi`, `vertebra/storage/_native.pyi`, or `vertebra/db/adapters/<engine>/_native.pyi`), and excludes all `.py`, `.so`, `.pyd`, `.dylib`, `py.typed`, and sibling `.pyi` files.
- `vertebra._vertebra` owns canonical database exception classes and `ArrowCursor`; extension modules resolve those Python objects at runtime.
- Cross-extension Arrow handoff uses a named `vertebra.ShmCapsule` with an atomic ownership context and producer-owned cleanup callbacks; each extension uses its own event-loop completion drainer attribute.
<!-- truth: end -->

## Context

Database SDKs bring dependency trees that HTTP-only applications do not need. Keeping every client inside `vertebra._vertebra` couples the core wheel to those SDKs. Optional extension wheels isolate them, but separately linked Rust libraries have independent static variables and PyO3 class identities. A consumer also needs to hold an Arrow mapping without reconstructing a Rust allocation owned by another extension.[^src-python-packaging][^src-db-manifest][^src-db-py-async]

## Decision

Ship each driver in its own PyO3 wheel. Keep shared transport, framing, completion and Arrow helpers in `vertebra-db`. The `EXTENSIONS` list in the Makefile defines the companion build and verification targets [^src-db-manifest][^extension-builds].

Keep database exceptions and `ArrowCursor` canonical in `vertebra._vertebra`. Optional extensions import those Python objects and use distinct event-loop drainer attributes. Transfer Arrow mappings with `construct_py_arrow_cursor`: a `vertebra.ShmCapsule` carries the pointer, length, atomic context, and cleanup callbacks. The core cursor claims the context once and invokes the producing extension's callback when its last backing owner drops.[^src-db-py-async][^src-core-shm][^src-py-arrow-cursor]

Required Unix Arrow mappings use `allocate_shm_region` and propagate named-allocation errors with the segment name and OS error. `ArrowCursor.from_rows` emits real PyArrow IPC, requires the optional codec, and uses the native writer when its threshold selects SHM. Required named allocation never becomes anonymous memory after failure. Reason: another process must attach the advertised name, and JSON bytes cannot satisfy the Arrow IPC contract.[^src-named-arrow-allocation][^src-python-arrow-construction]

## Alternatives Rejected

| Alternative | Trade-off |
| --- | --- |
| Link every SDK into the core extension | Simplifies Python class identity and release coordination, but expands core dependencies and ties unrelated clients to the same wheel. |
| Copy Arrow IPC bytes through Python | Simplifies ownership and allocator boundaries, but duplicates result buffers and loses the in-place data transfer. |
| Reconstruct producer Rust ownership in the consumer | Avoids a callback protocol, but couples independently linked extensions to allocator and Rust type details. |

## Consequences

Coordinate the core version pin and each companion's stub inclusion and exclusion rules at release time [^src-python-packaging]. Run all 18 wheel checks with `make core-wheel-check`, `make server-wheel-check`, and `make <name>-wheel-check` for each entry in `EXTENSIONS` [^extension-builds].

Preserve capsule validation, single adoption, failure cleanup and the lifetime of live views across wheels. An active cursor retains its mapping after the producer unlinks the Unix SHM name [^src-core-shm][^src-py-arrow-cursor].

The [extension architecture](../architecture/worker/pyo3-ffi-and-batch-dispatch.md#database--storage-extension-boundaries), [FFI pattern](../patterns/rust/ffi-and-gil-discipline.md#cross-extension-ownership), and [runtime gotchas](../gotchas/pyo3-and-python-runtime.md#cross-extension-arrow-capsules-and-release) define the implementation rules.

[^src-python-packaging]: `pyproject.toml` — Core distribution and optional engine dependencies.
[^src-db-manifest]: `src/rs/vertebra-db/Cargo.toml` — Shared Rust primitives and optional GCP and PyO3 features.
[^src-db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Independent completion queues and producer-owned capsule callbacks.
[^src-core-shm]: `src/rs/vertebra-core/src/shm.rs` — C ABI capsule and shared-memory mapping lifetime.
[^src-py-arrow-cursor]: `src/rs/vertebra-py/src/db/cursor.rs` — Core ArrowCursor adoption of a producer-owned mapping.

[^src-named-arrow-allocation]: `src/rs/vertebra-db/src/arrow_shm.rs::allocate_shm_region` — Required named Arrow allocation.

[^src-python-arrow-construction]: `src/py/vertebra/db/arrow.py::ArrowCursor.from_rows` — Real IPC and native SHM construction.
[^extension-builds]: `Makefile` — Companion extension inventory, build commands and wheel checks.
