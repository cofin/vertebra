---
type: Decision
title: "ADR-002: Shared-Memory Database Broker and Arrow IPC Data Plane"
description: "Architectural decision to combine pure-Rust native database drivers and SHM connection leasing with a universal broker proxy for SQLSpec and Advanced Alchemy."
status: stable
tags:
  - decisions
  - adr
  - database
  - arrow
  - sqlspec
  - alchemy
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:flow-archive
    at: "2026-12-13T16:44:30Z"
    commit: 4e918cc9
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-executor
    at: "2026-11-09T15:06:00Z"
    commit: af1b3d30
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:codex
    at: "2026-11-05T06:09:26Z"
    commit: 80ff8a65e43a2bcef9e48a7763e89a7352118232
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
- id: extension-builds
  resource: repo:Makefile
  title: Companion extension inventory, build commands and wheel checks
- id: src-db-contracts
  resource: repo:src/py/vertebra/db/driver/_common.py
  title: Generic configuration contract and broker dialect identifiers
- id: src-db-registry
  resource: repo:src/py/vertebra/db/registry.py
  title: Declarative adapter configuration registration and lazy driver resolution
- id: src-db-contracts-tests
  resource: repo:src/py/tests/unit/db/driver/test_contracts.py
  title: Unified SQL driver contracts and engine-neutral DB-API semantics
- id: src-db-capabilities-tests
  resource: repo:src/py/tests/unit/db/driver/test_capabilities.py
  title: Driver capability protocols and record struct contracts
- id: src-db-registry-tests
  resource: repo:src/py/tests/unit/db/test_registry.py
  title: DatabaseRegistry URL parsing, pool_key isolation, and provide_driver resolution
- id: src-agent-tools
  resource: repo:src/py/vertebra/agent/tools/__init__.py
  title: Generic typed ToolProvider adaptation and caller-bound confirmation
- id: src-tool-contracts
  resource: repo:src/py/vertebra/_typing.py
  title: Neutral ToolProvider and ToolPolicyError contracts exported through vertebra.typing
- id: src-tool-typing-facade
  resource: repo:src/py/vertebra/typing.py
  title: Public neutral provider contract exports
- id: src-bigquery-provider
  resource: repo:src/py/vertebra/db/adapters/bigquery/tools.py
  title: Adapter-owned BigQuery operations and execution policy
- id: src-spanner-provider
  resource: repo:src/py/vertebra/db/adapters/spanner/tools.py
  title: Adapter-owned Spanner operations and execution policy
- id: src-channel-bus
  resource: repo:src/py/vertebra/server/channels.py
  title: Engine-neutral channel fan-out and capability bridges
- id: src-vertebra-core-src-broker-rs
  resource: repo:src/rs/vertebra-core/src/broker/mod.rs
  title: Rust implementation module (src/rs/vertebra-core/src/broker/mod.rs)
- id: src-vertebra-db-src-lib-rs
  resource: repo:src/rs/vertebra-db/src/lib.rs
  title: Rust implementation module (src/rs/vertebra-db/src/lib.rs)
- id: src-db-init-py
  resource: repo:src/py/vertebra/db/__init__.py
  title: Python implementation module (src/py/vertebra/db/__init__.py)
- id: src-extensions-sqlspec-init-py
  resource: repo:src/py/vertebra/extensions/sqlspec/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/sqlspec/__init__.py)
- id: src-extensions-alchemy-init-py
  resource: repo:src/py/vertebra/extensions/alchemy/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/alchemy/__init__.py)
- id: src-extensions-sqlalchemy-dialects-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py)
---

# ADR-002: Shared-Memory Database Broker and Arrow IPC Data Plane

<!-- truth: start -->
- **Decision**: Provide a dual-path shared-memory database architecture: (1) pure-Rust native wire drivers and cloud dialers in `vertebra-db` + `ShmLeaseTable` + `ArrowCursor` for PostgreSQL, MySQL, SQLite, Oracle, SQL Server, DuckDB, Redis, and Valkey, and (2) universal `ProxySyncConfig` / `ProxyAsyncConfig` broker wrappers that route any upstream SQLSpec or Advanced Alchemy driver across shared-memory rings with zero-copy Arrow IPC transfer.
- **Status**: Accepted (`v0.2.0`).
<!-- truth: end -->

## Context

Multi-worker Python servers traditionally maintain isolated connection pools per worker process, multiplying database session counts and serializing large result sets into Python `dict` objects under the GIL. At the same time, applications using Litestar, SQLSpec, and Advanced Alchemy rely on rich ecosystem adapters (including BigQuery, Spanner, ADBC, and asyncpg) and ORM session lifecycles.

## Python Ownership Boundaries

`vertebra.db` owns generic driver/capability contracts, registry resolution, Arrow cursors, and engine-neutral change-feed/tenant primitives. Engine configuration, SQL and native operations live in `db/adapters/<engine>/`, including PostgreSQL notifications, Spanner change streams, and database embedding pushdown. SQLSpec wrappers consume those contracts from `extensions/sqlspec`. Native `BigQueryToolProvider` and `SpannerToolProvider` classes live in their adapters and expose bound operations through neutral `vertebra.typing.ToolProvider`[^src-tool-typing-facade]; they raise neutral `ToolPolicyError` for execution-policy denials. `agent/tools.build_tools` consumes that contract generically, preserving typed invocation and caller-bound confirmation without vendor imports or engine dispatch. A generic DB operation never imports agent, framework, extension, server, or embedding implementations.[^src-db-contracts][^src-db-registry][^src-db-contracts-tests][^src-db-capabilities-tests][^src-db-registry-tests][^src-tool-contracts][^src-bigquery-provider][^src-spanner-provider][^src-agent-tools]

The registry's declarative config registration and annotation-only driver imports are composition metadata. They do not authorize concrete driver imports or engine-class dispatch inside generic modules; construction still delegates polymorphically to the owning config. Broker dialect integers likewise identify protocol/cache domains; keep their numeric identities rather than treating every engine name as executable coupling.[^src-db-registry][^src-db-contracts][^src-db-contracts-tests][^src-db-registry-tests]

`server/channels.py::ChannelBus` supplies engine-neutral fan-out and replay to framework and extension consumers. Its optional notification/change-source bridges consume DB capability protocols; SQL, transport setup, and engine-specific configuration live on adapters. This preserves a downward dependency from application integration to DB contracts.[^src-channel-bus]

## Alternatives Considered

| Option | Trade-offs | Outcome |
| :--- | :--- | :--- |
| **Pure-Python per-worker connection pools only** | Zero custom Rust driver code, but suffers from `W x pool_size` connection multiplication, C client library packaging friction (`libclntsh.so`, `msodbcsql18`), and high GIL object allocation overhead on analytical queries. | Rejected. |
| **Bespoke Vertebra-only ORM / query layer** | Fast wire execution, but fragments the Litestar / SQLSpec / Advanced Alchemy ecosystem and forces users to rewrite repositories and migrations. | Rejected. |
| **PyO3 per-row Arrow encoding from Python objects** | Iterating Python row dicts or tuples across PyO3 FFI to assemble Rust Arrow arrays benchmarked ~3x slower than C/native buffer paths due to per-element FFI overhead; `VTBARROW` Arrow IPC frames must materialize directly from Rust wire buffers without intermediate Python row objects. | Rejected. |
| **Pure-Rust SHM drivers + universal SQLSpec/Alchemy SHM broker proxy** | Eliminates C driver dependencies for core engines, coordinates cross-worker connection leases in `ShmLeaseTable`, streams large tabular results via zero-copy `ShmRegion` Arrow IPC (`ArrowCursor`), and plugs directly into `SQLSpecPlugin`, `AlchemyPlugin`, and SQLAlchemy `+vertebra` dialects. | **Selected**. |

## Consequences

- `vertebra-db` implements shared transport, framing, completion queues, `VTBARROW` SHM cursors and cloud dialers (`CloudSqlDialer` on port 3307 and `AlloyDbDialer` on port 5433) [^src-vertebra-db-src-lib-rs]. The 14 database and cache drivers ship as separate PyO3 wheels. Together with `vertebra-bundler` and `vertebra-storage`, they form the 16 companion extensions in `EXTENSIONS` [^extension-builds]. See [ADR-004](adr-004-optional-driver-wheels-and-shm-ownership.md) for the packaging and ownership rules.
- `vertebra.extensions.sqlspec`, `vertebra.extensions.alchemy`, and `vertebra.extensions.sqlalchemy` expose drop-in adapter configs and `+vertebra` dialects backed by `LeaseBroker`, `StatementCache`, and `hydrate_rows_vectorcall`.

Provenance sources: [^src-vertebra-core-src-broker-rs], [^src-vertebra-db-src-lib-rs], [^src-db-init-py], [^src-extensions-sqlspec-init-py], [^src-extensions-alchemy-init-py], [^src-extensions-sqlalchemy-dialects-py].

[^src-vertebra-core-src-broker-rs]: `src/rs/vertebra-core/src/broker/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/broker/mod.rs).
[^src-vertebra-db-src-lib-rs]: `src/rs/vertebra-db/src/lib.rs` — Rust implementation module (src/rs/vertebra-db/src/lib.rs).
[^src-db-init-py]: `src/py/vertebra/db/__init__.py` — Python implementation module (src/py/vertebra/db/__init__.py).
[^src-extensions-sqlspec-init-py]: `src/py/vertebra/extensions/sqlspec/__init__.py` — Python implementation module (src/py/vertebra/extensions/sqlspec/__init__.py).
[^src-extensions-alchemy-init-py]: `src/py/vertebra/extensions/alchemy/__init__.py` — Python implementation module (src/py/vertebra/extensions/alchemy/__init__.py).
[^src-extensions-sqlalchemy-dialects-py]: `src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py` — Per-engine SQLAlchemy 2.1 sync and async dialects.

[^src-db-contracts]: `src/py/vertebra/db/driver/_common.py` — Generic configuration contract and broker dialect identifiers.
[^src-db-registry]: `src/py/vertebra/db/registry.py` — Declarative adapter configuration registration and lazy driver resolution.
[^src-db-contracts-tests]: `src/py/tests/unit/db/driver/test_contracts.py` — Unified SQL driver contracts and engine-neutral DB-API semantics.
[^src-db-capabilities-tests]: `src/py/tests/unit/db/driver/test_capabilities.py` — Driver capability protocols and record struct contracts.
[^src-db-registry-tests]: `src/py/tests/unit/db/test_registry.py` — `DatabaseRegistry` URL parsing, `pool_key` isolation, and `provide_driver` resolution.
[^src-agent-tools]: `src/py/vertebra/agent/tools/__init__.py` — Generic typed ToolProvider adaptation and caller-bound confirmation.
[^src-tool-contracts]: `src/py/vertebra/_typing.py` — Neutral ToolProvider and ToolPolicyError contracts exported through vertebra.typing.
[^src-tool-typing-facade]: `src/py/vertebra/typing.py` — Public neutral provider contract exports.
[^src-bigquery-provider]: `src/py/vertebra/db/adapters/bigquery/tools.py` — Adapter-owned BigQuery operations and execution policy.
[^src-spanner-provider]: `src/py/vertebra/db/adapters/spanner/tools.py` — Adapter-owned Spanner operations and execution policy.
[^src-channel-bus]: `src/py/vertebra/server/channels.py` — Engine-neutral channel fan-out and capability bridges.
[^extension-builds]: `Makefile` — Companion extension inventory, build commands and wheel checks.
