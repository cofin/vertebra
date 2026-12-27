---
type: Guide
title: Polyglot Test Matrix & Environment Setup
description: "Rust, Python, and TypeScript test suites, Makefile and CI entry points, registry auto-setup, extension rebuilds, and /dev/shm cleanup."
status: stable
tags:
  - testing
  - verification
  - python
  - rust
  - typescript
generated:
  by: flow/0.29.1
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:executor
    at: "2026-12-20T21:40:00Z"
    commit: "712f80c60"
  - by: agent:flow-learn
    at: "2026-12-19T23:45:00Z"
    commit: "1a00d9f8"
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:executor
    at: "2026-12-17T23:27:00Z"
    commit: cd553e2a4
  - by: agent:flow-executor
    at: "2026-12-13T17:03:29Z"
    commit: e74575a5
  - by: agent:flow-executor
    at: "2026-12-13T16:48:28Z"
    commit: d64def3b
  - by: agent:flow-executor
    at: "2026-12-13T15:43:38Z"
    commit: 73515656
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-executor
    at: "2026-12-11T16:40:00Z"
    commit: 8165d410
  - by: agent:flow-executor
    at: "2026-11-29T03:36:55Z"
    commit: dd43135e
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:codex
    at: "2026-11-28T04:11:05Z"
    commit: 1b934b31942f637a62633a0b768ea2e1613b488b
  - by: agent:bb-executor
    at: "2026-11-21T21:30:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-archive
    at: "2026-11-16T15:16:00Z"
    commit: 11020d84
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
sources:
  - id: storage-burst
    resource: repo:src/py/tests/unit/storage/test_gcs_token_refresh.py::test_high_concurrency_async_storage_and_token_refresh_no_gil_blocking
    title: Concurrent storage and bounded signing requests
  - id: postgres-env
    resource: repo:Makefile::rust_test_env
    title: Embedded Python environment for native tests
  - id: src-makefile
    resource: repo:Makefile
    title: Canonical polyglot build, test, lint, docs, and benchmark targets
  - id: src-tools-scripts-setup-env-sh
    resource: repo:tools/scripts/setup-env.sh
    title: "Repository tooling module (tools/scripts/setup-env.sh)"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: Python package metadata, dependencies, and tool configuration
  - id: src-cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: "Rust crate manifest (src/rs/Cargo.toml)"
  - id: src-tests-conftest-py
    resource: repo:src/py/tests/conftest.py
    title: "Python implementation module (src/py/tests/conftest.py)"
  - id: src-package-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript package manifest (src/ts/vertebra-client/package.json)"
  - id: src-ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "GitHub Actions workflow (ci.yml)"
  - id: src-ci-full-yml
    resource: repo:.github/workflows/ci-full.yml
    title: "GitHub Actions full matrix workflow (ci-full.yml)"
  - id: src-security-yml
    resource: repo:.github/workflows/security.yml
    title: "GitHub Actions security analysis workflow (security.yml)"
  - id: src-db-conformance
    resource: repo:src/py/tests/integration/db/test_driver_conformance.py
    title: Parameterized database contract and environment readiness gates
  - id: src-storage-core-tests
    resource: repo:src/py/tests/unit/storage/test_storage_core_and_ranges.py
    title: Native storage core CRUD, ranges, conditions, and atomic rename tests
  - id: src-storage-arrow-tests
    resource: repo:src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
    title: Native storage Arrow, Parquet, IPC streaming, and buffered reader/writer tests
  - id: src-storage-bulk-tests
    resource: repo:src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
    title: Native storage bulk transfers, multipart uploads, checksums, and backend tests
  - id: src-storage-native-tests
    resource: repo:src/rs/vertebra-storage/tests/it/main.rs
    title: Native streaming and normalized S3/B2 multipart tests
  - id: src-storage-shm-tests
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs
    title: Named Arrow allocation rejection tests
  - id: src-storage-cursor-view-tests
    resource: repo:src/py/tests/unit/db/test_arrow.py
    title: Retained native ArrowCursor views and Arrow SHM zero-copy tests
  - id: src-duckdb-driver-tests
    resource: repo:src/py/tests/unit/db/adapters/duckdb/test_driver.py
    title: DuckDB native driver, bootstrap, and Arrow SHM streaming tests
  - id: src-support-resp-server
    resource: repo:src/py/tests/_support/resp_server.py::resp3_server
    title: Loopback RESP3 server fixture for Redis and Valkey unit tests
  - id: src-tests-unit-server-hotpath-py
    resource: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
    title: Server hot-path batch dispatch and free-threaded sharding tests
  - id: src-ts-tests-agent-mcp-ts
    resource: repo:src/ts/vertebra-client/tests/agent/mcp.test.ts
    title: TypeScript Vitest suites for MCP, A2A, agent stream, and workflow client modules
  - id: src-ts-tests-webmcp-jsdom-ts
    resource: repo:src/ts/vertebra-client/tests/webmcp.jsdom.test.ts
    title: jsdom-environment WebMCP confirmation round trips with jsdom-realm AbortSignals
  - id: src-ts-tests-react-ts
    resource: repo:src/ts/vertebra-client/tests/react.test.ts
    title: Behavioral Vitest suites for React, Vue, and Svelte @vertebra/client adapters
  - id: src-ts-tests-angular-ts
    resource: repo:src/ts/vertebra-client/tests/angular.test.ts
    title: Behavioral Vitest suites for Angular, HTMX, and Vite @vertebra/client adapters
  - id: src-tests-unit-agent-mcp-core-py
    resource: repo:src/py/tests/unit/agent/mcp/core/test_lifecycle.py
    title: MCPCore lifecycle, HTTP, tools, streams, resources, subscriptions, tasks, and skills unit suites under unit/agent/mcp/core/
  - id: src-tests-unit-agent-mcp-sessions-py
    resource: repo:src/py/tests/unit/agent/mcp/test_sessions.py
    title: MCP session stores, protocol negotiation, routes, registry, and stdio unit suites under unit/agent/mcp/
  - id: src-tests-unit-agent-mcp-skills-py
    resource: repo:src/py/tests/unit/agent/mcp/test_skills.py
    title: MCP notifications, resource subscriptions, skills, UI extensions, and WebMCP suite
  - id: src-agent-mcp-registry-py
    resource: repo:src/py/vertebra/agent/mcp/registry/core.py
    title: Unified ToolRegistry implementation
  - id: src-sqlalchemy-dialect-tests
    resource: repo:src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
    title: SQLAlchemy 2.1 +vtb dialects, native cursors, and PEP 249 DBAPI tests
  - id: src-sqlspec-stack-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_stacks.py
    title: SQLSpec StatementStack execution tests
  - id: src-broker-proxy-tests
    resource: repo:src/py/tests/unit/extensions/sqlalchemy/test_pool.py
    title: SyncBrokerPool and AsyncBrokerPool isolation tests
  - id: src-ext-cache-tests
    resource: repo:src/py/tests/unit/extensions/alchemy/test_cache.py
    title: Alchemy cache regions unit tests
  - id: src-bigquery-stack-regressions
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
    title: Actual BigQuery driver stack execution over loopback REST
  - id: src-spanner-stack-regressions
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
    title: Actual Spanner driver stack execution over external client ports
  - id: src-verify-wheels
    resource: repo:tools/scripts/verify_wheels.py
    title: Table-driven companion and standalone wheel isolation verifier
  - id: src-pg-dataplane-tests
    resource: repo:src/py/tests/unit/db/test_rls.py
    title: PostgreSQL and Oracle RLS tenant predicate and session GUC unit tests
  - id: src-postgres-change-stream-tests
    resource: repo:src/py/tests/unit/db/adapters/postgres/test_change_stream.py
    title: PostgreSQL ChangeFeed CDC spill, Parquet flush, and replay continuity unit tests
  - id: src-datafusion-tests
    resource: repo:src/py/tests/unit/db/adapters/datafusion/test_datafusion.py
    title: Embedded DataFusion engine, object store parquet, and memfd SHM unit tests
  - id: src-postgres-native-bench-rs
    resource: repo:src/rs/vertebra-postgres/benches/postgres_native.rs
    title: PostgreSQL native Criterion benchmarks verified offline in test mode
  - id: src-provider-regressions
    resource: repo:src/py/tests/unit/db/adapters/spanner/test_tools.py
    title: Native provider ownership, lazy resolution, policy and driver error regressions
  - id: src-provider-schema-regressions
    resource: repo:src/py/tests/unit/agent/test_tools.py
    title: Neutral provider schema and validation boundaries
  - id: src-provider-snapshot-regressions
    resource: repo:src/py/tests/unit/agent/test_confirmation.py
    title: Approval binding and nested invocation ownership across controlled suspension
  - id: src-db-channels-dialers-tests
    resource: repo:src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
    title: Cloud SQL and AlloyDB zero-sidecar mTLS dialer tests
  - id: src-framework-channels-tests
    resource: repo:src/py/tests/unit/framework/test_channels.py
    title: Engine-neutral ChannelBus fan-out, replay, notification, and change-source pump tests
  - id: src-db-unified-contracts-tests
    resource: repo:src/py/tests/unit/db/driver/test_contracts.py
    title: Unified SQL database driver contracts and cloud DB-API semantics tests
  - id: src-db-capabilities-purity-tests
    resource: repo:src/py/tests/unit/db/driver/test_capabilities.py
    title: Driver capability protocols and record struct tests
  - id: src-db-registry-tests
    resource: repo:src/py/tests/unit/db/test_registry.py
    title: DatabaseRegistry URL parsing, pool_key isolation, provide_driver, and shared SHM broker tests
  - id: src-optional-driver-wheels-tests
    resource: repo:src/py/tests/unit/db/test_optional_driver_wheels.py
    title: Core, server, and companion wheel isolation and dependency-group boundary tests
  - id: src-oracle-adapter-tests
    resource: repo:src/py/tests/unit/db/adapters/oracle/test_driver_core.py
    title: Oracle driver core, leases/pool, and sessionless/context unit tests
  - id: src-oracle-notify-tests
    resource: repo:src/py/tests/unit/db/adapters/oracle/test_notify.py
    title: Oracle AQ notifications, listeners, and change feed unit tests
  - id: src-oracle-queue-tests
    resource: repo:src/py/tests/unit/db/adapters/oracle/test_queue.py
    title: Oracle queue store, fencing, and extra-column unit tests
  - id: src-queue-worker-scheduler-tests
    resource: repo:src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
    title: Distributed queue workers, retry/DLQ lifecycle, cron scheduler, and Django tasks tests
  - id: src-queue-backends-sql-tests
    resource: repo:src/py/tests/unit/framework/test_queue_backends_sql.py
    title: SQL, RESP, SHM/memory, and branch-coverage queue backend tests
  - id: src-sqlite-returning-tests
    resource: repo:src/py/tests/unit/db/adapters/sqlite/test_driver.py
    title: SQLite statement completion and transaction regressions
  - id: src-postgres-transaction-tests
    resource: repo:src/py/tests/unit/db/adapters/postgres/test_driver.py
    title: PostgreSQL transaction and affected-count regressions
  - id: src-postgres-copy-tests
    resource: repo:src/py/tests/unit/db/adapters/postgres/test_copy.py
    title: PostgreSQL native COPY protocol, binary stream, cancellation, and buffer lifecycle unit tests
  - id: src-postgres-arrow-streams-tests
    resource: repo:src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py
    title: PostgreSQL native Arrow stream unit tests
  - id: src-support-doubles
    resource: repo:src/py/tests/_support/__init__.py
    title: Shared protocol-verified test doubles package and canonical settle/enter_context helpers
  - id: src-integration-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: Integration-only pytest_databases plugin loader and xdist isolation helpers
  - id: src-rust-test-support
    resource: repo:src/rs/vertebra-test-support/src/lib.rs
    title: Shared dev-only Rust test support crate for wire builders, loopback servers, and broker test helpers
  - id: src-sqlspec-property-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py
    title: Hypothesis property-equivalence tests for SQLSpec parameter rebinding, quoting, and wire encoding
  - id: src-coverage-thresholds
    resource: repo:tools/scripts/check_coverage_thresholds.py
    title: Polyglot Python JSON and Rust LCOV coverage threshold gate
  - id: src-vitest-config
    resource: repo:src/ts/vertebra-client/vitest.config.ts
    title: TypeScript Vitest V8 line and branch coverage configuration
  - id: src-sqlspec-microbench
    resource: repo:tools/benchmarks/sqlspec_micro.py
    title: Deterministic SQLSpec microbenchmark regression gate
  - id: src-db-pipeline-contract
    resource: repo:src/py/tests/unit/db/_pipeline_contract.py
    title: Shared cross-engine pipeline exit contract scenarios
  - id: src-sqlspec-adapter-contract-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
    title: Consolidated engine-parametrized SQLSpec adapter contract tests
  - id: src-native-sqlspec-plugin-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
    title: Native SQLSpecPlugin lifecycle, DI, transaction, and Litestar isolation unit tests
  - id: src-telemetry-otel-tests
    resource: repo:src/py/tests/unit/telemetry/test_otel.py
    title: Telemetry trace context, span ring, pool, event-loop, and GenAI recorder tests
  - id: src-postgres-notify-tests
    resource: repo:src/py/tests/unit/db/adapters/postgres/test_notify.py
    title: PostgreSQL native LISTEN/NOTIFY, event hooks, notification source, and OAuth token refresh unit tests
  - id: src-testing-client-py
    resource: repo:src/py/vertebra/testing/_common.py
    title: In-process SyncTestClient and AsyncTestClient HTTP, mount, and WebSocket test harness
  - id: src-integration-server-conftest
    resource: repo:src/py/tests/integration/server/conftest.py
    title: Shared vtb run launch and raw HTTP helpers for server integration tests
  - id: src-testing-mounts-py
    resource: repo:src/py/vertebra/testing/_mounts.py
    title: In-process mounted sub-app compilation, longest-prefix resolution, and LIFO lifespan manager
  - id: src-server-rsgi-websocket-py
    resource: repo:src/py/vertebra/server/protocols/rsgi/websocket.py
    title: "RSGI 1.6 WebSocket protocol served through the ASGI WebSocket session (src/py/vertebra/server/protocols/rsgi/websocket.py)"
  - id: src-testing-websocket-py
    resource: repo:src/py/vertebra/testing/_websocket.py
    title: In-process SyncWebSocketTestSession, AsyncWebSocketTestSession, and WebSocketDenialError
  - id: src-live-state-plugin
    resource: repo:src/py/vertebra/framework/realtime/auth.py::LiveStatePlugin
    title: Init plugin mounting LiveStateTicketMount at app construction
  - id: src-testing-ingress-py
    resource: repo:src/py/vertebra/testing/_ingress.py
    title: In-process ingress harness serving LiveState sockets for the test clients
  - id: src-realtime-admission-vectors
    resource: repo:src/rs/vertebra-http/tests/fixtures/realtime_admission.json
    title: Shared realtime admission vectors run by Python and Rust tests
  - id: src-conformance-gate
    resource: repo:src/py/tests/integration/conformance_gate.py::ConformanceGate
    title: Zero-skip multi-engine ConformanceGate and ServiceVersionMatrix
  - id: src-cockroachdb-live
    resource: repo:src/py/tests/integration/db/test_cockroachdb_live.py
    title: Opt-in CockroachDB container integration suite and offline cluster-option tests
  - id: src-gcp-cloud-db-live
    resource: repo:src/py/tests/integration/db/test_gcp_cloud_db_live.py
    title: Opt-in live Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite
  - id: src-multicloud-live
    resource: repo:src/py/tests/integration/db/test_multicloud_and_named_instance_live.py
    title: Opt-in live AWS RDS/Aurora DSQL, Azure Entra/FEDAUTH, and MSSQL named-instance suite
  - id: src-gcp-embeddings-live
    resource: repo:src/py/tests/integration/embeddings/test_gcp_embeddings_live.py
    title: Opt-in live Google Cloud Vertex AI, Gemini, and OIDC embeddings suite
---

# Polyglot Test Matrix & Environment Setup

<!-- truth: start -->
- Verify polyglot changes with `make rs-test`, `make py-test`, `make ts-test`, `make lint-all`, and `make review-check`, running `make dev` after any Rust edit before invoking `pytest` or `stubtest`.
- The root `conftest.py` loads `tests.integration.conformance_plugin` before worker collection so serial and xdist controllers both enforce zero-skip lanes regardless of the selected directory. Integration-only `pytest_databases` plugins load exclusively in [`src/py/tests/integration/conftest.py`](../../../../src/py/tests/integration/conftest.py)[^src-integration-conftest], keeping unit runs Docker-free. Shared protocol-verified doubles and canonical `settle(mode, value)` / `enter_context(mode, cm)` helpers live under [`src/py/tests/_support/`](../../../../src/py/tests/_support/__init__.py)[^src-support-doubles].
- Exercise real local SHM, SQLite, in-memory, and loopback backends with unique allocation names. In `pytest`, an xdist worker (`PYTEST_XDIST_WORKER` set) unlinks only the names `shm_name` handed out in that test, uses worker-scoped database identifiers (`make_unique_identifier`), and reports conformance outcomes to `_ConformanceGateControllerPlugin`; single-process runs sweep post-test, and the controller sweeps at session end. MySQL and MSSQL leak checks match native hexadecimal and Python decimal PID prefixes. Two separate concurrent `pytest` commands act as independent controllers and can remove each other's segments.
- Rust workspace integration tests are consolidated into 17 Cargo integration binaries sharing the dev-only [`vertebra-test-support`](../../../../src/rs/vertebra-test-support/src/lib.rs)[^src-rust-test-support] crate, with inline `proptest` wire checks in `vertebra-core::wire_proptests`. Python SQLSpec suites parametrize sync/async `mode`, drive 12-engine invariants and event stores through `AdapterContractCase`, and pair `hypothesis` equivalence tests[^src-sqlspec-property-tests] with `PYTHONPATH="src/py:." uv run --no-sync python -m tools.benchmarks.sqlspec_micro --check` against checkout sources and staged native binaries[^src-sqlspec-microbench].
- Polyglot coverage gates enforce Python `branch = true` + `parallel = true` (`make coverage`: global `>= 85%` line, `>= 71%` branch, and `>= 90%` line on `extensions/sqlspec/driver` and `native.py`), Rust per-crate line coverage (`make rs-coverage`: `>= 70%` default with per-crate `--crate-min-line` ratchet floors for the 13 crates below 70%, excluding `vertebra-test-support`, via `cargo llvm-cov nextest`), and TypeScript V8 coverage (`make ts-coverage`: `lines >= 85`, `branches >= 80`, covering `src/**/*.{ts,tsx}`) [^src-coverage-thresholds] [^src-vitest-config].
- In-process `SyncTestClient` and `AsyncTestClient` dispatch mounted sub-apps (`Vertebra`, ASGI, WSGI, RSGI, and lazy mount targets) by longest segment-boundary prefix with LIFO lifespans, cookies, and middleware parity, and buffer mounted streams and SSE into `TestResponse`. Their `websocket_connect()` sessions (`SyncWebSocketTestSession`, `AsyncWebSocketTestSession`) drive native WebSocket routes ahead of mounts, then mounted ASGI and RSGI apps and `LiveStateTicketMount` / `LiveStatePlugin` directly, raise `WebSocketDenialError` (`404` when no native WebSocket route matches and no ASGI or RSGI mount covers the path, or the longest matching mount is WSGI), and preserve close codes (`4401`, `4403`, `1013`). Requests and handshakes, mounted ones included, see `proxy_headers_config` applied as behind the server.
- With `realtime_transport="ingress"`, the test clients serve LiveState sockets through an in-process ingress harness: ingress grant rules, a Python port of `admit_upgrade`, the real worker realtime operations, ingress close codes, room fan-out, and the ingress backpressure: a 64-frame socket queue with 1024 room publications buffered behind it before the `1013` lag close. One shared vector file pins the Python admission port to the Rust `admit_upgrade`.
- `ConformanceGate.SUPPORTED_ENGINES` covers 15 engines (`bigquery`, `cockroachdb`, `databricks`, `db2`, `duckdb`, `mariadb`, `mongodb`, `mssql`, `mysql`, `oracle`, `redis`, `spanner` including Spangres, `sqlite`, `sybase`, `valkey`) [^src-conformance-gate]. Opt-in live suites use `live_cloud`, `live_gcp`, and `live_cockroachdb` markers (invoked via `make live-cloud-test` or `make db-conformance ENGINE=cockroachdb`, and in `.github/workflows/ci-full.yml` via `db-conformance-full` and `run_live_cloud` -> `live-cloud-verification`) and skip cleanly offline in default PR CI [^src-makefile] [^src-ci-full-yml].
<!-- truth: end -->

Vertebra runs verification gates across Rust (`cargo test`), Python (`pytest` with native `asyncio.Runner` hooks in `conftest.py`), and TypeScript (`vitest`), orchestrated through [`Makefile`](../../../../Makefile)[^src-makefile], [`pyproject.toml`](../../../../pyproject.toml)[^src-pyproject-toml], and [`src/rs/Cargo.toml`](../../../../src/rs/Cargo.toml)[^src-cargo-toml].

## 1. Registry Setup (`make setup-env`)

[`tools/scripts/setup-env.sh`](../../../../tools/scripts/setup-env.sh)[^src-tools-scripts-setup-env-sh] runs from `make setup-env`, `make install`, and `make upgrade`. It removes stale `uv.toml` and `src/rs/.cargo/config.toml` files, configures public PyPI/npm/crates.io registries on workstations whose mirrors replace them, and is a no-op on external hosts and GitHub Actions.

## 2. Test & Lint Targets (`Makefile`)

After changing the PostgreSQL extension, run `make dev-ext EXT=postgres` before `make postgres-test`. Both `postgres-test` and `rs-test` use `rust_test_env` to set the embedded interpreter’s home, import paths and dynamic library search paths for Cargo. The subshell ends before `stubtest` checks the installed extension in the project environment [^postgres-env].

| Target | Command | What It Verifies |
|---|---|---|
| `make dev` | `cargo build --workspace` (non-extension crates) + `maturin develop --uv` across `vertebra-core` (`_vertebra`), `vertebra-server` (`src/rs/vertebra-http/Cargo.toml`), and the 16 companion extensions | Debug native build required after Rust edits before `pytest` (`make build` runs the `--release` counterpart). |
| `make rs-test` | `rm -rf /dev/shm/test-* /dev/shm/*vertebra*` + `cargo nextest run` (auto-detected via `RS_TEST_RUNNER=auto\|nextest\|cargo`, falling back to `cargo test`) across `--workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server` + doc tests + non-`http3` `config::tests` & `server` fail-loud check | Unit and 17 consolidated integration binaries across all workspace crates plus `--features tls,compression` gate coverage. |
| `make py-test` | Three parallel `uv run --no-sync pytest -n auto --dist loadscope` stages (`unit`, `integration/{server,agent,framework}`, and `integration/{db,extensions,embeddings}`) | Python suites under [`src/py/tests/`](../../../../src/py/tests/conftest.py)[^src-tests-conftest-py] against already-built native extensions (run `make dev` after Rust changes; zero third-party `duckdb` dependency outside `--group bench`). |
| `make <engine>-test` (`sqlite`, `duckdb`, `mysql`, `mssql`, `oracle`, `postgres`, `redis`, `valkey`, `databricks`, `mongodb`, `db2`, `sybase`, `bigquery`, `spanner`, `datafusion`), `make db-conformance`, & wheel checks | Unified metadata-driven `%-test` rule running per-crate `cargo test`, `mypy.stubtest vertebra.db.adapters.<engine>._native`, engine unit + shared filtered suites (`make db-conformance ENGINE=<duckdb\|mysql\|mariadb\|mssql\|oracle\|redis\|sqlite\|valkey\|mongodb\|db2\|sybase\|cockroachdb\|bigquery\|spanner> [VERSION=<v>]` under zero-skip 15-engine `ConformanceGate`)[^src-conformance-gate], all 18 `*-wheel-check` targets (`core`, `server`, and the 16 companion/standalone crates via [`verify_wheels.py`](../../../../tools/scripts/verify_wheels.py)[^src-verify-wheels]), and `postgres-bench-check` ([`postgres_native.rs`](../../../../src/rs/vertebra-postgres/benches/postgres_native.rs)[^src-postgres-native-bench-rs]) | Scoped native database/cache crate, stub, live conformance (`oracle-test` runs `src/py/tests/unit/db/adapters/oracle`; `redis-test`/`valkey-test` run `test_queue_*.py` and `test_channels.py`), Criterion benchmark smoke, and PEP 420 wheel isolation gates. |
| `make live-cloud-test` | `uv run --no-sync pytest -m "live_cloud or live_gcp" -rs -v` | Opt-in live Google Cloud embeddings, Cloud SQL/AlloyDB/BigQuery/Spanner, AWS RDS/Aurora DSQL, Azure Entra/FEDAUTH, and SQL Server `[MC-SQLR]` named-instance suites (all skip cleanly when env vars are unset). |
| `make ts-test` / `make ts-coverage` | `cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=..." bun run test` (or `bun run test:coverage`) | Vitest suites under [`package.json`](../../../../src/ts/vertebra-client/package.json)[^src-package-json] and V8 coverage gate (`lines >= 85`, `branches >= 80` in [`vitest.config.ts`](../../../../src/ts/vertebra-client/vitest.config.ts)[^src-vitest-config]). |
| `make coverage` / `make rs-coverage` | Parallel `pytest -n auto --cov` + `coverage combine --append` + `coverage {xml,json,html,report}` + [`check_coverage_thresholds.py`](../../../../tools/scripts/check_coverage_thresholds.py)[^src-coverage-thresholds]; `cargo llvm-cov nextest --workspace --lcov` + per-crate threshold check | Python branch+line coverage (`>= 85%` line, `>= 71%` branch, `>= 90%` line on `extensions/sqlspec/driver` and `native.py`) and Rust per-crate line coverage (`>= 70%` default, with `--crate-min-line` ratchet floors for the 13 crates below 70%, excluding `vertebra-test-support`). |
| `make lint-all` | Composed `lint-ts` (`biome check .` + `tsc --noEmit` + `tsc -p tsconfig.test.json`), `lint-py` (`ruff check`, `ruff format --check`, `mypy`, `pyright --threads` over `src/py/vertebra` and `tools`, `check_extras.py`, `check_package_metadata.py`), `stubtest` (fail-loud 17-extension `find_spec` & `mypy.stubtest`), and `lint-rs` (`cargo fmt --check` + `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings`) | Read-only CI lint, strict TS + Python type-check, extras/metadata parity, and fail-loud stub gate (`uv run --no-sync` on all `uv` steps; `make lint` applies auto-fixes). |
| `make docs` | `scan_public_docstrings` (`.pyi`-only `--check-overloads`) + `render_diagrams --check` + `generate_cli_docs --check` + `zensical build --clean` + `postbuild` + `verify_docs_artifacts` | Docstring/CLI parity, Zensical build, `llms.txt`, and `<= 120 KB` / `<= 14` TOC HTML bounds. |
| `make check` | `dev` + `lint` + `rs-test` + `ts-test` + `coverage` | Full release verification gate (single `stubtest` and single `pytest` run). |

## 3. CI Matrix (`.github/workflows/ci.yml`, `ci-full.yml` & `security.yml`)

[`.github/workflows/ci.yml`](../../../../.github/workflows/ci.yml)[^src-ci-yml] runs on `main` pushes, pull requests, and `workflow_dispatch`. `changes` (`dorny/paths-filter`) classifies diffs into `python`, `rust`, `typescript`, `packaging`, `metadata`, `docs`, `ci`, `db_core`, and per-engine keys (`db_postgres`, `db_mysql`, `db_mssql`, `db_oracle`, `db_redis_valkey`, `db_mongodb`, `db_duckdb_sqlite`). When `metadata` matches (including `README.md`, companion `README.md` files, package `pyproject.toml`, or `check_package_metadata.py`), `changes` runs `python3 tools/scripts/check_package_metadata.py` directly instead of triggering Python or packaging jobs. On `main` pushes, build, test, and wheel jobs follow those same path filters, while `all_dbs` expands to the full database conformance set (and PostgreSQL `14` and `19`) when any `db_*` filter or `ci` matches (`workflow_dispatch` runs everything). [`.github/workflows/ci-full.yml`](../../../../.github/workflows/ci-full.yml)[^src-ci-full-yml] holds the full Python `3.12`–`3.15t`, PostgreSQL `14`–`19`, 22-row `db-conformance-full` (including `cockroachdb` on Python `3.12`), `test-rust-macos`, `test-windows`, and opt-in `live-cloud-verification` (`run_live_cloud` dispatch input running `pytest -m "live_cloud or live_gcp" -rs -v`) matrix triggered on demand (`workflow_dispatch` or `full-ci`/`macos`/`windows` PR labels). [`.github/workflows/security.yml`](../../../../.github/workflows/security.yml)[^src-security-yml] scopes `zizmor` push/PR runs to `.github/**` (plus weekly schedule and `workflow_dispatch`).

| Job | Runs When | Command | Matrix |
|---|---|---|---|
| `lint-ts` | `typescript` or `ci` | `bun install --frozen-lockfile`, `make lint-ts` (`biome check .`, `tsc --noEmit`, `tsc -p tsconfig.test.json`) | `ubuntu-slim` |
| `build-ts` | `typescript`, `python`, `rust`, `packaging`, or `ci` | `bun run build`, uploaded as `ts-bundle` | `ubuntu-slim` |
| `lint-python` | `python`, `rust`, or `ci` | `uv sync --frozen --no-install-local --all-extras --group dev --group polars`, `make lint-py` | `ubuntu-latest` |
| `lint-rust` | `rust` or `ci` | `make lint-rs` (`cargo fmt --all -- --check`, workspace Clippy with `-D warnings`) | `ubuntu-latest` |
| `test-typescript` | `typescript` or `ci`, after `build-ts` | `make ts-coverage` (`bun run test:coverage` with `lines >= 85`, `branches >= 80`) against `ts-bundle` | `ubuntu-slim` |
| `build-docs` | `docs` or `ci` | `uv sync --frozen --no-install-project --only-group doc`, `make docs` | `ubuntu-slim` |
| `build-native-canary` | `python`, `rust`, `packaging`, or `ci`, after `build-ts` and lint | Restores cached `dev-wheels-Linux-py3.14-<rust_hash>` when available, or builds via `build_ci_wheels.py build --profile dev --with-server --sdists`, runs 17-extension `mypy.stubtest`, uploads `ci-wheels-3.14` | Python `3.14` (`ubuntu-latest`) |
| `canary-python` | `python`, `rust`, or `ci`, after `build-native-canary` | Unit and integration stages append coverage before `coverage combine --append` (when shards remain) + `check_coverage_thresholds.py` + `tools.benchmarks.sqlspec_micro --check` plus `src/py/tests/integration/{server,agent,framework,db,extensions,embeddings}` | Python `3.14` (`ubuntu-latest`) |
| `build-native-matrix` | `python`, `rust`, `packaging`, or `ci`, after `canary-python` | Restores cached `dev-wheels-Linux-py<ver>-<rust_hash>` or builds `build_ci_wheels.py build --profile dev --with-server`, runs `stubtest`, uploads `ci-wheels-<ver>` | Python `3.12`, `3.14t` (`ubuntu-latest`) |
| `test-python-matrix` | `python`, `rust`, or `ci`, after `build-native-matrix` | `pytest -n auto --dist loadscope src/py/tests/unit -m "not repo_meta"` plus `src/py/tests/integration/{server,agent,framework}` and `integration/{db,extensions,embeddings}` (coverage and `sqlspec_micro --check` run once in `canary-python`) | Python `3.12`, `3.14t` (`ubuntu-latest`) |
| `verify-wheels` | `packaging`, `rust`, or `ci`, after `build-native-canary` | `build_ci_wheels.py verify --wheel-dir dist/wheels --sdist-dir dist/sdist` | `ubuntu-latest` |
| `test-rust` | `rust` or `ci`, after `lint-rust` and `canary-python` | Windows `cargo check` (`x86_64-pc-windows-msvc`), `make rs-coverage` (`cargo llvm-cov nextest --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server` with cached `target/llvm-cov-target`), doc tests, and non-`http3` check | `ubuntu-latest` |
| `postgres-conformance` | `db_core`, `db_postgres`, or `ci`, after `canary-python` | `test_driver_conformance.py`, live replication/feature/deadline suites, and `test_postgres_queue_live.py` with `VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS=1` | PG `19` on PRs (`14`, `19` on `main`/dispatch; `14`–`19` in `ci-full.yml`) |
| `test-db-conformance` | `db_core`, matching `db_<engine>`, `ci`, or any `db_*` on `main`, after `canary-python` | `make db-conformance ENGINE=<engine> VERSION=<version>` with zero-skip `ConformanceGate`, `ServiceVersionMatrix`, and `.github/actions/dump-docker-diagnostics` on failure | Per-engine PR rows (`duckdb`, `sqlite`, `mysql` `8.4`, `mariadb` `11.8`, `mssql` `2025`, `redis`, `valkey`, `mongodb` pinned to `mongo:9.0` in `src/py/tests/integration/conftest.py`) on `3.14`; Db2, Sybase, CockroachDB, and multi-version/3.14t matrix in `ci-full.yml` (`db-conformance-full`) |
| `conformance-oracle` | `run_oracle`, after the canary | `make db-conformance ENGINE=oracle VERSION=23ai` | Python `3.14` with core, server and Oracle wheels |
| `ci-required` | Always, after all check jobs | Single summary check aggregating lint, canary, matrix, Rust, docs, wheel verification, and DB conformance | `ubuntu-slim` |
| `cleanup-artifacts` | Always, after jobs reading artifacts | Deletes `ts-bundle`, `ci-wheels-*`, and `ci-sdists-*` for the run | `ubuntu-slim` |

Three rules keep CI predictable and fast:

- **Status check on dependent jobs**: Stage 1 and Stage 2 jobs tolerate skipped upstream lint or build jobs by writing `!cancelled() && needs.<upstream>.result == 'success'` (or `in ('success', 'skipped')`) ahead of their path conditions.
- **Dev wheel cache and `.venv` cache**: `build-native-canary` and `build-native-matrix` key prebuilt dev wheels on `dev-wheels-<os>-py<ver>-<hash(src/rs/**, pyproject.toml, uv.lock)>` so pure-Python PRs reuse compiled Rust wheels without rebuilding Cargo. Python jobs cache `.venv` by OS, Python version, and `uv.lock` hash instead of duplicating `setup-uv` package caches. Static AST, docstring, import-boundary, and metadata tests carry `@pytest.mark.repo_meta` so they run once on the `3.14` canary and skip on `3.12` and `3.14t`.
- **Keep-alive assertions**: the outbound HTTP client returns a connection to its pool from a background task after the response body ends. On a busy runner, a request sent right after the previous one can open a second connection. Keep-alive tests send several sequential requests and assert that fewer connections than requests were opened; they never assert an exact connection count for more than one request.

## 4. Python Unit Test Layout

Unit tests under `src/py/tests/unit/` follow a mirrored `tests/unit/<pkg>/test_<module>.py` layout matching `src/py/vertebra/<pkg>/<module>.py`, with an `__init__.py` in every package directory so pytest never shadows host packages (`django`, `flask`, `litestar`) or duplicate module basenames.

| Path | Role |
|---|---|
| `src/py/tests/_support/` | Protocol-verified shared test doubles (`sql.py`, `sql_adapters/{bigquery,mssql,mysql,oracle,spanner}.py`, `broker.py`, `http.py`, `storage.py`, `resp_server.py`) and canonical `settle(mode, value)` / `enter_context(mode, cm)` helpers[^src-support-doubles]. |
| `src/py/tests/unit/agent/{a2a,acp,bots,bridges,classifiers,core,gcp,mcp,mcp/core,providers,ui,workflow}/` | Mirrored agent runtime, bots, classifiers, confirmation, controller, GCP hooks, session, workflow, provider, A2A, bridge, UI, and MCP suites (including `mcp/test_proxy.py` branch coverage). |
| `src/py/tests/unit/framework/`, `framework/security/` | Framework app, routing, DI, params, split queue backend suites (`test_queue_backends_{sql,resp,shm_memory}.py`), `test_channels.py`, stores, HTMX, Vite, and security (`config`, `csrf`, `jwt`, `oidc`, `plugin`, `principal`, `rate_limit`, `surface`) suites. |
| `src/py/tests/unit/{server,ffi,telemetry,storage,cache,cli,embeddings,testing,utils,wasm}/` | Mirrored server dispatch/worker/platform/hotpath, FFI, telemetry (`test_logger.py`, `test_otel.py` covering trace context, span rings, pool, event-loop, DB propagation, and GenAI recorders[^src-telemetry-otel-tests], `test_plugin.py`), storage, cache, CLI, embeddings, split testing client suites (`test_client_{http,realtime,di_overrides}.py`, `test_coverage_thresholds.py`), utility, and WebAssembly suites. |
| `src/py/tests/unit/build/{codegen,packaging}/` | Bundler, codegen (`watch`, `procedures`), standalone/onefile, sidecar, `test_build_server_binary.py`, and extension-wheel packaging suites. |
| `src/py/tests/unit/db/adapters/<engine>/`, `db/{driver,dialer,dbapi}/` | Per-engine database suites (`postgres`, split `oracle/test_driver_{core,leases_and_pool,sessionless_and_context}.py`, `spanner`, `mysql`, `mssql`, `sqlite`, `duckdb`, `bigquery`, `datafusion`, `databricks`, `db2`, `mongodb`, `sybase`, `redis_valkey`), core driver/dialer/DB-API matrices, [`test_optional_driver_wheels.py`](../../../../src/py/tests/unit/db/test_optional_driver_wheels.py)[^src-optional-driver-wheels-tests], and `_pipeline_contract.py`[^src-db-pipeline-contract]. |
| `src/py/tests/unit/extensions/<package>/` | Package-mirrored extension suites (`sqlspec/` with sync/async `mode` fixture in `conftest.py`, [`test_native_sqlspec_plugin.py`](../../../../src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py)[^src-native-sqlspec-plugin-tests], [`test_property_equivalence.py`](../../../../src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py)[^src-sqlspec-property-tests], `sqlspec/adapters/` with consolidated [`test_adapter_contract.py`](../../../../src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py)[^src-sqlspec-adapter-contract-tests] covering `AdapterContractCase` and `EventStoreContractExpectation` across all 12 engines, `sqlalchemy/`, `alchemy/`, `broker/`, `django/`, `fastapi/`, `flask/`, `starlette/`, `litestar/`, `web/`, `grpc/`, `apex/`), plus shared `_asgi_extension_contract.py`. |
| `unit/test_{typing,freethreaded_gil,conftest_shm_cleanup}.py` | Cross-cutting Python typing contract, free-threaded GIL, and shared-memory cleanup suites. |

Sync and async twin tests with identical assertions parametrize over `mode` (`"sync"`, `"async"`) and resolve results via canonical `settle(mode, value)` and `enter_context(mode, cm)` from [`src/py/tests/_support/__init__.py`](../../../../src/py/tests/_support/__init__.py)[^src-support-doubles] instead of duplicating test bodies. Shared test doubles live in `src/py/tests/_support/` rather than importing another `test_*.py` file or scattering per-package `_doubles.py` clones. Wheel and dependency-group boundaries live in [`test_optional_driver_wheels.py`](../../../../src/py/tests/unit/db/test_optional_driver_wheels.py)[^src-optional-driver-wheels-tests], while Ruff `TID251` rules in [`pyproject.toml`](../../../../pyproject.toml)[^src-pyproject-toml] enforce banned internal imports.

## 5. Suite Inventory, Shared-Memory Hygiene & Boundary Evidence

The storage concurrency test runs 200 token and object-store workers. Limit only the calls into the local IAM double, which creates a thread per connection. A burst can exceed the host listen backlog even when `request_queue_size` is higher. Wait for the task group and verify every expected signature before checking loop lag [^storage-burst].

- **Python**: `src/py/tests/unit/` mirrors `src/py/vertebra/` 1:1 with `__init__.py`.
  - Server and storage suites cover hotpaths and free-threaded sharding[^src-tests-unit-server-hotpath-py], core ranges, Arrow streaming, and bulk checksums[^src-storage-core-tests][^src-storage-arrow-tests][^src-storage-bulk-tests].
  - Database suites cover drivers, channels, dialers, unified SQL contracts, registry resolution, capabilities, and core/server/companion wheel isolation[^src-db-channels-dialers-tests][^src-framework-channels-tests][^src-db-unified-contracts-tests][^src-db-capabilities-purity-tests][^src-db-registry-tests][^src-optional-driver-wheels-tests].
  - Engine suites cover Oracle adapters, context, notify, and queues[^src-oracle-adapter-tests][^src-oracle-notify-tests][^src-oracle-queue-tests], SQLite `RETURNING`[^src-sqlite-returning-tests], DuckDB drivers and Arrow cursor retention[^src-duckdb-driver-tests][^src-storage-cursor-view-tests], DataFusion[^src-datafusion-tests], and loopback `resp3_server` Redis/Valkey tests[^src-support-resp-server].
  - PostgreSQL suites cover transactions, COPY, Arrow streams, listeners, notify sources, RLS, ChangeFeed CDC spill/replay, and Criterion benches[^src-postgres-transaction-tests][^src-postgres-copy-tests][^src-postgres-arrow-streams-tests][^src-postgres-notify-tests][^src-pg-dataplane-tests][^src-postgres-change-stream-tests][^src-postgres-native-bench-rs].
  - Framework and extension suites cover queue workers, split queue backends (`test_queue_backends_{sql,resp,shm_memory}.py`), SQLAlchemy `+vtb` dialects, SQLSpec stacks, consolidated engine-parametrized SQLSpec adapter contracts (`AdapterContractCase` + `EventStoreContractExpectation`), `hypothesis` equivalence tests, native `SQLSpecPlugin` Litestar isolation, `SyncBrokerPool` proxies, Alchemy cache regions, and BigQuery/Spanner stacks[^src-queue-worker-scheduler-tests][^src-queue-backends-sql-tests][^src-sqlalchemy-dialect-tests][^src-sqlspec-stack-tests][^src-sqlspec-adapter-contract-tests][^src-sqlspec-property-tests][^src-native-sqlspec-plugin-tests][^src-broker-proxy-tests][^src-ext-cache-tests][^src-bigquery-stack-regressions][^src-spanner-stack-regressions].
  - Agent and MCP suites cover core dispatch, protocol sessions, SSE, skills, UI extensions, registry, and provider regressions[^src-tests-unit-agent-mcp-core-py][^src-tests-unit-agent-mcp-sessions-py][^src-tests-unit-agent-mcp-skills-py][^src-agent-mcp-registry-py][^src-provider-regressions][^src-provider-schema-regressions][^src-provider-snapshot-regressions].
  - Opt-in live cloud and CockroachDB suites use registered `live_cloud`, `live_gcp`, and `live_cockroachdb` markers in [`pyproject.toml`](../../../../pyproject.toml)[^src-pyproject-toml] so default offline CI skips live endpoints while still running unmarked env-resolver unit tests: live Google Cloud embeddings (`src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` behind `VERTEBRA_LIVE_GCP_EMBEDDINGS=1`, included in `ci.yml` and `ci-full.yml`)[^src-gcp-embeddings-live], live agent provider and Decisions suites (`src/py/tests/integration/agent/test_providers_live.py` and `src/py/tests/integration/agent/test_decisions_live.py`), CockroachDB containers (`test_cockroachdb_live.py` with `vtb_cockroachdb_config`, `--cluster=<id>`, `SAVEPOINT cockroach_restart`, and `RESET ALL` pooling under `make db-conformance ENGINE=cockroachdb`)[^src-cockroachdb-live], Cloud SQL (`:3307`), AlloyDB (`:5433`), BigQuery, and Spanner/Spangres (`test_gcp_cloud_db_live.py`)[^src-gcp-cloud-db-live], and AWS RDS/Aurora DSQL SigV4, Azure Entra/`FEDAUTH`, and SQL Server `[MC-SQLR]` named instances (`test_multicloud_and_named_instance_live.py`)[^src-multicloud-live].
- **Rust & TypeScript**: 17 consolidated Cargo integration binaries across the workspace sharing [`vertebra-test-support`](../../../../src/rs/vertebra-test-support/src/lib.rs)[^src-rust-test-support] (including `vertebra-core`, `vertebra-http`, `vertebra-storage`[^src-storage-native-tests], and `vertebra-db`[^src-storage-shm-tests]) plus inline `proptest` wire checks in `vertebra-core::wire_proptests`; Vitest suites in [`tests/agent/mcp.test.ts`](../../../../src/ts/vertebra-client/tests/agent/mcp.test.ts)[^src-ts-tests-agent-mcp-ts] (with sibling `a2a.test.ts`, `stream.test.ts`, and `workflow.test.ts`), [`tests/react.test.ts`](../../../../src/ts/vertebra-client/tests/react.test.ts)[^src-ts-tests-react-ts] (with sibling `vue.test.ts` and `svelte.test.ts`), [`tests/angular.test.ts`](../../../../src/ts/vertebra-client/tests/angular.test.ts)[^src-ts-tests-angular-ts] (with sibling `htmx.test.ts` and `vite.test.ts`), and sibling client modules; and zero-skip cross-engine SQL/Arrow conformance in [`test_driver_conformance.py`](../../../../src/py/tests/integration/db/test_driver_conformance.py)[^src-db-conformance].
- **Vitest environments & coverage**: TypeScript suites default to the `node` environment configured in [`vitest.config.ts`](../../../../src/ts/vertebra-client/vitest.config.ts)[^src-vitest-config] (`@vitest/coverage-v8`, `lines: 85`, `branches: 80`, with `!**/coverage` excluded in `biome.json`). A file that needs a DOM opts in with a first-line `// @vitest-environment jsdom` comment, as [`tests/webmcp.jsdom.test.ts`](../../../../src/ts/vertebra-client/tests/webmcp.jsdom.test.ts)[^src-ts-tests-webmcp-jsdom-ts] does with the `jsdom` dev dependency. jsdom supplies `location` and `document.cookie`, while `AbortController`, `Request`, and `fetch` stay Node's, so jsdom-realm signals come from `globalThis.jsdom.window.AbortController`.
- **Async Runner & SHM Hygiene**: [`conftest.py`](../../../../src/py/tests/conftest.py)[^src-tests-conftest-py] drives async tests and fixtures via `asyncio.Runner(loop_factory=create_event_loop)` with `-p no:anyio` and generates `test-<uuid8>` SHM names. An xdist worker (`PYTEST_XDIST_WORKER` set) removes only the names `shm_name` handed out in that test. A single-process run sweeps `/dev/shm/{test-*,vtb-*,*vertebra*}` after each test, and the controller sweeps once at session end. Use targeted `cargo test -p <crate>` during parallel runs to avoid `make rs-test` SHM sweeps. Limitation: two separate `pytest` commands running at the same time each act as a controller and can remove each other's segments, so run them one after the other or use one command with `-n`.

## 6. In-Process Test Clients (`vertebra.testing`)

[`SyncTestClient` and `AsyncTestClient`](../../../../src/py/vertebra/testing/_common.py)[^src-testing-client-py] run full request lifecycles in process without binding a socket:

- **Mounted sub-app dispatch**: [`_mounts.py`](../../../../src/py/vertebra/testing/_mounts.py)[^src-testing-mounts-py] compiles declared mounts (`compile_test_mounts()`) and selects the matching target using longest segment-boundary prefix resolution (`resolve_test_mount()`). The client resolves routes and mounts through the same native PyO3 `Router` the worker uses, so both pick the same target. Mount dispatch supports nested `Vertebra` applications, ASGI and WSGI sub-apps, and lazy `"module:attr"` or `"module:factory()"` targets. `MountLifespanManager` starts compiled `Vertebra` and ASGI mount lifespans on client entry and shuts them down in reverse LIFO order on exit (unwinding already-started mounts on failure). Requests routed to mounted sub-apps keep client cookie jar persistence (`Cookie` and `Set-Cookie`) and outer middleware execution parity. With `proxy_headers_config`, HTTP requests pass through `ProxyHeadersMiddleware` and mounts receive the resolved scheme, `Host`, and client; `_apply_trusted_proxy_headers` gives every WebSocket handshake (native route, ASGI mount, or RSGI mount) the same view through `ProxyHeadersMiddleware.resolve`, matching what the server applies before an upgrade, including the stripping of an untrusted peer's proxy headers.
- **WebSocket sessions (`websocket_connect`)**: [`_websocket.py`](../../../../src/py/vertebra/testing/_websocket.py)[^src-testing-websocket-py] backs `SyncTestClient.websocket_connect(...)` (`SyncWebSocketTestSession`) and `AsyncTestClient.websocket_connect(...)` (`AsyncWebSocketTestSession`) over recursively resolved mounted ASGI and RSGI WebSocket targets (`resolve_websocket_mount()`). HTTP upgrade denials and unmatched routes raise `WebSocketDenialError` (a `WebSocketDisconnect` subclass exposing `status_code`, `response`, `headers`, and `body`, while recording `Set-Cookie` headers in the client cookie jar). Pre-accept and post-accept server closures raise `WebSocketDisconnect` while preserving application and protocol close codes including `4401`, `4403`, and `1013`. The client calls a mounted ASGI callable with an ASGI 3.0 `websocket` scope and wraps a mounted RSGI app in the server's `RsgiWebSocketApp`[^src-server-rsgi-websocket-py], so RSGI apps get the same RSGI 1.6 `ws` scope and WebSocket protocol as under the server; native WebSocket routes match before mounts and run through `WebSocketRouteApp`, and the Rust ingress bridges are not involved. Tests cover `LiveStatePlugin`[^src-live-state-plugin] registration, a `LiveStatePlugin` app nested under a parent `Vertebra` mount (ticket and socket under the accumulated root; a reused ticket and a ticket issued by the same mount instance at another root both denied with `401`), native-route precedence (a native `GET` route under an ASGI or RSGI mount prefix serves HTTP while the mount receives the WebSocket with the stripped path), and RSGI mounts at a prefix, nested under a `Vertebra` mount, at the root, and shadowing a shorter ASGI mount (scope fields, text and binary echo, close code `4001`, `close(401)` before accept denied with `401`, and an unaccepted socket denied with `403`). The worker bridge test drives the same RSGI app through `AsgiWebSocketRegistry`, a registry test pins `blocked_prefixes` (a WSGI prefix shadowing a shorter ASGI mount answers `404` on segment boundaries), and a worker test builds the registry through `Worker._build_asgi_websocket_registry` from real mount runners to confirm RSGI and ASGI mounts accept the upgrade while a path under a WSGI mount gets `404`. A WebSocket URL gets `404` when no native WebSocket route matches and no ASGI or RSGI mount covers it, or when the longest matching mount is WSGI.
- **Ingress realtime transport (`realtime_transport="ingress"`)**: inside the client context, [`IngressRealtimeHarness`](../../../../src/py/vertebra/testing/_ingress.py)[^src-testing-ingress-py] binds itself as the ingress sink of every LiveState mount that is not at the root, so ticket grants land in an `IngressGrantTable` with the ingress expiry, size, duplicate, and capacity rules. LiveState paths match before native routes and mounts, as the Rust ingress claims them first. Each upgrade runs the Python `admit_upgrade` port, then the open, frame, recheck, and close operations go to a real `RealtimeConnections` as the bytes `RealtimeOp::encode` produces. Opening is all or nothing: if any mount fails to attach, every mount is detached and gets its server sink back. In ingress mode `websocket_connect()` and `recheck_realtime_sockets()` raise `RuntimeError` outside the client context. Backpressure follows `run_realtime_connection`: the session holds at most `SOCKET_QUEUE_DEPTH` (64, `realtime.rs`) unread frames through `max_unread_frames`, after which the socket's sends wait for the test to receive; room publications then buffer up to `ROOM_BROADCAST_CAPACITY` (1024, `DEFAULT_BROADCAST_CAPACITY` in `pubsub.rs`), and one more lags the socket, which closes `1013` after the queued frames. Sockets close with the ingress codes (`1003`, `1007`, `1008`, `1012`, `1013`, and `1001` at client exit). `recheck_realtime_sockets()` runs one recheck pass, and neither a recheck nor client exit waits on a socket whose queue is full. A publication from another thread or event loop reaches the harness loop through `call_soon_threadsafe`, and a test records the delivery thread to pin it. The shared vector file[^src-realtime-admission-vectors] runs in `src/py/tests/unit/testing/test_ingress_admission.py` against the Python port and in `realtime::tests::admission_vectors` against the Rust `admit_upgrade`.
- **Live server helpers**: [`src/py/tests/integration/server/conftest.py`](../../../../src/py/tests/integration/server/conftest.py)[^src-integration-server-conftest] holds the shared `vtb run` and raw HTTP helpers (`launch_vertebra_server`, the `live_vertebra_server` fixture over `embedded` and `shm`, `spawn_vtb_run`, `serve_vtb_run`, `http_request`, `http_get`); server integration modules import them instead of defining their own.
- **Mounted streams and SSE**: Streamed and SSE responses from mounted ASGI apps (multi-chunk `more_body`) and nested `Vertebra` apps are buffered into `TestResponse`, so `iter_sse()` returns every event. The client waits for the mounted app to finish, so tests use finite streams.

## Protocol and browser verification

- Run `npx --yes @modelcontextprotocol/conformance@0.2.0-alpha.12 server --url "$VERTEBRA_MCP_TEST_URL" --requirements 2026-07-28` against the native listener for `src/py/tests/integration/agent/mcp_conformance_app.py`. The frozen scored set reports 118 successful checks, zero failures, and two warnings. `input-required-result-missing-input-response` and `input-required-result-ignore-extra-params` send a response without the server-issued signed state. The native endpoint rejects it. Record the unscored extension and pending fixture results separately. In particular this native fixture does not advertise the Tasks extension or its named fixture tools. [Pinned conformance runner](https://github.com/modelcontextprotocol/conformance/tree/96a6f9478b7f2e125cf0360a213383cf57533893)
- The pinned runner's Python and TypeScript client lane passes `tools_call` on 2026-07-28 and 2025-11-25, `sep-2322-client-request-state`, the three HTTP header cases, and `json-schema-ref-no-deref`. The post-release `json-schema-2020-12-preservation` case also passes. The 2026-07-28 standard-header runs skip the two session initialization checks. Official OAuth profiles are outside this lane. Signed Python grant and issuer behavior has local fixture evidence. [Pinned conformance runner](https://github.com/modelcontextprotocol/conformance/tree/96a6f9478b7f2e125cf0360a213383cf57533893)
- Reproduce the version warning with the pinned `client --command "$MCP_CLIENT_DRIVER" --scenario request-metadata --spec-version 2026-07-28`. The fixture rejects the first stateless `discover()` using `-32022` while listing the rejected 2026-07-28 revision as its sole supported version. Both clients surface the error. Catch it in the driver and explicitly repeat `discover()` with the same instance to observe eight checks passing. The default driver records seven successes and a warning, and the child exits with status 1. Keep the SDK behavior visible when reporting this result. [Versioning contract](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning)


- Browser verification covers real WebAuthn register/assert in Chromium, Firefox SPA navigation and reload, and both isolation modes in Chrome through Vite `vtb dev` and native `vtb run`. Apple arm64 Tauri verifies the bundled SPA, offline sidecar cold and warm launches, bearer refresh and ticket-authenticated LiveState. Cross-target Tauri verification is separate from host verification. [Native webview guide](../../../../docs/usage/native-webview.md)

[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-tools-scripts-setup-env-sh]: `tools/scripts/setup-env.sh` — Repository tooling module (tools/scripts/setup-env.sh).
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-cargo-toml]: `src/rs/Cargo.toml` — Rust crate manifest (src/rs/Cargo.toml).
[^src-tests-conftest-py]: `src/py/tests/conftest.py` — Python implementation module (src/py/tests/conftest.py).
[^src-package-json]: `src/ts/vertebra-client/package.json` — TypeScript package manifest (src/ts/vertebra-client/package.json).
[^src-ci-yml]: `.github/workflows/ci.yml` — GitHub Actions workflow (ci.yml).
[^src-ci-full-yml]: `.github/workflows/ci-full.yml` — GitHub Actions full matrix workflow (ci-full.yml).
[^src-security-yml]: `.github/workflows/security.yml` — GitHub Actions security analysis workflow (security.yml).
[^src-db-conformance]: `src/py/tests/integration/db/test_driver_conformance.py` — Parameterized database contract and environment readiness gates.
[^src-storage-core-tests]: `src/py/tests/unit/storage/test_storage_core_and_ranges.py` — Native storage core CRUD, ranges, conditions, and atomic rename tests.
[^src-storage-arrow-tests]: `src/py/tests/unit/storage/test_storage_arrow_and_streaming.py` — Native storage Arrow, Parquet, IPC streaming, and buffered reader/writer tests.
[^src-storage-bulk-tests]: `src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py` — Native storage bulk transfers, multipart uploads, checksums, and backend tests.
[^src-storage-native-tests]: `src/rs/vertebra-storage/tests/it/main.rs` — Native streaming and normalized S3/B2 multipart tests.
[^src-storage-shm-tests]: `src/rs/vertebra-db/src/arrow_shm.rs` — Named Arrow allocation rejection tests.
[^src-storage-cursor-view-tests]: `src/py/tests/unit/db/test_arrow.py` — Retained native ArrowCursor views and Arrow SHM zero-copy tests.
[^src-duckdb-driver-tests]: `src/py/tests/unit/db/adapters/duckdb/test_driver.py` — DuckDB native driver, bootstrap, and Arrow SHM streaming tests.
[^src-support-resp-server]: `src/py/tests/_support/resp_server.py::resp3_server` — Loopback RESP3 server fixture for Redis and Valkey unit tests.
[^src-tests-unit-server-hotpath-py]: `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` — Server hot-path batch dispatch and free-threaded sharding tests.
[^src-ts-tests-agent-mcp-ts]: `src/ts/vertebra-client/tests/agent/mcp.test.ts` — TypeScript Vitest suites for MCP, A2A, agent stream, and workflow client modules.
[^src-ts-tests-webmcp-jsdom-ts]: `src/ts/vertebra-client/tests/webmcp.jsdom.test.ts` — jsdom-environment WebMCP confirmation round trips with jsdom-realm AbortSignals.
[^src-ts-tests-react-ts]: `src/ts/vertebra-client/tests/react.test.ts` — Behavioral Vitest suites for React, Vue, and Svelte adapters.
[^src-ts-tests-angular-ts]: `src/ts/vertebra-client/tests/angular.test.ts` — Behavioral Vitest suites for Angular, HTMX, and Vite adapters.
[^src-tests-unit-agent-mcp-core-py]: `src/py/tests/unit/agent/mcp/core/test_lifecycle.py` — MCPCore lifecycle, HTTP, tools, streams, resources, subscriptions, tasks, and skills unit suites under `src/py/tests/unit/agent/mcp/core/`.
[^src-tests-unit-agent-mcp-sessions-py]: `src/py/tests/unit/agent/mcp/test_sessions.py` — MCP session stores, protocol negotiation, routes, registry, and stdio unit suites under `src/py/tests/unit/agent/mcp/`.
[^src-tests-unit-agent-mcp-skills-py]: `src/py/tests/unit/agent/mcp/test_skills.py` — MCP notifications, resource subscriptions, skills, UI extensions, and WebMCP suite.
[^src-agent-mcp-registry-py]: `src/py/vertebra/agent/mcp/registry/core.py` — Unified ToolRegistry implementation.
[^src-sqlalchemy-dialect-tests]: `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py` — SQLAlchemy 2.1 +vtb dialects, native cursors, and PEP 249 DBAPI tests.
[^src-sqlspec-stack-tests]: `src/py/tests/unit/extensions/sqlspec/test_stacks.py` — SQLSpec StatementStack execution tests.
[^src-broker-proxy-tests]: `src/py/tests/unit/extensions/sqlalchemy/test_pool.py` — SyncBrokerPool and AsyncBrokerPool isolation tests.
[^src-ext-cache-tests]: `src/py/tests/unit/extensions/alchemy/test_cache.py` — Alchemy cache regions unit tests.
[^src-bigquery-stack-regressions]: `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py` — Actual BigQuery driver stack execution over loopback REST.
[^src-spanner-stack-regressions]: `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py` — Actual Spanner driver stack execution over external client ports.
[^src-verify-wheels]: `tools/scripts/verify_wheels.py` — Table-driven companion and standalone wheel isolation verifier.
[^src-pg-dataplane-tests]: `src/py/tests/unit/db/test_rls.py` — PostgreSQL and Oracle RLS tenant predicate and session GUC unit tests.
[^src-postgres-change-stream-tests]: `src/py/tests/unit/db/adapters/postgres/test_change_stream.py` — PostgreSQL ChangeFeed CDC spill, Parquet flush, and replay continuity unit tests.
[^src-datafusion-tests]: `src/py/tests/unit/db/adapters/datafusion/test_datafusion.py` — Embedded DataFusion engine, object store parquet, and memfd SHM unit tests.
[^src-postgres-native-bench-rs]: `src/rs/vertebra-postgres/benches/postgres_native.rs` — PostgreSQL native Criterion benchmarks verified offline in test mode.
[^src-provider-regressions]: `src/py/tests/unit/db/adapters/spanner/test_tools.py` — Native provider ownership, lazy resolution, policy and driver error regressions.
[^src-provider-schema-regressions]: `src/py/tests/unit/agent/test_tools.py` — Neutral provider schema and validation boundaries.
[^src-provider-snapshot-regressions]: `src/py/tests/unit/agent/test_confirmation.py` — Approval binding and nested invocation ownership across controlled suspension.
[^src-db-channels-dialers-tests]: `src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py` — Cloud SQL and AlloyDB zero-sidecar mTLS dialer tests.
[^src-framework-channels-tests]: `src/py/tests/unit/framework/test_channels.py` — Engine-neutral ChannelBus fan-out, replay, notification, and change-source pump tests.
[^src-db-unified-contracts-tests]: `src/py/tests/unit/db/driver/test_contracts.py` — Unified SQL database driver contracts and cloud DB-API semantics tests.
[^src-db-capabilities-purity-tests]: `src/py/tests/unit/db/driver/test_capabilities.py` — Driver capability protocols and record struct tests.
[^src-db-registry-tests]: `src/py/tests/unit/db/test_registry.py` — DatabaseRegistry URL parsing, pool_key isolation, provide_driver, and shared SHM broker tests.
[^src-optional-driver-wheels-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Core, server, and companion wheel isolation and dependency-group boundary tests.
[^src-oracle-adapter-tests]: `src/py/tests/unit/db/adapters/oracle/test_driver_core.py` (with sibling `test_driver_leases_and_pool.py` and `test_driver_sessionless_and_context.py`) — Oracle driver, pool, lease, and session context unit tests.
[^src-oracle-notify-tests]: `src/py/tests/unit/db/adapters/oracle/test_notify.py` — Oracle AQ notifications, listeners, and change feed unit tests.
[^src-oracle-queue-tests]: `src/py/tests/unit/db/adapters/oracle/test_queue.py` — Oracle queue store, fencing, and extra-column unit tests.
[^src-queue-worker-scheduler-tests]: `src/py/tests/unit/framework/test_queue_worker_and_scheduler.py` — Distributed queue workers, retry/DLQ lifecycle, cron scheduler, and Django tasks tests.
[^src-queue-backends-sql-tests]: `src/py/tests/unit/framework/test_queue_backends_sql.py` (with sibling `test_queue_backends_{resp,shm_memory}.py` and `test_channels.py`) — Queue backend configuration, stores, Lua promotion, branch coverage, and channel wiring tests.
[^src-sqlite-returning-tests]: `src/py/tests/unit/db/adapters/sqlite/test_driver.py` — SQLite statement completion and transaction regressions.
[^src-postgres-transaction-tests]: `src/py/tests/unit/db/adapters/postgres/test_driver.py` — PostgreSQL transaction and affected-count regressions.
[^src-postgres-copy-tests]: `src/py/tests/unit/db/adapters/postgres/test_copy.py` — PostgreSQL native COPY protocol, binary stream, cancellation, and buffer lifecycle unit tests.
[^src-postgres-arrow-streams-tests]: `src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py` — PostgreSQL native Arrow stream unit tests.
[^src-support-doubles]: `src/py/tests/_support/__init__.py` — Protocol-verified shared test doubles (`sql.py`, `sql_adapters/`, `broker.py`, `http.py`, `storage.py`, `resp_server.py`) and canonical `settle`/`enter_context` helpers.
[^src-integration-conftest]: `src/py/tests/integration/conftest.py` — The root `conftest.py` loads `tests.integration.conformance_plugin` before worker collection so serial and xdist controllers both enforce zero-skip lanes regardless of the selected directory. Integration-only `pytest_databases` plugin loader and xdist isolation helpers.
[^src-rust-test-support]: `src/rs/vertebra-test-support/src/lib.rs` — Shared dev-only Rust test support crate for wire builders, TLS helpers, loopback servers, and `broker_pinning_suite!`.
[^src-sqlspec-property-tests]: `src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py` — Hypothesis property-equivalence tests for SQLSpec parameter rebinding, quoting, and wire encoding.
[^src-coverage-thresholds]: `tools/scripts/check_coverage_thresholds.py` — Polyglot Python JSON and Rust LCOV coverage threshold gate.
[^src-vitest-config]: `src/ts/vertebra-client/vitest.config.ts` — TypeScript Vitest V8 line and branch coverage configuration.
[^src-sqlspec-microbench]: `tools/benchmarks/sqlspec_micro.py` — SQLSpec microbenchmark regression check.
[^src-db-pipeline-contract]: `src/py/tests/unit/db/_pipeline_contract.py` — Shared cross-engine pipeline exit contract scenarios.
[^src-sqlspec-adapter-contract-tests]: `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py` (with sibling `test_adapter_stores_contract.py`) — Consolidated engine-parametrized SQLSpec adapter contract tests.
[^src-native-sqlspec-plugin-tests]: `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py` — Native `SQLSpecPlugin` lifecycle, DI, transaction, and Litestar isolation unit tests.
[^src-telemetry-otel-tests]: `src/py/tests/unit/telemetry/test_otel.py` — Telemetry trace context, span ring, pool, event-loop, and GenAI recorder tests.
[^src-postgres-notify-tests]: `src/py/tests/unit/db/adapters/postgres/test_notify.py` — PostgreSQL native LISTEN/NOTIFY, event hooks, notification source, and OAuth token refresh unit tests.
[^src-testing-client-py]: `src/py/vertebra/testing/_common.py` — In-process `SyncTestClient` and `AsyncTestClient` HTTP, mount, and WebSocket test harness.
[^src-integration-server-conftest]: `src/py/tests/integration/server/conftest.py` — Shared `vtb run` launch and raw HTTP helpers for server integration tests.
[^src-testing-mounts-py]: `src/py/vertebra/testing/_mounts.py` — In-process mounted sub-app compilation, longest-prefix resolution, and LIFO lifespan manager.
[^src-server-rsgi-websocket-py]: `src/py/vertebra/server/protocols/rsgi/websocket.py` — RSGI 1.6 WebSocket protocol served through the ASGI WebSocket session (src/py/vertebra/server/protocols/rsgi/websocket.py).
[^src-testing-websocket-py]: `src/py/vertebra/testing/_websocket.py` — In-process `SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, and `WebSocketDenialError`.
[^src-live-state-plugin]: `src/py/vertebra/framework/realtime/auth.py::LiveStatePlugin` — Init plugin mounting `LiveStateTicketMount` at app construction.
[^src-testing-ingress-py]: `src/py/vertebra/testing/_ingress.py`, `_ingress_admission.py`, and `_ingress_ops.py` — In-process ingress harness, admission port, grant table, and operation codec; tests in `src/py/tests/unit/testing/test_ingress_*.py` and `test_client_realtime_ingress.py`.
[^src-realtime-admission-vectors]: `src/rs/vertebra-http/tests/fixtures/realtime_admission.json` — Shared admission vectors for the Python port and `realtime::tests::admission_vectors` in `src/rs/vertebra-http/src/realtime.rs`.
[^postgres-env]: `Makefile::rust_test_env` — Embedded Python environment for native tests.
[^storage-burst]: `src/py/tests/unit/storage/test_gcs_token_refresh.py::test_high_concurrency_async_storage_and_token_refresh_no_gil_blocking` — Concurrent storage and bounded signing requests.
[^src-conformance-gate]: `src/py/tests/integration/conformance_gate.py::ConformanceGate` — Zero-skip multi-engine `ConformanceGate` (15 `SUPPORTED_ENGINES`) and `ServiceVersionMatrix`.
[^src-cockroachdb-live]: `src/py/tests/integration/db/test_cockroachdb_live.py` — Opt-in CockroachDB container integration suite and offline cluster-option tests.
[^src-gcp-cloud-db-live]: `src/py/tests/integration/db/test_gcp_cloud_db_live.py` — Opt-in live Cloud SQL, AlloyDB, BigQuery, and Spanner/Spangres integration suite.
[^src-multicloud-live]: `src/py/tests/integration/db/test_multicloud_and_named_instance_live.py` — Opt-in live AWS RDS/Aurora DSQL, Azure Entra/FEDAUTH, and MSSQL `[MC-SQLR]` named-instance suite.
[^src-gcp-embeddings-live]: `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` — Opt-in live Google Cloud Vertex AI, Gemini, and OIDC embeddings integration suite.
