---
type: Guide
title: "Benchmark Suite & Free-Threaded Python 3.14t/3.15t"
description: "Criterion microbenchmarks, the integrated tools.benchmarks matrix harness (HTTP/1.1, HTTP/2, HTTP/3, gRPC, standalone adapters, RustFS/Floci/Azurite fixtures), PGO tooling, dependency-group isolation, and the free-threaded Python 3.14t/3.15t gate."
status: stable
tags:
  - testing
  - benchmarks
  - free-threaded
  - python
  - rust
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-executor
    at: "2026-12-20T07:30:00Z"
    commit: f49ccab80
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:bb-executor
    at: "2026-12-18T03:00:00Z"
    commit: b2578e2d5
  - by: agent:bb-executor
    at: "2026-12-16T00:19:00Z"
    commit: 00e80cd8
  - by: agent:flow-executor
    at: "2026-12-13T16:51:29Z"
    commit: 4b09474a
  - by: agent:flow-executor
    at: "2026-12-13T16:51:29Z"
    commit: 575e35fa
  - by: agent:flow-executor
    at: "2026-12-13T16:00:29Z"
    commit: 575e35fa
  - by: agent:bb-executor
    at: "2026-12-10T01:20:00Z"
    commit: d9d180cf
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-27T21:12:00Z"
    commit: 4f64c6e5
  - by: agent:bb-executor
    at: "2026-11-21T21:30:00Z"
    commit: 06e99fbf
  - by: agent:bb-executor
    at: "2026-11-19T23:05:00Z"
    commit: a2da3e9f
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-executor
    at: "2026-11-14T18:05:00Z"
    commit: 1b191388
  - by: agent:flow-learn
    at: "2026-11-14T17:15:00Z"
    commit: 1b191388
  - by: agent:flow-setup
    at: "2026-11-13T00:25:00Z"
    commit: 18baadcd
sources:
  - id: sql-comparators
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
    title: Measured SQL driver exceptions
  - id: ft-ci
    resource: repo:.github/workflows/ci.yml
    title: Free-threaded compiler flags and dependency groups
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
  - id: src-tools-benchmarks-cli-py
    resource: repo:tools/benchmarks/cli.py
    title: "Repository tooling module (tools/benchmarks/cli.py)"
  - id: src-tools-benchmarks-micro-py
    resource: repo:tools/benchmarks/micro.py
    title: "Python hot-path microbenchmark harness and import latency measurements"
  - id: src-tools-benchmarks-drivers-py
    resource: repo:tools/benchmarks/drivers.py
    title: "Unified closed-loop and open-loop load-generator drivers (oha, h2load, ghz, k6)"
  - id: src-tools-benchmarks-fixtures-py
    resource: repo:tools/benchmarks/fixtures.py
    title: "Container fixture specs (RustFS, Floci, Azurite, SQL, cache) and storage config builders"
  - id: src-tools-benchmarks-runner-py
    resource: repo:tools/benchmarks/runner.py
    title: "Repository tooling module (tools/benchmarks/runner.py)"
  - id: src-tools-benchmarks-scenarios-py
    resource: repo:tools/benchmarks/scenarios.py
    title: "Repository tooling module (tools/benchmarks/scenarios.py)"
  - id: src-tools-benchmarks-targets-py
    resource: repo:tools/benchmarks/targets.py
    title: "Repository tooling module (tools/benchmarks/targets.py)"
  - id: src-tools-benchmarks-store-py
    resource: repo:tools/benchmarks/store.py
    title: "Repository tooling module (tools/benchmarks/store.py)"
  - id: src-tools-benchmarks-reports-py
    resource: repo:tools/benchmarks/reports.py
    title: "Click and ANSI table report rendering (tools/benchmarks/reports.py)"
  - id: src-tools-benchmarks-postgres-py
    resource: repo:tools/benchmarks/postgres.py
    title: "PostgreSQL comparative benchmark capture and comparator CLI"
  - id: src-tools-benchmarks-adapters-base-py
    resource: repo:tools/benchmarks/adapters/base.py
    title: "Shared standalone adapter comparator contract, schema_version=1, and driver_mode stratification"
  - id: src-tools-benchmarks-adapters-sql-py
    resource: repo:tools/benchmarks/adapters/sql/__init__.py
    title: "Standalone SQL and ORM adapter comparators (PostgreSQL, SQLite, DuckDB, MySQL, Oracle, MSSQL, Spanner, BigQuery, SQLAlchemy, SQLSpec, Advanced Alchemy)"
  - id: src-tools-benchmarks-adapters-cache-py
    resource: repo:tools/benchmarks/adapters/cache.py
    title: "Standalone Redis and Valkey cache comparators"
  - id: src-tools-benchmarks-adapters-storage-py
    resource: repo:tools/benchmarks/adapters/storage.py
    title: "Standalone ObjectStore storage comparators across Memory, Local, RustFS, Floci, and Azurite"
  - id: src-tools-benchmarks-data-backend-py
    resource: repo:tools/benchmarks/apps/_data_backend.py
    title: "Shared full-stack benchmark data backend, pool budget, and MinIO ban enforcement"
  - id: src-tools-benchmarks-db-core-py
    resource: repo:tools/benchmarks/apps/db/core.py
    title: "Shared WorldDriver protocol, DSN/row helpers, broker transport resolution, and factory"
  - id: src-tools-benchmarks-db-seed-py
    resource: repo:tools/benchmarks/apps/db/seed.py
    title: "Idempotent SQLite and PostgreSQL world table seeding helpers"
  - id: src-tools-benchmarks-db-sqlite-py
    resource: repo:tools/benchmarks/apps/db/sqlite.py
    title: "SQLite WorldDriver implementations (SQLiteWorldDriver and Sqlite3WorldDriver)"
  - id: src-tools-benchmarks-db-postgres-py
    resource: repo:tools/benchmarks/apps/db/postgres.py
    title: "PostgreSQL WorldDriver implementations (PostgresWorldDriver and PsycopgWorldDriver)"
  - id: src-tools-benchmarks-db-orm-drivers-py
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py
    title: "SQLSpec and Advanced Alchemy WorldDriver implementations for SQLite and PostgreSQL"
  - id: src-tools-pgo-init-py
    resource: repo:tools/pgo/__init__.py
    title: "Repository tooling module (tools/pgo/__init__.py)"
  - id: src-tools-pgo-rust-pgo-py
    resource: repo:tools/pgo/rust_pgo.py
    title: "Repository tooling module (tools/pgo/rust_pgo.py)"
  - id: src-tools-pgo-python-pgo-py
    resource: repo:tools/pgo/python_pgo.py
    title: "Repository tooling module (tools/pgo/python_pgo.py)"
  - id: src-benchmark-yml
    resource: repo:.github/workflows/benchmark.yml
    title: "GitHub Actions workflow (benchmark.yml)"
  - id: src-tests-unit-test-freethreaded-gil-py
    resource: repo:src/py/tests/unit/test_freethreaded_gil.py
    title: "Python implementation module (src/py/tests/unit/test_freethreaded_gil.py)"
  - id: src-tests-unit-db-test-optional-driver-wheels-py
    resource: repo:src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Wheel isolation and benchmark dependency-group boundary tests (src/py/tests/unit/db/test_optional_driver_wheels.py)"
  - id: src-vertebra-core-cargo-toml
    resource: repo:src/rs/vertebra-core/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-core/Cargo.toml)"
  - id: src-vertebra-http-cargo-toml
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-http/Cargo.toml)"
  - id: src-vertebra-postgres-cargo-toml
    resource: repo:src/rs/vertebra-postgres/Cargo.toml
    title: "Rust crate manifest (src/rs/vertebra-postgres/Cargo.toml)"
  - id: src-postgres-native-bench-rs
    resource: repo:src/rs/vertebra-postgres/benches/postgres_native.rs
    title: "PostgreSQL native codec, wire bind, PGCOPY, and pgoutput Criterion benches"
  - id: ext-http-arena
    resource: repo:tools/benchmarks/external/http_arena/README.md
    title: "Self-contained HttpArena submission packages (vertebra, vertebra-asgi, vertebra-grpc)"
  - id: ext-benchmarker
    resource: repo:tools/benchmarks/external/the_benchmarker/python/vertebra/README.md
    title: "The Benchmarker v2 standalone submission package"
  - id: ext-techempower
    resource: repo:tools/benchmarks/external/techempower/frameworks/Python/vertebra/README.md
    title: "Local archived TechEmpower 3-Dockerfile reference suite"
---

# Benchmark Suite & Free-Threaded Python 3.14t/3.15t

<!-- truth: start -->
- Third-party `duckdb>=1.0` lives in `[dependency-groups].duckdb` (included by `bench`) solely for `tools.benchmarks.store`, baseline HTTP servers (`granian>=1.6`, `uvicorn[standard]>=0.30`) live in `bench-servers`, PostgreSQL comparators (`asyncpg>=0.30`, `psycopg[binary,pool]>=3.2`) live in `postgres-bench`, and remaining comparative SQL/cache/storage/framework drivers compose into `bench-comparators` (`bench-db-comparators`, `bench-storage-comparators`, `test-frameworks`); `make install`, `make upgrade`, `make py-test`, and `make coverage` never sync `--group duckdb` or `bench-comparators`.
- `tools.benchmarks` stores 8 matrix columns (`adapter`, `protocol`, `transport`, `broker_mode`, `load_mode`, `target_rps`, `pool_size`, `gil_enabled`) in DuckDB with idempotent legacy migration, renders summaries with plain Click + `vertebra.cli.theme.format_table`, dispatches closed-loop and open-loop load via `oha`, `h2load`, `ghz`, and `k6` (failing loud with install hints when absent), supervises SHM `BrokerHostHook` lifecycles, and forbids MinIO in favor of `rustfs`, `floci_*`, `azurite`, `local`, and `memory`.
- `DataBackend` supports `memory`, `sqlite`, and `postgres` (`VTB_BENCH_DB_BACKEND`) across `native`, `asyncpg`, `psycopg`, `sqlspec`, `advanced_alchemy`, and `stdlib` (`VTB_BENCH_DB_ADAPTER`, `VTB_BENCH_DB_ADAPTER_FLAVOR=vertebra|upstream|upstream_asyncpg|upstream_psycopg`) backed by `tools/benchmarks/apps/db/` (`core.py`, `seed.py`, `sqlite.py`, `postgres.py`, including `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, `strip_shm_broker_dsn`, and sorted `row_id` update parity) and `_db_orm_drivers.py` (`SQLSpecWorldDriver` wrapping upstream `AsyncpgConfig`/`PsycopgAsyncConfig` in `ProxyAsyncConfig` when `broker_mode == "shm_broker"`), serving `/json` (per-request `encode_json_hello()`), `/plaintext`, `/fortunes`, and `/async-db` across ports `8160`–`8170` plus 5 PostgreSQL SHM ablation targets on `8171`–`8175` (`pg-ablation`).
- `tools/benchmarks/external/` holds lean standalone submission packages (`http_arena`, `the_benchmarker`, `techempower`) excluded from bulk `mypy` in `pyproject.toml`; `make bench-external-check` runs per-entry `mypy` across each package, and `make bench-pg-ablation` runs `pg-ablation` across `http_arena_db`.
- The Criterion start marker in `$(CARGO_TARGET_DIR)/.criterion-start` (default `src/rs/target/.criterion-start`) limits collection to estimates produced by the current `make rs-bench` invocation. `BaselineRecord` records `host`, `platform`, `arch`, `python_version`, `rustc_version`, and `build_profile`, and `compare_baselines` rejects mismatches (including legacy records missing provenance, such as `pre-perf-20261219.json`, captured on macOS arm64, when compared against a populated candidate). Keep the reference JSON and its sibling directory together; an optional `manifest.json` (`{"required": [...]}`) overrides the default six-report supplemental inventory. For `make bench-check` on a baseline with a sibling directory, place the current reports under `tools/benchmarks/results/current/` with matching filenames, a distinct commit, and a newer timestamp (dirty trees append `-dirty`). For offline `check --current PATH.json`, use the sibling `PATH/` directory. Duplicate Criterion benchmark names always raise `ValueError`. Missing cases, unbaselined metrics (unless `--allow-unbaselined` is passed), stale reports, incompatible configurations, errors, and invalid timings fail the check. Use a new baseline name for each recording.
- Use the same host, toolchain, workers and release profile for both runs. `[profile.release]` in `src/rs/Cargo.toml` uses full LTO, one codegen unit, optimization level 3 and unwind on panic. `make bench-baseline` and `make bench-check` share the default name `pre-refactor` (override with `BASELINE=<name>`), and `tools.benchmarks.adapters.{sql,storage,cache} compare --candidate <post-json> --baseline tools/benchmarks/baselines/<name>/<file>.json` checks standalone adapter throughput and p99 ratios against saved baselines.
- Run `make postgres-bench-check` offline to execute Criterion `postgres_native` benches in test mode, and `src/py/tests/unit/db/test_optional_driver_wheels.py` to enforce `duckdb` and `postgres-bench` dependency-group isolation.
- `python -m tools.benchmarks.adapters.sql check` pairs Vertebra cases (including `advanced_alchemy` SQLite and PostgreSQL sync/async via `capture_advanced_alchemy_report`) against comparators through `COMPARATOR_PAIRS`, defaults to `--max-median-ratio 1.0`, prints `[ALLOW]` for `COMPARATOR_ALLOW_LIST` drivers and `[SKIP]` for `COMPARATORLESS_CASES`, and exits non-zero on any slower unlisted case or missing comparator unless `--allow-missing` is set.
<!-- truth: end -->

Vertebra has Rust Criterion microbenchmarks (`src/rs/vertebra-core/benches/`, `src/rs/vertebra-http/benches/`, `src/rs/vertebra-postgres/benches/`), standalone adapter comparators in [`tools/benchmarks/adapters/`](../../../../tools/benchmarks/adapters/base.py)[^src-tools-benchmarks-adapters-base-py] and [`tools/benchmarks/postgres.py`](../../../../tools/benchmarks/postgres.py)[^src-tools-benchmarks-postgres-py], and a full-stack HTTP/1.1, HTTP/2, HTTP/3, and gRPC harness in [`tools/benchmarks/`](../../../../tools/benchmarks/cli.py)[^src-tools-benchmarks-cli-py]. No throughput figures are recorded in the repository outside `tools/benchmarks/results/`.

## 1. Benchmark Targets (`Makefile` & `tools.benchmarks`)

For HTTP/2, use `make bench TARGETS=vtb-h2c,vtb-h2-tls SCENARIOS=plaintext`. Both targets use `h2load`. The cleartext target enables prior knowledge. The TLS hook creates a temporary certificate and removes it when the server stops. Keep `openssl` on `PATH` for the TLS hook. Check that each requested target appears in the JSONL results with positive throughput and zero errors. A successful run can include fewer targets than requested. On older `h2load` summaries, the parser uses the mean for p50 and the maximum for p95 and p99. Inspect the raw summary before reporting percentiles [^src-tools-benchmarks-drivers-py].

| Target | Command | Scope |
|---|---|---|
| `make bench-tools` | Checks `oha`, `h2load`, `ghz`, `k6` on `PATH` and installs missing binaries on demand | Prepares local load-generator binaries for closed-loop and open-loop runs. |
| `make bench` | `make build`, then `uv run --no-sync --group bench python -m tools.benchmarks run -t ${TARGETS:-vtb} -s ${SCENARIOS:-default} ${BENCH_ARGS}` | `default` scenarios (`hello`, `plaintext`, `body_1k`, `body_10k`, `json`, `echo`, `io_10ms`) against Vertebra targets (embedded and SHM topologies across native, RSGI, ASGI, and WSGI). |
| `make bench-all` | `make build`, then `... run -t all -s full ${BENCH_ARGS}` | Every scenario (`full` adds `body_100k`, data, storage, and gRPC scenarios) against all targets: `vtb-embedded-*`, `vtb-shm-*`, `vtb-ft-*`, data/gRPC targets, and baseline servers/frameworks. |
| `make bench-ft` | Resolves `FT_PYTHON` (`3.15t` if installed, else `3.14t`), syncs `.venv-ft`, builds `src/rs/target-ft`, then `... run -t freethreaded -s ${SCENARIOS:-multiworker}` | Free-threaded Python `3.15t`/`3.14t` (`Py_GIL_DISABLED`). `multiworker` = `hello`, `json`, `echo`, `io_10ms`. |
| `make postgres-bench` | `cd src/rs && cargo bench -p vertebra-postgres --bench postgres_native --locked` | Native codecs/wire/`PGCOPY`/`pgoutput` Criterion benches. |
| `make postgres-bench-check` | `PYTHONPATH="$(CURDIR)/src/py" cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --bench postgres_native --locked` | Offline Criterion test-mode execution for `postgres_native`. |
| `make bench-micro` | `uv run --no-sync --group bench python -m tools.benchmarks.micro` | Python hot paths, Arrow IPC and storage, and import latency. After one warmup, report median wall time for five fresh interpreter processes including startup and shutdown. The three probes import `vertebra`, `vertebra.framework` and `from vertebra import Vertebra, get` [^src-tools-benchmarks-micro-py]. |
| `make bench-report` | `uv run --no-sync --group bench python -m tools.benchmarks report` | Latest run summary (`make bench-diff` compares against previous). |
| `make bench-pg-ablation` | `make build`, then `uv run --no-sync --group bench --group postgres-bench python -m tools.benchmarks run -t pg-ablation -s http_arena_db $${BENCH_ARGS:-}` | Runs the 14-target PostgreSQL SHM ablation matrix (`PG_ABLATION_TARGETS`, ports `8171`–`8175` plus native/SQLSpec/AA/Granian baselines) across `http_arena_db` (`json`, `async_db`, `fortunes`). |
| `make bench-external-check` | Per-entry `uv run --no-sync mypy` across `tools/benchmarks/external/` | Type-checks standalone external submission packages without module-name collisions [^ext-http-arena][^ext-benchmarker][^ext-techempower]. |
| `make rs-bench` | `cargo bench` with the feature sets in the Makefile | Run core benches with compression, HTTP `server_throughput` (including `Router::resolve_method`), `static_serving` and `sse_hub` with Python, TLS, HTTP/3 and compression, then `postgres_native`. |
| `cargo bench` | `cd src/rs && cargo bench` | Criterion: `spsc`, `ring_throughput`, `codec`, `shm_transport` (`vertebra-core`), `put_checksum` (`vertebra-storage`), `ssr_render` (`vertebra-bundler`), `server_throughput`, `static_serving`, `sse_hub` (`vertebra-http`[^src-vertebra-http-cargo-toml]), and `postgres_native` (`vertebra-postgres`)[^src-vertebra-postgres-cargo-toml] [^src-postgres-native-bench-rs]. Save and compare same-machine HTTP baselines via `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --save-baseline <name>` and `--baseline <name>`. |

On an Apple M1 Max running CPython 3.12.13, the median of five fresh processes after warmup is 25.17 ms for `import vertebra`, 33.72 ms for `import vertebra.framework`, and 91.50 ms for `from vertebra import Vertebra, get`. These samples include interpreter startup and shutdown; use an idle host for regression thresholds [^src-tools-benchmarks-micro-py].

`FREETHREADED_TARGETS` and `DATA_FREETHREADED_TARGETS` require `src/rs/target-ft/release/vertebra-server` and raise `FileNotFoundError` immediately if `make bench-ft` has not built the free-threaded binary.

## 2. Harness Layout, Load Drivers & Matrix CLI (`tools/benchmarks/`)

- [`cli.py`](../../../../tools/benchmarks/cli.py)[^src-tools-benchmarks-cli-py]: `run` supports target presets (`all`, `vtb`, `baselines`, `freethreaded`, `data`, `data-baselines`, `data-freethreaded`, `pg-ablation`, `frameworks`, `grpc`, or comma-separated names), scenario presets (`quick`, `default`, `full`, `multiworker`, `data`, `fortunes`, `async_db`, `http_arena_db`, `tfb_full`, `storage`, `grpc`, `grpc-native`), and matrix filters `--protocol`, `--topology`, `--adapter`, `--broker-mode`, `--load-mode` (`closed_loop` | `open_loop`), and `--rate` (required when `--load-mode open_loop`). `list-targets` accepts the same `--protocol`, `--topology`, `--adapter`, and `--broker-mode` filters alongside `list-scenarios`, `ingest`, `compare`, `report`, and `runs`.
- [`drivers.py`](../../../../tools/benchmarks/drivers.py)[^src-tools-benchmarks-drivers-py]: Unified `LoadDriver` protocol and `LoadConfig` implemented by `OhaDriver` (`oha -q` for open-loop HTTP/1.1), `H2LoadDriver` (`h2load` for HTTP/2 and HTTP/3), `GhzDriver` (`ghz` for gRPC), and `K6Driver` (`k6` scripted workloads), plus `build_docker_driver_command` fallback helpers. Missing binaries raise `DriverBinaryNotFoundError` (`FileNotFoundError`) with actionable install hints.
- [`runner.py`](../../../../tools/benchmarks/runner.py)[^src-tools-benchmarks-runner-py]: `ServerRunner` executes `ServerLifecycleHook` implementations (`BrokerHostHook` with `BrokerHookConfig`) in order on `pre_start()` before spawning the server and tears them down in reverse order on `post_stop()`, including on startup failure.
- [`scenarios.py`](../../../../tools/benchmarks/scenarios.py)[^src-tools-benchmarks-scenarios-py]: `SCENARIOS` covers static/echo/I/O, TechEmpower and HttpArena database/cache workloads (`db`, `fortunes` at `/fortunes`, `async_db` at `/async-db?min=10&max=50&limit=50`, `queries_1..20`, `updates_5..20`, `cached_queries_10..100`, with presets `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS`), object storage (`object_put_4k`, `object_get_4k`, `object_get_64k`), and gRPC (`grpc_db`, `grpc_queries_10`, `grpc_native_db`, `grpc_native_queries_10`).
- [`targets.py`](../../../../tools/benchmarks/targets.py)[^src-tools-benchmarks-targets-py]: `Target` defines `protocol`, `transport`, `adapter`, `broker_mode`, `pool_size`, and `workers`. It covers `VERTEBRA_TARGETS`, `BASELINE_TARGETS`, `FREETHREADED_TARGETS`, `DATA_TARGETS`, `DATA_BASELINE_TARGETS`, `DATA_FREETHREADED_TARGETS`, `PG_ABLATION_TARGETS`, `FRAMEWORK_TARGETS`, and `GRPC_TARGETS`.
  - Ports `8160`–`8170` cover 11 SQLSpec, Advanced Alchemy, and stdlib HTTP data targets. Granian non-WSGI data targets pass `--loop uvloop` for `asyncpg` TLS compatibility.
  - Ports `8171`–`8175` cover five 4-worker `Topology.SHM` PostgreSQL ablation targets: raw `asyncpg`, raw `psycopg`, direct SQLSpec, and two `ProxyAsyncConfig` SHM broker targets.
  - `tools/benchmarks/apps/` hosts the native, ASGI, RSGI, WSGI, gRPC (`data_grpc.py`), and framework (`data_frameworks.py`) apps. They serve `/json`, `/plaintext`, `/fortunes`, `/async-db`, and optional `VTB_BENCH_SERVER_HEADER`.
  - Shared data drivers live in [`_data_backend.py`](../../../../tools/benchmarks/apps/_data_backend.py)[^src-tools-benchmarks-data-backend-py], [`db/core.py`](../../../../tools/benchmarks/apps/db/core.py)[^src-tools-benchmarks-db-core-py], [`db/seed.py`](../../../../tools/benchmarks/apps/db/seed.py)[^src-tools-benchmarks-db-seed-py], [`db/sqlite.py`](../../../../tools/benchmarks/apps/db/sqlite.py)[^src-tools-benchmarks-db-sqlite-py], [`db/postgres.py`](../../../../tools/benchmarks/apps/db/postgres.py)[^src-tools-benchmarks-db-postgres-py], and [`_db_orm_drivers.py`](../../../../tools/benchmarks/apps/_db_orm_drivers.py)[^src-tools-benchmarks-db-orm-drivers-py]. `db/seed.py` seeds 10,000 `world` rows, 12 `fortune` rows, and 100 `items` rows idempotently.
- [`store.py`](../../../../tools/benchmarks/store.py)[^src-tools-benchmarks-store-py], [`reports.py`](../../../../tools/benchmarks/reports.py)[^src-tools-benchmarks-reports-py], and `sql/`: JSONL results (`tools/benchmarks/results/benchmarks.jsonl`) ingest into DuckDB (`tools/benchmarks/results/benchmarks.duckdb`). `_migrate_result_columns()` idempotently upgrades legacy 2-table schemas with `topology` and the 8 matrix columns (`adapter`, `protocol`, `transport`, `broker_mode`, `load_mode`, `target_rps`, `pool_size`, `gil_enabled`); `get_run_results()` filters by matrix dimensions and `reports.py` renders matrix summaries via `vertebra.cli.theme.format_table` and `click.echo`.
- [`src/py/tests/unit/db/test_optional_driver_wheels.py`](../../../../src/py/tests/unit/db/test_optional_driver_wheels.py)[^src-tests-unit-db-test-optional-driver-wheels-py] verifies `duckdb` and `postgres-bench` dependency-group isolation offline, while `make lint-py` type-checks `tools/benchmarks/` and `make bench-external-check` type-checks each standalone entry under `tools/benchmarks/external/`.

## 3. Standalone Adapter Comparators & Container Fixtures

- [`adapters/base.py`](../../../../tools/benchmarks/adapters/base.py)[^src-tools-benchmarks-adapters-base-py]: Defines `AdapterBenchmarkCase`, `AdapterBenchmarkReport` (`ADAPTER_SCHEMA_VERSION = 1`), `from_postgres_report()` for backward-compatible `postgres.py` conversion, `detect_gil_enabled()`, and `compare_adapter_reports()` with `driver_mode` (`async_native` vs `sync_blocking`) stratification so sync and async drivers are never compared across modes by accident.
- [`adapters/sql/`](../../../../tools/benchmarks/adapters/sql/__init__.py)[^src-tools-benchmarks-adapters-sql-py]: Measures Vertebra SQL and ORM drivers against external comparators (`psycopg`, `asyncpg`, `sqlite3`/`aiosqlite`, `duckdb`, `pymysql`/`aiomysql`, `oracledb`, `pymssql`, SQLAlchemy, upstream SQLSpec, and Advanced Alchemy via `capture_advanced_alchemy_report` and `--engine advanced_alchemy --aa-engine sqlite|postgres`, registering `vertebra-aa-{sqlite,postgres}-{sync,async}` in `COMPARATOR_PAIRS`); SQLite (`:memory:` and file-backed) runs completely offline.
  - The `check` subcommand reads one or more captured reports and pairs each Vertebra driver with its comparators through `COMPARATOR_PAIRS`. It exits non-zero when a Vertebra median exceeds a comparator median outside `COMPARATOR_ALLOW_LIST`.
  - Flags: `--max-median-ratio` sets the allowed ratio ceiling (default `1.0`), `--allow-missing` suppresses failure on missing comparators, and `capture --oracle-reset-relay {on,off}` controls the Oracle TNS reset relay during capture.
  - Six drivers allow slower medians [^sql-comparators]. The BigQuery and Spanner emulators vary with service latency. SQL Server measurements include the engine round trip. Oracle sync and async can lose cached statements when `AUTH_MAX_OPEN_CURSORS` is absent. Native DuckDB reuses prepared statements but still pays C API parameter binding costs. SQLSpec DuckDB must meet its comparator threshold.
  - `COMPARATORLESS_CASES` maps `(driver, case)` to a reason; a listed case with no comparator prints `[SKIP]` and does not fail `check`, whereas an unlisted one prints `[MISSING]` and fails. It currently lists `("vertebra-async", "pipeline_select_16")`.
  - The SQLite capture includes `cursor_point_select_1`, where `vertebra-sqlite-sync` and `sqlite3` each run `execute` plus `fetchone` on one reused cursor. That case compares native statement cost like for like, whereas `point_select_1` includes each driver's convenience layer.

```bash
# HTTP/1.1 apples-to-apples vs Granian (Embedded + SHM + WSGI)
uv run --no-sync --group bench python -m tools.benchmarks run \
  -t granian-asgi,granian-rsgi,vtb-embedded-asgi,vtb-embedded-rsgi,vtb-embedded-native,vtb-embedded-wsgi,vtb-shm-asgi-1w,vtb-shm-native-1w,vtb-shm-wsgi-4w,vtb-embedded-native-4w,vtb-shm-native-4w \
  -s default

# Full-stack SQLite (native, SQLSpec, Advanced Alchemy, and Granian baselines)
VTB_BENCH_DB_BACKEND=sqlite VTB_BENCH_DB_DSN=/tmp/vtb-bench.db \
  uv run --no-sync --group bench python -m tools.benchmarks run \
  -t vtb-data-shm-native-4w,vtb-data-sqlspec-native-4w,vtb-data-aa-native-4w,granian-asgi-data-stdlib,granian-asgi-data-sqlspec,granian-asgi-data-aa \
  -s db,queries_20,updates_5

# Standalone SQLite + SQLSpec + Advanced Alchemy comparator gate
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --output /tmp/sqlite.json
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine sqlite --dsn /tmp/vtb-bench.db --output /tmp/sqlspec-sqlite.json
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine advanced_alchemy --aa-engine sqlite --dsn /tmp/vtb-bench.db --output /tmp/aa-sqlite.json
uv run --no-sync python -m tools.benchmarks.adapters.sql check --report /tmp/sqlite.json --report /tmp/sqlspec-sqlite.json --report /tmp/aa-sqlite.json
```
- [`adapters/cache.py`](../../../../tools/benchmarks/adapters/cache.py)[^src-tools-benchmarks-adapters-cache-py]: Measures Vertebra Redis/Valkey sync and async drivers (point ops, pipelines, PubSub) against `redis-py` / `hiredis`.
- [`adapters/storage.py`](../../../../tools/benchmarks/adapters/storage.py)[^src-tools-benchmarks-adapters-storage-py]: Measures `SyncObjectStore` and `AsyncObjectStore` PUT/GET/range reads against `obstore`, `boto3`, `aiobotocore`, and `azure-storage-blob`; `memory` and `local` backends run completely offline.
- [`fixtures.py`](../../../../tools/benchmarks/fixtures.py)[^src-tools-benchmarks-fixtures-py]: Defines `tmpfs`-backed `ContainerFixtureSpec` entries (`postgres`, `mysql`, `mariadb`, `oracle`, `mssql`, `redis`, `valkey`, `rustfs`, `floci_aws`, `floci_gcp`, `floci_azure`, `floci_oci`, `azurite`), `STORAGE_LOCAL_BACKENDS = ("local", "memory")`, `build_docker_run_command()`, `build_storage_config()`, and `FixtureLauncher`. MinIO is explicitly forbidden across `FIXTURE_SPECS`, `build_storage_config()`, and `load_backend_config()`.

## 4. Scheduled Benchmarks (`.github/workflows/benchmark.yml`)

The workflow runs on `workflow_dispatch` (input `full_benchmark`). It installs `oha` with `taiki-e/install-action@v2`, runs `uv sync --frozen --no-install-local --all-extras --dev --group bench`, `bun install --frozen-lockfile`, and `UV_NO_SYNC=1 make build`, then executes `make bench-run` (or `make bench-all-run` when `full_benchmark` is `"true"`) and uploads `tools/benchmarks/results/` via `actions/upload-artifact@v7` with 30-day retention.

## 5. Profile-Guided Optimization (`tools/pgo/`)

- [`rust_pgo.py`](../../../../tools/pgo/rust_pgo.py)[^src-tools-pgo-rust-pgo-py]: `RustPGOConfig` (`PGOMode` `generate | use | baseline`), `EXTENSION_MANIFESTS` (`discover_extension_manifests`), `extension_module_name`, `PGOPipelineResult`, `resolve_cargo_release_dir` (`CARGO_TARGET_DIR`), `build_instrumented`, `build_instrumented_extension`, `build_instrumented_extensions`, `run_default_pgo_workload`, `merge_profiles`, `weighted_merge_profiles`, `find_llvm_profdata`, `validate_profdata`, `check_profdata_size`, `build_optimized`, `build_optimized_extension`, `build_optimized_extensions`, and `run_pgo_pipeline` (`python -m tools.pgo.rust_pgo`).
- [`python_pgo.py`](../../../../tools/pgo/python_pgo.py)[^src-tools-pgo-python-pgo-py]: `PythonBuildInfo`, `PlatformSupport`, `PLATFORM_MATRIX`, `detect_python_build`, `check_pgo_availability`, and `get_platform_support`.

`make build-pgo` invokes `uv run --no-sync python -m tools.pgo.rust_pgo` for two-phase instrumented and profile-use release builds across `vertebra-http` and every discovered PyO3 extension (root-configured `_vertebra` plus each `src/rs/vertebra-*` crate with its own `pyproject.toml`), or `PROFDATA=<path> make build-pgo` to reuse an existing profile. The PGO tooling ships only in the repository; `vertebra.build.packaging` exposes no PGO API. `vtb build [--server-binary <path>]` bundles a pre-built `bin/vertebra-server` into standalone and onefile artifacts.

## 6. Isolating `--group bench`, `--group bench-comparators`, `--group duckdb`, and `--group postgres-bench` (`pyproject.toml`)

Keep benchmark-only dependencies strictly in `[dependency-groups]` in [`pyproject.toml`](../../../../pyproject.toml)[^src-pyproject-toml], never in `[project.dependencies]`, `[project.optional-dependencies]`, or `dev`:

- `duckdb`, `bench-servers`, and `bench`: `duckdb>=1.0` solely for `tools.benchmarks.store` result persistence, `bench-servers` (`granian>=1.6`, `uvicorn[standard]>=0.30`), and `test-loops` (`uvloop`, `winloop`) composed into `bench`.
- `postgres-bench`: `asyncpg>=0.30` and `psycopg[binary,pool]>=3.2`.
- `bench-db-comparators`, `bench-storage-comparators`, and `bench-comparators`: standalone third-party SQL and cache drivers (`postgres-bench`, `aiomysql`, `aiosqlite`, `oracledb`, `pymssql`, `pymysql`, `redis[hiredis]`), storage clients (`aiobotocore`, `azure-storage-blob`, `boto3`, `obstore`), and `test-frameworks` (`django`, `fastapi`, `flask`, `litestar`, `starlette`, `uvicorn`) composed into `bench-comparators`; DuckDB comes from `--group duckdb`.
- Spanner and BigQuery comparisons use the `spanner` (`gcr.io/cloud-spanner-emulator/emulator`, gRPC `9010` plus REST `9020`) and `bigquery` (`ghcr.io/goccy/bigquery-emulator`, `9050`) fixtures in `tools/benchmarks/fixtures.py`, bootstrapped through `pytest_databases.docker.spanner.bootstrap_spanner_emulator` and probed through `pytest_databases.docker.bigquery.query_bigquery_emulator`. The official `google-cloud-spanner` and `google-cloud-bigquery` comparators are optional imports; the report omits the comparator case when they are absent.
- Oracle Free needs `--memory 4g` and SQL Server `--memory 3g`; both containers exit under `1g`. The SQL Server fixture presents a self-signed certificate, so benchmark DSNs carry `?trust_server_certificate=true`.
- `pyproject.toml` sets no `[tool.uv] default-groups`; `make install`, `make upgrade`, `make py-test`, and `make coverage` build and exercise all 17 native PyO3 extensions (`vertebra.db.adapters.duckdb._native`, `_sqlite`, `_redis`, and `_valkey` included) without syncing `--group duckdb` or `--group bench-comparators`.
- `make bench*` passes `--group bench`, `make bench-pg-ablation` passes `--group bench --group postgres-bench`, and [`test_optional_driver_wheels.py`](../../../../src/py/tests/unit/db/test_optional_driver_wheels.py)[^src-tests-unit-db-test-optional-driver-wheels-py] guards DuckDB and PostgreSQL comparator group isolation offline.

## 7. Free-Threaded Build (`make bench-ft`)

### Verify extensions before benchmarking

Run these checks in a separate checkout for each Python ABI. Use the exact patch version in the report. The Linux x86_64 CI job includes `x86gprintrin.h` for the grpcio source build. Selecting just the build and test groups avoids requiring optional embedding wheels. `--no-install-local` leaves the native builds to maturin [^ft-ci].

```bash
set -e
export FT_PY=3.15t
(
  if [ "$(uname -s)-$(uname -m)" = Linux-x86_64 ]; then
    CXXFLAGS="$(uv run --no-project --python "$FT_PY" python -c 'import sysconfig; print(sysconfig.get_config_var("CFLAGS") or "")') -include x86gprintrin.h"
    export CXXFLAGS
  fi
  UV_PROJECT_ENVIRONMENT=.venv-ft uv sync --frozen --python "$FT_PY" --no-install-local --group build --group test
)
(
  export UV_PROJECT_ENVIRONMENT=.venv-ft VIRTUAL_ENV="$PWD/.venv-ft"
  export PYO3_PYTHON="$VIRTUAL_ENV/bin/python" CARGO_TARGET_DIR="$PWD/src/rs/target-ft"
  uv run --no-sync maturin develop --uv --locked
  for ext in bundler storage mysql bigquery databricks db2 mssql spanner duckdb oracle postgres sqlite redis valkey mongodb sybase; do
    flags=()
    if [ "$ext" = mysql ]; then flags=(--features test-server); fi
    uv run --no-sync maturin develop --uv --locked -m "src/rs/vertebra-$ext/Cargo.toml" "${flags[@]}"
  done
  "$PYO3_PYTHON" -X gil=0 - <<'PYTHON'
import importlib
import sys

for name in (
    "vertebra", "bundler", "storage", "mysql", "bigquery", "databricks", "db2", "mssql", "spanner",
    "duckdb", "oracle", "postgres", "sqlite", "redis", "valkey", "mongodb", "sybase",
):
    importlib.import_module(f"vertebra._{name}")
assert sys._is_gil_enabled() is False
PYTHON
  "$PYO3_PYTHON" -X gil=0 -m pytest -q -rs src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
)
```

Before pytest, import all 17 modules listed below under `-X gil=0` and check `sys._is_gil_enabled() is False`. Require zero skips in these two suites. Run `make bench-ft FT_PYTHON="$FT_PY"` afterward. Its `--no-dev` sync can remove pytest [^src-makefile].

If an async test crashes on macOS arm64, isolate the stack switch with `.venv-ft/bin/python -X gil=0 -c 'import greenlet; print(greenlet.greenlet(lambda: 42).switch())'`. With greenlet 3.5.6 this crashed on CPython 3.14.3t and returned 42 on 3.14.10t. Changing only the interpreter patch was enough to isolate the failure.

### Server benchmarks

PyO3 links different CPython ABI symbols when `Py_GIL_DISABLED` is set, so free-threaded artifacts use their own environment and target directory:

1. The target resolves a free-threaded interpreter and checks `Py_GIL_DISABLED`. It runs `uv sync --locked --no-dev --no-install-project` in `.venv-ft` with that interpreter.
2. Cargo builds only `vertebra-http --bin vertebra-server` in release mode under `src/rs/target-ft` with `PYO3_PYTHON` set to the selected interpreter.
3. The harness runs from the default `.venv` (`--group bench`) and launches `src/rs/target-ft/release/vertebra-server` with `.venv-ft` site-packages injected ahead of the repo root through `PYTHONPATH` and `LD_LIBRARY_PATH` (`_ft_env` in `targets.py`).

`make clean` removes both `src/rs/target` and `src/rs/target-ft`.

## 8. Free-Threaded & Static Type Test Gate

- The CI `test-python` matrix includes `3.14t` and `3.15t` and runs `make py-test` on both; `test-db-conformance` also exercises `duckdb`, `sqlite`, `redis`, `valkey`, and `mysql` (`8.4`) on `3.14t`.
- All 17 PyO3 extension modules (`_vertebra`, `_bundler`, `_storage`, `_mysql`, `_bigquery`, `_databricks`, `_db2`, `_mongodb`, `_mssql`, `_spanner`, `_duckdb`, `_oracle`, `_postgres`, `_sqlite`, `_sybase`, `_redis`, `_valkey`) declare `#[pymodule(gil_used = false)]`.
- [`test_freethreaded_gil.py`](../../../../src/py/tests/unit/test_freethreaded_gil.py)[^src-tests-unit-test-freethreaded-gil-py] asserts `GIL_USED` is `False` across all 17 modules, enforces `Py_TPFLAGS_IMMUTABLETYPE` across native classes (including 15 `_postgres` classes), runs 8-thread concurrent construction proofs for Oracle and PostgreSQL, and verifies isolated child `sys._is_gil_enabled() is False` after `import vertebra.db.adapters.postgres._native`.
- `unit/server/test_hotpath_dispatch_and_freethreaded.py` and `unit/server/test_runtime_tuning.py` cover the free-threaded dispatch, loop backend selection, and `EventLoopPool` paths; `GilAuditReport` (`server/gil_audit.py`) reports native extensions that re-enable the GIL.
- `make lint` and `make lint-all` also enforce `bun run typecheck` (`tsc --noEmit` and `tsc -p tsconfig.test.json`), `pyright --threads` (`src/py/vertebra` and `tools`), `tools/scripts/check_extras.py`, `tools/scripts/check_package_metadata.py`, and fail-loud 17-extension `mypy.stubtest` verification ahead of the test matrices.

## 9. External Submission Packages (`tools/benchmarks/external/`)

Self-contained external benchmark suites live under `tools/benchmarks/external/` with zero `tools.*` or parent-directory imports so each entry copies directly into upstream repositories. `pyproject.toml` excludes `^tools/benchmarks/external/` from bulk `mypy` to prevent `app.py`/`launcher.py` module-name collisions, and `make bench-external-check` runs per-entry `mypy` across each package [^src-makefile]:

- **HttpArena (`tools/benchmarks/external/http_arena/`)**[^ext-http-arena]: Three entries under `frameworks/`: `vertebra/` (`type: "emerging"`, `mode: "standard"`, `engine: "vertebra-http"`, HTTP/1.1 + TLS + h2c + HTTP/2 + HTTP/3 + WebSocket + Jinja2 `/fortunes` + `/async-db` across `:8080`, `:8081`, `:8082`, and `:8443`), `vertebra-asgi/` (`type: "engine"`, raw ASGI installing `vertebra-server` + `asyncpg` + `brotli` on `:8080` and `:8081`), and `vertebra-grpc/` (`type: "emerging"`, `mode: "standard"`, `GrpcServiceRegistry` unary gRPC installing `vertebra-server` on `:8080` `h2c` and `:8443` TLS). Every `Dockerfile` defaults `ARG INSTALL_SOURCE=pypi` with `source` fallback.
- **The Benchmarker v2 (`tools/benchmarks/external/the_benchmarker/python/vertebra/`)**[^ext-benchmarker]: Ships `config.yaml` (`specs: v2`, `reviewers: [cofin]`, `vtb run server:app --host 0.0.0.0 --port 3000 --workers $(nproc) --no-banner` with `VERTEBRA_ACCESS_LOG=0`), `pyproject.toml` (depending on `vertebra-server>=0.12.0`), and `server.py` implementing all six `.spec/v2` routes.
- **Local Archived TFB Reference Suite (`tools/benchmarks/external/techempower/frameworks/Python/vertebra/`)**[^ext-techempower]: Ships `benchmark_config.json`, standalone `app.py`, and three Dockerfiles (`vertebra.dockerfile` with native `vertebra-postgres` + SHM `LeaseBroker`, `vertebra-ft.dockerfile` for free-threaded `3.14t`/`3.15t`, and `vertebra-sqlspec.dockerfile` for `SQLSpec` + `vertebra-postgres`), each enabling `VERTEBRA_SERVER_HEADER=vertebra`, `VERTEBRA_H1_PIPELINE_FLUSH=1`, and `ARG INSTALL_SOURCE=pypi|source`.

### Live container verification and remaining external checks

Local source Docker builds (`INSTALL_SOURCE=source`) and live request smoke tests against PostgreSQL 17 pass for all three HttpArena images (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), The Benchmarker v2 app (`server.py` and `config.yaml`), and all three TechEmpower images (`vertebra.dockerfile`, `vertebra-ft.dockerfile` with Python 3.14t free-threaded `sys._is_gil_enabled() is False`, and `vertebra-sqlspec.dockerfile`). On high-core-count hosts, `vertebra-ft.dockerfile` with `--threads $(nproc)` requires an elevated container file-descriptor limit (such as `--ulimit nofile=65536:65536`, matching TFB container settings) so per-thread event loops do not exhaust Docker's default 1,024-FD ceiling.

`AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, `SQLSpecWorldDriver` (direct and `ProxyAsyncConfig` over SHM broker), and `AdvancedAlchemyWorldDriver` (`vertebra`, `asyncpg`, `psycopg`) run live against PostgreSQL 17 [^src-tools-benchmarks-db-postgres-py][^src-tools-benchmarks-db-orm-drivers-py], and all 14 `pg-ablation` targets pass end-to-end across `http_arena_db` (`/json`, `/async-db`, `/fortunes`) with zero errors.

The following checks remain external to this repository:

- `tfb --mode verify`, upstream HttpArena CI, and upstream The Benchmarker `rake config` and `.Makefile test` checks inside their upstream repositories.
- Default `INSTALL_SOURCE=pypi` builds for the HttpArena `vertebra` entry, which calls `WebSocket.receive()` shipping in the release after `0.12.0`.

Provenance sources: [^src-makefile], [^src-pyproject-toml], [^src-tools-benchmarks-cli-py], [^src-tools-benchmarks-drivers-py], [^src-tools-benchmarks-fixtures-py], [^src-tools-benchmarks-runner-py], [^src-tools-benchmarks-postgres-py], [^src-tools-benchmarks-scenarios-py], [^src-tools-benchmarks-targets-py], [^src-tools-benchmarks-store-py], [^src-tools-benchmarks-reports-py], [^src-tools-benchmarks-adapters-base-py], [^src-tools-benchmarks-adapters-sql-py], [^src-tools-benchmarks-adapters-cache-py], [^src-tools-benchmarks-adapters-storage-py], [^src-tools-benchmarks-data-backend-py], [^src-tools-pgo-init-py], [^src-benchmark-yml], [^src-tests-unit-db-test-optional-driver-wheels-py], [^src-vertebra-core-cargo-toml], [^src-vertebra-http-cargo-toml], [^src-vertebra-postgres-cargo-toml], [^src-postgres-native-bench-rs].

[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-tools-benchmarks-cli-py]: `tools/benchmarks/cli.py` — Repository tooling module (tools/benchmarks/cli.py).
[^src-tools-benchmarks-micro-py]: `tools/benchmarks/micro.py` — Python hot-path microbenchmark harness and import latency measurements.
[^src-tools-benchmarks-drivers-py]: `tools/benchmarks/drivers.py` — Unified closed-loop and open-loop load-generator drivers (oha, h2load, ghz, k6).
[^src-tools-benchmarks-fixtures-py]: `tools/benchmarks/fixtures.py` — Container fixture specs (RustFS, Floci, Azurite, SQL, cache) and storage config builders.
[^src-tools-benchmarks-runner-py]: `tools/benchmarks/runner.py` — Repository tooling module (tools/benchmarks/runner.py).
[^src-tools-benchmarks-postgres-py]: `tools/benchmarks/postgres.py` — PostgreSQL comparative benchmark capture and comparator CLI.
[^src-tools-benchmarks-scenarios-py]: `tools/benchmarks/scenarios.py` — Repository tooling module (tools/benchmarks/scenarios.py).
[^src-tools-benchmarks-targets-py]: `tools/benchmarks/targets.py` — Repository tooling module (tools/benchmarks/targets.py).
[^src-tools-benchmarks-store-py]: `tools/benchmarks/store.py` — Repository tooling module (tools/benchmarks/store.py).
[^src-tools-benchmarks-reports-py]: `tools/benchmarks/reports.py` — Click and ANSI table report rendering (tools/benchmarks/reports.py).
[^src-tools-benchmarks-adapters-base-py]: `tools/benchmarks/adapters/base.py` — Shared standalone adapter comparator contract, schema_version=1, and driver_mode stratification.
[^src-tools-benchmarks-adapters-sql-py]: `tools/benchmarks/adapters/sql/__init__.py` — Standalone SQL and ORM adapter comparators (PostgreSQL, SQLite, DuckDB, MySQL, Oracle, MSSQL, Spanner, BigQuery, SQLAlchemy, SQLSpec, Advanced Alchemy).
[^src-tools-benchmarks-adapters-cache-py]: `tools/benchmarks/adapters/cache.py` — Standalone Redis and Valkey cache comparators.
[^src-tools-benchmarks-adapters-storage-py]: `tools/benchmarks/adapters/storage.py` — Standalone ObjectStore storage comparators across Memory, Local, RustFS, Floci, and Azurite.
[^src-tools-benchmarks-data-backend-py]: `tools/benchmarks/apps/_data_backend.py` — Shared full-stack benchmark data backend, pool budget, and MinIO ban enforcement.
[^src-tools-benchmarks-db-core-py]: `tools/benchmarks/apps/db/core.py` — Shared WorldDriver protocol, DSN/row helpers, broker transport resolution, and factory.
[^src-tools-benchmarks-db-seed-py]: `tools/benchmarks/apps/db/seed.py` — Idempotent SQLite and PostgreSQL world table seeding helpers.
[^src-tools-benchmarks-db-sqlite-py]: `tools/benchmarks/apps/db/sqlite.py` — SQLite WorldDriver implementations (SQLiteWorldDriver and Sqlite3WorldDriver).
[^src-tools-benchmarks-db-postgres-py]: `tools/benchmarks/apps/db/postgres.py` — PostgreSQL WorldDriver implementations (PostgresWorldDriver and PsycopgWorldDriver).
[^src-tools-benchmarks-db-orm-drivers-py]: `tools/benchmarks/apps/_db_orm_drivers.py` — SQLSpec and Advanced Alchemy WorldDriver implementations for SQLite and PostgreSQL.
[^src-tools-pgo-init-py]: `tools/pgo/__init__.py` — Repository tooling module (tools/pgo/__init__.py).
[^src-tools-pgo-rust-pgo-py]: `tools/pgo/rust_pgo.py` — Repository tooling module (tools/pgo/rust_pgo.py).
[^src-tools-pgo-python-pgo-py]: `tools/pgo/python_pgo.py` — Repository tooling module (tools/pgo/python_pgo.py).
[^src-benchmark-yml]: `.github/workflows/benchmark.yml` — GitHub Actions workflow (benchmark.yml).
[^src-tests-unit-test-freethreaded-gil-py]: `src/py/tests/unit/test_freethreaded_gil.py` — Python implementation module (src/py/tests/unit/test_freethreaded_gil.py).
[^src-tests-unit-db-test-optional-driver-wheels-py]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Wheel isolation and benchmark dependency-group boundary tests.
[^src-vertebra-core-cargo-toml]: `src/rs/vertebra-core/Cargo.toml` — Rust crate manifest (src/rs/vertebra-core/Cargo.toml).
[^src-vertebra-http-cargo-toml]: `src/rs/vertebra-http/Cargo.toml` — Rust crate manifest (src/rs/vertebra-http/Cargo.toml).
[^src-vertebra-postgres-cargo-toml]: `src/rs/vertebra-postgres/Cargo.toml` — Rust crate manifest (src/rs/vertebra-postgres/Cargo.toml).
[^src-postgres-native-bench-rs]: `src/rs/vertebra-postgres/benches/postgres_native.rs` — PostgreSQL native codec, wire bind, PGCOPY, and pgoutput Criterion benches.
[^ft-ci]: `.github/workflows/ci.yml` — Free-threaded compiler flags and dependency groups.
[^sql-comparators]: `tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST` — Measured SQL driver exceptions.
[^ext-http-arena]: `tools/benchmarks/external/http_arena/README.md` — Self-contained HttpArena submission packages (`vertebra`, `vertebra-asgi`, `vertebra-grpc`).
[^ext-benchmarker]: `tools/benchmarks/external/the_benchmarker/python/vertebra/README.md` — The Benchmarker v2 standalone submission package.
[^ext-techempower]: `tools/benchmarks/external/techempower/frameworks/Python/vertebra/README.md` — Local archived TechEmpower 3-Dockerfile reference suite.
