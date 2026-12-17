---
type: Spec
flow_id: backlog-large-features
parent_flow: backlog-large-features
chapter_id: ch07-live-cloud-and-db-tests
title: "Live GCP Embeddings and Cloud/Multi-Engine Database Runs"
description: "Add opt-in live GCP embeddings (#396), CockroachDB container, and cloud/named-instance database suites (#415) linked with Refs, and sync OKF knowledge and limitation chapters across ch01 through ch07."
status: implemented
state: completed
planning_status: complete
depends_on_chapters:
  - ch01-bundler-and-wasi
  - ch02-shm-and-windows-ipc
  - ch03-broker-and-change-streams
  - ch04-sqlalchemy-dialects
  - ch05-django-backends
  - ch06-sqlspec-adapters
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: 7d76117f3
created_at: "2026-12-16T01:29:07Z"
tags:
  - embeddings
  - gcp
  - cockroachdb
  - cloud-dialers
  - conformance
  - okf-docs
  - limitations
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Stacked PR Suite Root Specification"
  - id: workflow
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project Workflow, Verification Commands, and Polyglot Rules"
  - id: conformance-gate
    resource: "repo:src/py/tests/integration/conformance_gate.py::ConformanceGate"
    title: "Environment-gated multi-engine conformance selector and zero-skip check"
  - id: integration-conftest
    resource: "repo:src/py/tests/integration/conftest.py::pytest_configure"
    title: "Integration fixture suite and Docker service configurations"
  - id: google-embedder
    resource: "repo:src/py/vertebra/embeddings/_google.py::VertexEmbedder"
    title: "Vertex AI REST and Gemini gRPC cloud embedders"
  - id: gcp-dialers
    resource: "repo:src/py/vertebra/db/cloud/gcp.py::SyncCloudSQLDialer"
    title: "Zero-sidecar Cloud SQL (:3307) and AlloyDB (:5433) mTLS dialers"
  - id: aws-dialers
    resource: "repo:src/py/vertebra/db/cloud/aws.py::AWSRDSIAMTokenProvider"
    title: "AWS RDS and Aurora DSQL SigV4 IAM token providers and TLS dialers"
  - id: azure-dialers
    resource: "repo:src/py/vertebra/db/cloud/azure.py::AzureEntraTokenProvider"
    title: "Azure Entra ID token provider and TLS dialers"
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "SQL Server config with named-instance [MC-SQLR] and Entra FEDAUTH fields"
  - id: pg-config
    resource: "repo:src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig"
    title: "PostgreSQL config with CockroachDB cluster routing, Cloud SQL, AlloyDB, AWS, and Azure fields"
  - id: ci-full
    resource: "repo:.github/workflows/ci-full.yml"
    title: "GitHub Actions full matrix and on-demand conformance workflow"
  - id: makefile
    resource: "repo:Makefile"
    title: "Canonical polyglot test and conformance Makefile targets"
---

# Chapter 07: Live Google Cloud Embeddings and Cloud/Multi-Engine Database Runs

<!-- truth: start -->
- Covers issues `#396` (opt-in live Google Cloud embeddings) and `#415` (opt-in CockroachDB container, cloud IAM/dialer, and SQL Server named-instance runs) linked with `Refs`, plus final OKF knowledge and limitation sync across `ch01`–`ch07` [^root-spec].
- Expands `ConformanceGate.SUPPORTED_ENGINES` with `bigquery`, `cockroachdb`, `databricks`, and `spanner` (keeping Spangres under `spanner`), and registers `live_cloud`, `live_gcp`, and `live_cockroachdb` markers in `pyproject.toml` [^conformance-gate].
- Adds `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` (`VERTEBRA_LIVE_GCP_EMBEDDINGS=1`) exercising `VertexEmbedder`, `GeminiEmbedder`, multimodal inputs, and OAuth/OIDC token caches against live Google Cloud endpoints (`Refs #396`) [^google-embedder].
- Adds `vtb_cockroachdb_config` (`pytest-databases` `cockroachdb_service`) and `src/py/tests/integration/db/test_cockroachdb_live.py` covering `--cluster=<id>` routing, `SAVEPOINT cockroach_restart` retries, and `RESET ALL` pooling (`Refs #415`) [^integration-conftest] [^pg-config].
- Adds env-gated live suites for Cloud SQL (`:3307`), AlloyDB (`:5433`), BigQuery, Spanner, AWS RDS/Aurora DSQL, Azure Entra (`FEDAUTH`), and MSSQL `[MC-SQLR]` named instances (`Refs #415`), keeping default CI 100% offline [^gcp-dialers] [^aws-dialers] [^azure-dialers] [^mssql-config].
- Updates all 14 deferred OKF knowledge and limitation chapters across `ch01`–`ch07` (`t06`–`t11`), recording every unverified live-cloud or vendor path before `bb validate --okf --strict --json` [^workflow].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

`ch07-live-cloud-and-db-tests` is the final stacked PR in `backlog-large-features`, landing after `ch01`–`ch06` [^root-spec]. It resolves the two opt-in live verification issues (`#396`, `#415`) and syncs all OKF knowledge and limitation chapters deferred by `ch01`–`ch06`:

- **Live Google Cloud Embeddings (`#396`, `ch07:t02`)**: `VertexEmbedder` and `GeminiEmbedder` (`src/py/vertebra/embeddings/_google.py`) [^google-embedder] are currently verified only against in-process loopback HTTP servers and fake token caches. `test_gcp_embeddings_live.py` adds opt-in live runs behind `VERTEBRA_LIVE_GCP_EMBEDDINGS=1` (`GOOGLE_CLOUD_PROJECT`, `GEMINI_API_KEY`, `VERTEBRA_LIVE_GCP_OIDC_AUDIENCE`) while skipping cleanly offline.
- **CockroachDB Container & Live Cloud/Vendor Database Runs (`#415`, `ch07:t01`, `t03`–`t05`)**:
  - `ConformanceGate` (`conformance_gate.py`) [^conformance-gate] currently rejects `cockroachdb`, `bigquery`, `databricks`, and `spanner` in `VERTEBRA_CONFORMANCE_ENGINES`. Expanding `SUPPORTED_ENGINES` (keeping Spangres under `spanner`) and adding pytest markers (`live_cloud`, `live_gcp`, `live_cockroachdb`) enables zero-skip lane selection across all engines.
  - `pytest-databases` already ships `cockroachdb_service` (`cockroachdb/cockroach:latest`). Wiring `vtb_cockroachdb_config` in `conftest.py` [^integration-conftest] and `test_cockroachdb_live.py` verifies `crdb_version`, `--cluster=<id>` routing [^pg-config], `SAVEPOINT cockroach_restart` retry loops (`crdb_internal.force_retry`), and pooled `RESET ALL` cleanup against a real CockroachDB container.
  - Cloud SQL (`:3307`), AlloyDB (`:5433`), AWS RDS/Aurora DSQL SigV4, Azure Entra (`FEDAUTH`), and MSSQL `[MC-SQLR]` Browser resolution currently have only unit loopback tests. `test_gcp_cloud_db_live.py` and `test_multicloud_and_named_instance_live.py` expose explicit env-gated targets plus offline env-parser unit tests (`Refs #415`).
- **OKF Knowledge & Limitation Sync (`ch07:t06`–`t11`)**: Updates all knowledge and limitation chapters for `ch01` (`#397`, `#398`), `ch02` (`#418`, `#419`), `ch03` (`#400`, `#416`, `#417`), `ch04` (`#401`, `#403`, `#405`, `#408`, `#410`, `#412`), `ch05` (`#402`, `#404`, `#406`, `#407`), `ch06` (`#409`, `#411`, `#413`, `#414`), and `ch07` (`#396`, `#415`), explicitly listing every unverified live-cloud, Windows CI, or external vendor path.

### 1.2 Coordination & File Ownership

- Every task touches `<= 3` files (`files` + `tests`) with zero shared files across tasks in `ch07`.
- `t01` establishes `ConformanceGate` engine names and `pyproject.toml` markers before `t02`, `t03`, `t04`, and `t05`.
- `t06`, `t07`, and `t09` update `ch01`, `ch02`/`ch03` (SHM/broker), and `ch04`/`ch06` OKF docs independently; `t08` and `t10` wait for `t03`–`t05` so live env-var names and CockroachDB/dialer test paths are exact; `t11` runs last across `embeddings-limitations.md` and `polyglot-test-matrix.md` and executes `bb validate --okf --strict --json`, `make review-check`, and `make lint-all`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C7.R1`..`C7.R7`)

- **`C7.R1` (`#415` -> `ch07:t01`)**: Add `"bigquery"`, `"cockroachdb"`, `"databricks"`, and `"spanner"` (keeping Spangres under `"spanner"`) to `ConformanceGate.SUPPORTED_ENGINES` [^conformance-gate], register `live_cloud`, `live_gcp`, and `live_cockroachdb` markers in `pyproject.toml`, and update `src/py/tests/unit/db/test_conformance_gate.py`.
- **`C7.R2` (`#396` -> `ch07:t02`)**: Add `src/py/tests/integration/embeddings/__init__.py` and `test_gcp_embeddings_live.py` (`Refs #396`) exercising `VertexEmbedder` (`embed_query`, `embed_documents`, `embed_multimodal`, optional `gs://` part), `GeminiEmbedder` (`embed_query`, `embed_documents`, `embed_multimodal`), and `SyncGcpIdTokenCache`/`AsyncGcpIdTokenCache` under `VERTEBRA_LIVE_GCP_EMBEDDINGS=1` (per-function `@pytest.mark.live_cloud` and `@pytest.mark.live_gcp`), plus unmarked offline env-config unit tests in the same module [^google-embedder].
- **`C7.R3` (`#415` -> `ch07:t03`)**: Add `vtb_cockroachdb_config` in `src/py/tests/integration/conftest.py` [^integration-conftest] and `src/py/tests/integration/db/test_cockroachdb_live.py` (`@pytest.mark.driver_engine("cockroachdb")`, `@pytest.mark.live_cockroachdb`, `Refs #415`) verifying sync/async `crdb_version` queries, `--cluster=<id>` routing, `SAVEPOINT cockroach_restart` retry cycles, and `RESET ALL` pool returns against a real CockroachDB container.
- **`C7.R4` (`#415` -> `ch07:t04`)**: Add `src/py/tests/integration/db/test_gcp_cloud_db_live.py` (per-function `@pytest.mark.live_cloud` and `@pytest.mark.live_gcp`, `Refs #415`) covering Cloud SQL `:3307` (PostgreSQL, MySQL, MSSQL using each struct's exact Cloud SQL fields), AlloyDB `:5433` (`MetadataExchangeRequest`, IAM), BigQuery (`Refs #403`), and Spanner/Spangres (`Refs #405`). Include unmarked offline env-config resolution unit tests in the same module [^gcp-dialers].
- **`C7.R5` (`#415` -> `ch07:t05`)**: Add `src/py/tests/integration/db/test_multicloud_and_named_instance_live.py` (`@pytest.mark.live_cloud`, `Refs #415`) covering AWS RDS/Aurora DSQL SigV4, Azure Entra (`FEDAUTH` and PG/MySQL), and SQL Server `[MC-SQLR]` UDP `1434` named instances [^aws-dialers] [^azure-dialers] [^mssql-config], update `Makefile` (`db-conformance` + `live-cloud-test`) [^makefile], and add CockroachDB + opt-in `run_live_cloud` dispatch support in `.github/workflows/ci-full.yml` [^ci-full].
- **`C7.R6` (`ch01`–`ch06` -> `ch07:t06`–`t10`)**: Sync all OKF domain and limitation chapters for bundler import resolution (`#397`), WASI 0.2 (`#398`), Windows SHM (`#418`), TTL SHM cache eviction (`#419`), `pgoutput` v2 (`#400`), multi-engine change streams (`#416`), and pinned non-Postgres broker capsules (`#417`). Also sync SQLAlchemy dialects (`#401`–`#412`), Django backends (`#402`–`#407`), and SQLSpec adapters (`#409`–`#414`), noting every unverified cloud/vendor path.
- **`C7.R7` (`#396`, `#415` -> `ch07:t11`)**: Update `.agents/bundles/knowledge/domains/agent/embeddings-limitations.md` and `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` for live Google Cloud embeddings, CockroachDB, cloud dialer targets, and `ConformanceGate`, and pass `bb validate --okf --strict --json`, `make review-check`, `make core-wheel-check`, and `make lint-all` [^workflow].

### Non-Goals

- Do not link `#396`, `#415`, or cloud-only dialect/backend verification with `Closes`; use `Refs`.
- Do not make live cloud tests run unconditionally in PR CI or require cloud secrets in `ci.yml`.
- Do not modify `src/py/vertebra/` production modules in `ch07`; all production changes belong to `ch01`–`ch06`.

### Failure Modes & Invariants

- **Offline CI Network Failures**: Any new integration test that constructs `AsyncGcpTokenCache`, dials Vertex/Gemini/Cloud SQL/AlloyDB/AWS/Azure, or starts a Docker container without checking its opt-in env vars breaks offline `pytest src/py/tests/integration` runs. Every fixture and test must skip via `pytest.skip(...)` before creating sockets, clients, or containers when env vars are unset.
- **Zero-Skip `ConformanceGate` Regressions**: When `VERTEBRA_CONFORMANCE_ENGINES=cockroachdb` is set in `make db-conformance`, every selected test in `test_cockroachdb_live.py` must execute without skipping or xfailing; conversely, when `VERTEBRA_CONFORMANCE_ENGINES=mysql` is set, `ConformanceGate.selects` must deselect CockroachDB and cloud tests cleanly.
- **OKF Bundle & Privacy Validation Drift**: Leaving stale limitation claims, unquoted SHA/colon frontmatter values, >40-line truth blocks, broken `repo:` URIs, or manual `[^id]:` definitions in `knowledge/**` breaks `bb validate --okf --strict` or `make review-check`.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Live Cloud & Vendor Test Gating (`#396`, `#415`) | Dedicated env-gated integration modules (`test_gcp_embeddings_live.py`, `test_cockroachdb_live.py`, `test_gcp_cloud_db_live.py`, `test_multicloud_and_named_instance_live.py`) using `pytest.mark.live_*` and `ConformanceGate` [^conformance-gate] | (B) Inline live calls inside existing unit suites (`test_google_embedders.py`, `test_aws.py`); (C) Mock cloud calls and mark `#396`/`#415` `Closes` | **Depth:** high (real end-to-end harnesses separable via `-m` and env vars); **Locality:** isolated in `tests/integration/`; **Adapters:** `0`, avoiding offline CI failures of (B) and false closure of (C). |
| CockroachDB Container Harness (`#415`) | Reuse `pytest-databases` `cockroachdb_service` via `vtb_cockroachdb_config` in `conftest.py` [^integration-conftest] + `test_cockroachdb_live.py` | (B) Hand-roll `docker run` subprocess logic inside `test_cockroachdb_live.py`; (C) Fold CockroachDB into `test_driver_conformance.py` `ENGINE_SPECS` | **Depth:** high (exercises `--cluster`, `cockroach_restart`, and `RESET ALL` without mutating existing PG conformance IDs); **Locality:** 1 fixture + 1 test file; **Adapters:** `0` custom Docker wrappers. |
| OKF Knowledge & Limitation Sync (`ch01`–`ch07`) | Split 17 target knowledge files across 6 single-responsibility doc tasks (`t06`–`t11`, `<= 3` files each) | (B) Single 17-file doc task; (C) Let `ch01`–`ch06` edit shared limitation docs concurrently | **Depth:** high (each task verifies live post-`ch06` code seams within budget); **Locality:** zero shared files; **Adapters:** `0`, avoiding merge conflicts of (C) and worker truncation of (B). |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[6/6 document groups complete]`

| Target | Planned Update | Owning Task |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/frontend/{client-and-packaging-limitations,bundler-and-client-sdk,wasm}.md` | Update for multi-file native bundler import resolution (`#397`) and WASI 0.2 Component Model linking (`#398`) | `"ch07:t06"` |
| `.agents/bundles/knowledge/domains/data/{shm-broker-limitations,broker-and-shm-leases}.md`, `gotchas/shm-and-cross-platform-ipc.md` | Update for Windows SHM/Named-Pipe IPC (`#418`), TTL-aware `SharedCache` eviction (`#419`), pinned non-Postgres broker capsules (`#417`), and CI-only Windows caveats | `"ch07:t07"` |
| `.agents/bundles/knowledge/domains/data/{postgres-limitations,query-pipeline-cdc-and-tenancy,database-drivers-and-dialers}.md` | Update for `pgoutput` v2 (`#400`), multi-engine change streams (`#416`), CockroachDB live container coverage (`#415`), and unverified vendor CDC/dialer paths | `"ch07:t08"` |
| `.agents/bundles/knowledge/domains/extensions/{sqlalchemy-limitations,sqlspec-limitations,sqlspec-alchemy-and-dialects}.md` | Remove resolved `duckdb-engine`/`sqlalchemy-bigquery`/`sqlalchemy-spanner` limits, document `48` dialects (`#401`–`#412`) and `12` SQLSpec adapters (`#409`–`#414`), and record unverified cloud/vendor paths | `"ch07:t09"` |
| `.agents/bundles/knowledge/domains/{framework/framework-extension-limitations,extensions/litestar,data/database-driver-limitations}.md` | Document Django backends (`#402`–`#407`), update CockroachDB/cloud-dialer live test status (`#415`), and catalog remaining unverified live-cloud/vendor paths | `"ch07:t10"` |
| `.agents/bundles/knowledge/{domains/agent/embeddings-limitations,testing/polyglot-test-matrix}.md` | Document opt-in live Google Cloud embeddings (`#396`), expanded `ConformanceGate`, `live_*` markers, CockroachDB/cloud targets (`#415`), and pass strict OKF validation | `"ch07:t11"` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C7.R1` `ConformanceGate` & markers | `#415` | `"ch07:t01"` | `conformance_gate.py`, `pyproject.toml`, `test_conformance_gate.py` | `uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short` |
| `C7.R2` Live Google Cloud embeddings (`Refs`) | `#396` | `"ch07:t02"` | `integration/embeddings/__init__.py`, `test_gcp_embeddings_live.py` | `uv run --no-sync pytest src/py/tests/integration/embeddings/test_gcp_embeddings_live.py -q --tb=short -rs` |
| `C7.R3` CockroachDB container suite (`Refs`) | `#415` | `"ch07:t03"` | `integration/conftest.py`, `test_cockroachdb_live.py` | `uv run --no-sync pytest src/py/tests/integration/db/test_cockroachdb_live.py -q --tb=short` |
| `C7.R4` Cloud SQL, AlloyDB, BQ & Spanner (`Refs`) | `#415` | `"ch07:t04"` | `test_gcp_cloud_db_live.py` | `uv run --no-sync pytest src/py/tests/integration/db/test_gcp_cloud_db_live.py -q --tb=short -rs` |
| `C7.R5` AWS, Azure, MSSQL `[MC-SQLR]` & CI (`Refs`) | `#415` | `"ch07:t05"` | `test_multicloud_and_named_instance_live.py`, `Makefile`, `ci-full.yml` | `uv run --no-sync pytest src/py/tests/integration/db/test_multicloud_and_named_instance_live.py -q --tb=short` |
| `C7.R6` Frontend & WASM OKF docs | `#397`, `#398` | `"ch07:t06"` | `client-and-packaging-limitations.md`, `bundler-and-client-sdk.md`, `wasm.md` | `bb validate --okf --strict --json` |
| `C7.R6` SHM, Windows IPC & Broker OKF docs | `#417`–`#419` | `"ch07:t07"` | `shm-broker-limitations.md`, `shm-and-cross-platform-ipc.md`, `broker-and-shm-leases.md` | `bb validate --okf --strict --json` |
| `C7.R6` CDC, Postgres & Dialers OKF docs | `#400`, `#415`, `#416` | `"ch07:t08"` | `postgres-limitations.md`, `query-pipeline-cdc-and-tenancy.md`, `database-drivers-and-dialers.md` | `bb validate --okf --strict --json` |
| `C7.R6` SQLAlchemy & SQLSpec OKF docs | `#401`–`#414` | `"ch07:t09"` | `sqlalchemy-limitations.md`, `sqlspec-limitations.md`, `sqlspec-alchemy-and-dialects.md` | `bb validate --okf --strict --json` |
| `C7.R6` Django & Driver Limitations OKF docs | `#402`–`#407`, `#415` | `"ch07:t10"` | `framework-extension-limitations.md`, `litestar.md`, `database-driver-limitations.md` | `bb validate --okf --strict --json` |
| `C7.R7` Embeddings, Test Matrix & Final Checks | `#396`, `#415` | `"ch07:t11"` | `embeddings-limitations.md`, `polyglot-test-matrix.md` | `bb validate --okf --strict --json && make review-check && make lint-all` |

## 5. Implementation Plan

### Tasks

- [x] [7d76117] `"ch07:t01"` — `#415`: Expand `ConformanceGate.SUPPORTED_ENGINES`, register `live_*` markers in `pyproject.toml`, and update `test_conformance_gate.py` (`tasks/t01-conformance-gate-and-live-markers.md`)
- [x] [7d76117] `"ch07:t02"` — `#396`: Add opt-in `test_gcp_embeddings_live.py` (`VertexEmbedder`, `GeminiEmbedder`, multimodal, OIDC) and offline env-config unit tests (`tasks/t02-live-gcp-embeddings-suite.md`)
- [x] [7d76117] `"ch07:t03"` — `#415`: Wire `vtb_cockroachdb_config` in `conftest.py` and add `test_cockroachdb_live.py` (`--cluster`, `cockroach_restart`, `RESET ALL`) (`tasks/t03-cockroachdb-container-suite.md`)
- [x] [7d76117] `"ch07:t04"` — `#415`: Add opt-in `test_gcp_cloud_db_live.py` (Cloud SQL `:3307`, AlloyDB `:5433`, BigQuery, Spanner) and offline env-config unit tests (`tasks/t04-gcp-cloud-db-live-suite.md`)
- [x] [7d76117] `"ch07:t05"` — `#415`: Add opt-in `test_multicloud_and_named_instance_live.py` (AWS RDS/DSQL, Azure Entra/`FEDAUTH`, MSSQL `[MC-SQLR]`), update `Makefile`, and update `ci-full.yml` (`tasks/t05-multicloud-mssql-browser-and-ci.md`)
- [x] [7d76117] `"ch07:t06"` — Sync frontend bundler (`#397`) and WASI 0.2 (`#398`) OKF knowledge and limitation chapters (`tasks/t06-sync-frontend-wasm-okf-docs.md`)
- [x] [7d76117] `"ch07:t07"` — Sync Windows SHM (`#418`), TTL cache eviction (`#419`), and pinned broker capsule (`#417`) OKF chapters (`tasks/t07-sync-shm-broker-okf-docs.md`)
- [x] [7d76117] `"ch07:t08"` — Sync `pgoutput` v2 (`#400`), multi-engine CDC (`#416`), CockroachDB, and cloud dialer (`#415`) OKF chapters (`tasks/t08-sync-cdc-postgres-dialers-okf-docs.md`)
- [x] [7d76117] `"ch07:t09"` — Sync SQLAlchemy dialect (`#401`–`#412`) and SQLSpec adapter (`#409`–`#414`) OKF chapters (`tasks/t09-sync-sqlalchemy-sqlspec-okf-docs.md`)
- [x] [7d76117] `"ch07:t10"` — Sync Django backend (`#402`–`#407`) and cross-driver unverified-path limitation chapters (`tasks/t10-sync-django-driver-limitations-okf-docs.md`)
- [x] [7d76117] `"ch07:t11"` — Sync `embeddings-limitations.md` (`#396`) and `polyglot-test-matrix.md` (`#415`), and run final OKF, review, wheel, and lint checks (`tasks/t11-sync-embeddings-test-matrix-and-validate.md`)

### Chapter Verification Checkpoint

After `"ch07:t11"` completes, verify all opt-in live suites skip cleanly offline, run CockroachDB conformance if a Docker daemon is available (`make db-conformance ENGINE=cockroachdb`), and execute the final release checks:

```bash
uv run --no-sync ruff check src/py/tests/integration/conformance_gate.py src/py/tests/integration/conftest.py src/py/tests/integration/embeddings/ src/py/tests/integration/db/test_cockroachdb_live.py src/py/tests/integration/db/test_gcp_cloud_db_live.py src/py/tests/integration/db/test_multicloud_and_named_instance_live.py src/py/tests/unit/db/test_conformance_gate.py
uv run --no-sync mypy src/py/tests/integration/conformance_gate.py src/py/tests/integration/conftest.py src/py/tests/integration/embeddings/ src/py/tests/integration/db/test_cockroachdb_live.py src/py/tests/integration/db/test_gcp_cloud_db_live.py src/py/tests/integration/db/test_multicloud_and_named_instance_live.py src/py/tests/unit/db/test_conformance_gate.py
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py src/py/tests/integration/embeddings/test_gcp_embeddings_live.py src/py/tests/integration/db/test_cockroachdb_live.py src/py/tests/integration/db/test_gcp_cloud_db_live.py src/py/tests/integration/db/test_multicloud_and_named_instance_live.py -q --tb=short -rs
bb validate --okf --strict --json
make review-check
make core-wheel-check
make lint-all
```

## 6. Current State & Remaining Plan Snapshot

Chapter `ch07-live-cloud-and-db-tests` is complete (`status: implemented`, `state: completed`): all 11 tasks (`"ch07:t01"` through `"ch07:t11"`) are implemented, independently reviewed, and verified offline, with all 17 OKF knowledge and limitation chapters synchronized and passing `bb okf validate --strict --json`. Live Google Cloud, AWS, Azure, MSSQL named-instance, and CockroachDB container endpoints remain opt-in (`Refs #396`, `Refs #415`) and are recorded in the corresponding OKF limitation chapters.
