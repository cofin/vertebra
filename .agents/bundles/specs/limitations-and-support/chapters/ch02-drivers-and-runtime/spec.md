---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch02-drivers-and-runtime
title: "Preserve driver data and isolate workspace TLS"
description: "Keep database values and diagnostics intact, isolate connection policy and move callback inspection out of dispatch."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 3
last_reviewed_commit: "a004684f"
created_at: 2026-12-19T01:50:01Z
tags: [databases, compatibility, runtime]
sources:
  - id: scale
    resource: "repo:src/rs/vertebra-sybase/src/arrow_export.rs::rescale_decimal"
    title: "Decimal reduction"
  - id: memory
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "Connection ownership"
  - id: workspace
    resource: "repo:src/rs/vertebra-databricks/src/client.rs::DatabricksClient"
    title: "Workspace transport selection"
  - id: download
    resource: "repo:src/rs/vertebra-databricks/src/download.rs::PresignedDownloader"
    title: "Anonymous download transport"
  - id: runtime
    resource: "repo:src/py/vertebra/server/dispatch/exceptions.py::_coerce_with_callback"
    title: "Exception response binding"
---
# Preserve driver data and isolate workspace TLS

## 1. Specification, Context & Provenance

<!-- truth: start -->
A smaller decimal scale can discard digits.[^scale] DuckDB opens an independent in-memory connection even for named targets.[^memory]

Databricks selects a workspace transport separately from the download client.[^workspace][^download] Keep that boundary when adding client certificates.

Exception dispatch inspects a response callable while handling errors.[^runtime] Resolve its signature before dispatch instead.
<!-- truth: end -->

This chapter implements R2 of the [root specification](../../spec.md) after the support baseline passes review.

## 2. Requirements, Concrete Contracts & Architecture

**R2a. Exact values and diagnostics.** Reject nonzero discarded digits and invalid explicit Spanner types before publication or execution. Export representable Db2 fixed decimals as Decimal128. Preserve every BigQuery commit failure in service order. Test Spangres routing locally, independently of vendor syntax acceptance.

**R2b. DuckDB lifetime and time zones.** Share a named in-memory seed only while a pool in the same process owns it. Clone sessions rather than sharing transactions. Carry the declared timezone of each nested timestamp through point and cursor reads.

**R2c. Workspace authentication.** Accept paired `client_cert_pem` and `client_key_pem` as bytes or text, both absent by default. Require HTTPS for an identity or `tls_profile="strict"`. Default to `compatible`. Separate pools by identity fingerprint and profile. Keep the workspace bearer and identity off downloads and redirect hops. Preserve error attributes and classify transient Thrift failures without replay.

**R2d. Connection defaults.** Expose independent Redis `read_from_replicas` and `enable_capa_redirect` options, both false by default. Resolve implicit AWS trust only against the final remote target. Explicit CA choices take precedence.

**R2e. Runtime isolation.** Test first import in a fresh interpreter. Bind middleware callback shape once and preserve per-request arguments, status and request IDs.

### Alternatives Considered

Scores run from 1 to 5. Higher depth hides more policy. Higher locality means fewer edits for a policy change. Counts cover authenticated transports at `repo:src/rs/vertebra-databricks/src/client.rs::DatabricksClient`.[^workspace]

| Interface | Depth | Locality | Adapters | Decision |
| --- | --- | --- | --- | --- |
| Workspace TLS value consumed by REST and Thrift | 5 | 5 | 2 | Choose. One validation rule keeps the downloader anonymous. |
| Independent PEM parsers in each transport | 3 | 2 | 2 | Reject. Profile checks and error handling can diverge. |
| One client for workspace calls and downloads | 4 | 5 | 1 | Reject. Removing headers cannot remove a TLS identity.[^download] |

### Non-Goals

No cross-process DuckDB sharing, vendor grammar guarantees, Valkey default changes, broker wire changes or automatic retries.

### Failure Modes

Reject incompatible live catalog options without opening files. Reject invalid identities without logging PEM, bearer or signed URL material. Stop on workspace redirects. Report skipped emulator checks separately from successful local routing. Never call a failing coercer twice.

## 3. Documentation & OKF Knowledge Plan

Supply passing checks and remaining exceptions to chapter 7 for `knowledge/domains/data/rust-driver-crate-limitations.md`, `knowledge/domains/data/database-driver-limitations.md`, `knowledge/domains/extensions/sqlspec-limitations.md` and `docs/changelog/index.md`. Identify the Arrow schema change, process lifetime, TLS defaults and any unavailable vendor evidence. Leave support records unchanged until verification.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Worksheets | Observable check |
| --- | --- | --- |
| R2a | t01, t02, t03, t04, t05, t06 | Loss fails, exact values survive, CTE routing works offline and both stream errors reach the caller. |
| R2b | t07, t08, t09 | Two sessions read one table without a file. Only timezone-bearing children return aware UTC values. |
| R2c | t10, t11, t12, t13, t14 | The workspace sees both credentials. The download origin sees neither. SQLSTATE takes precedence. |
| R2d | t15, t16, t17, t18 | Redis flags vary independently and replacing a remote host drops implicit trust. |
| R2e | t19, t20 | Startup attempts no optional framework imports and error dispatch performs no signature inspection. |

## 5. Implementation Plan

- [x] [2e5df178] [t01: Reject lossy Sybase decimal conversion](tasks/t01-sybase-scale.md)
- [x] [2e5df178] [t02: Preserve Db2 precision in Arrow batches](tasks/t02-db2-decimal.md)
- [x] [2e5df178] [t03: Reject unknown Spanner parameter types](tasks/t03-spanner-types.md)
- [x] [2e5df178] [t04: Classify statements after recursive CTE clauses](tasks/t04-spangres-cte.md)
- [x] [2e5df178] [t05: Measure Spangres syntax support separately](tasks/t05-spangres-vendor.md)
- [x] [2e5df178] [t06: Report every rejected BigQuery stream](tasks/t06-writer-errors.md)
- [x] [60b9a1b1] [t07: Share named DuckDB memory within the process](tasks/t07-duckdb-memory.md)
- [x] [60b9a1b1] [t08: Decode nested DuckDB timestamps by child type](tasks/t08-duckdb-hints.md)
- [x] [60b9a1b1] [t09: Preserve UTC across DuckDB cursor fetches](tasks/t09-duckdb-fetch.md)
- [x] [60b9a1b1] [t10: Limit client identity to workspace HTTP clients](tasks/t10-workspace-tls.md)
- [x] [60b9a1b1] [t11: Expose matching native workspace TLS options](tasks/t11-native-tls.md)
- [x] [bcca37b7] [t12: Separate Databricks pools by TLS identity](tasks/t12-workspace-config.md)
- [x] [bcca37b7] [t13: Prove download and redirect origin isolation](tasks/t13-origin-isolation.md)
- [x] [60b9a1b1] [t14: Distinguish transient Thrift failures](tasks/t14-thrift-errors.md)
- [x] [60b9a1b1] [t15: Pass replica reads and redirect negotiation to RESP](tasks/t15-redis-native.md)
- [x] [bcca37b7] [t16: Expose Redis routing flags in Python](tasks/t16-redis-config.md)
- [x] [bcca37b7] [t17: Resolve MySQL trust after host selection](tasks/t17-mysql-trust.md)
- [x] [bcca37b7] [t18: Verify PostgreSQL trust against final targets](tasks/t18-postgres-trust.md)
- [x] [bcca37b7] [t19: Check native SQLSpec isolation before first import](tasks/t19-sqlspec-import.md)
- [x] [bcca37b7] [t20: Bind response callback shape before exception dispatch](tasks/t20-exception-arity.md)
- [x] [2e5df178] [t21: Fix MongoDB/Databricks data consistency and trim unused Cargo deps](tasks/t21-driver-consistency-and-cargo.md)
- [x] [2e5df178] [t22: Support explicit session attribute clearing in vertebra-oracle](tasks/t22-oracle-session-clear.md)

Run independent worksheets in parallel. Follow `depends_on` for shared files. Rust tests in the same source module use its existing test section. Rebuild native extensions with `make dev` before Python integration checks. Run the worksheet commands and these combined checks from the repository root in an isolated test environment.

```sh
make rs-test
make databricks-test duckdb-test sybase-test db2-test redis-test valkey-test
uv run --no-sync ruff check src/py/vertebra
uv run --no-sync pytest -q --tb=short src/py/tests/unit/db/adapters/{postgres,mysql,spanner,duckdb,databricks,redis_valkey} src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/server
```

## 6. Current State & Remaining Plan Snapshot

All 22 tasks are completed as of `bcca37b7` (pending Lane 2 independent review).
