---
type: Task
id: "ch12:t12"
chapter_id: ch12-packaging-and-docs
title: "Sync BigQuery/Spanner, Valkey, and SHM broker limitation chapters (#529)"
description: "Update gcp-bigquery-and-spanner-drivers.md, valkey-limitations.md, and shm-broker-limitations.md after ch05, ch07, and ch08, explicitly recording pinned gRPC TLS gaps for #486 and #538."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md:146-192"
  - ".agents/bundles/knowledge/domains/data/valkey-limitations.md:37-55"
  - ".agents/bundles/knowledge/domains/data/shm-broker-limitations.md:60-77"
files:
  - .agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
  - .agents/bundles/knowledge/domains/data/valkey-limitations.md
  - .agents/bundles/knowledge/domains/data/shm-broker-limitations.md
tests: []
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: gcp-bq-spanner
    resource: "repo:.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md"
    title: "GCP BigQuery and Spanner native driver architecture and boundaries"
  - id: valkey-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/valkey-limitations.md"
    title: "Valkey native driver limitations"
  - id: shm-broker-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/shm-broker-limitations.md"
    title: "Shared-memory broker and cross-process DB-API limitations"
tags:
  - okf-docs
  - limitations
  - bigquery
  - spanner
  - valkey
  - shm-broker
  - issue-529
---

## Objective & Scope Boundary

Sync `gcp-bigquery-and-spanner-drivers.md`, `valkey-limitations.md`, and `shm-broker-limitations.md` against live source after `ch05`, `ch07`, and `ch08`, including the upstream pinned-crate gRPC TLS gaps that keep `#486` and `#538` marked `Refs` in `ch07`.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md`, `.agents/bundles/knowledge/domains/data/valkey-limitations.md`, and `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md:146-192` — `vertebra-bigquery`, `vertebra-spanner`, `gcp_auth/`, and `client.rs` REST/gRPC TLS notes[^gcp-bq-spanner]
- `.agents/bundles/knowledge/domains/data/valkey-limitations.md:37-55` — Sentinel credential forwarding, pub/sub sockets, RESP2 tracking, and Streams queue notes[^valkey-limits]
- `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md:60-77` — `BrokerEngineDiscovery` capsule list, DB-API `autocommit=False` on BigQuery/Spanner, `MAX_POOL_PARTITIONS`, and `MAX_OWNED_SEGMENTS`[^shm-broker-limits]

## Contracts & Edge Cases

1. **`domains/data/gcp-bigquery-and-spanner-drivers.md`**:
   - Sync `ch05` and `ch07` updates (BigQuery `create_session`/`pipeline()`/tenant settings/WIF certificate sources and non-`aws1` environments, Spanner `lazy_begin`/`pipeline()`/CTE DML/Spangres `OPTIONS`).
   - Explicitly record both upstream pinned-crate gRPC TLS gaps (tracking `#538` and `#486` as `Refs`, not `Closes`):
     - BigQuery Storage Read/Write gRPC `ca_pem` and `tls_profile` gap in pinned `google-cloud-bigquery = "=0.19.0"` (`#538`), where custom CA and `TlsProfile` apply to REST v2 while the pinned Storage gRPC client exposes no custom `rustls::ClientConfig` hook.
     - Spanner gRPC `TlsProfile::Strict` gap in pinned `google-cloud-spanner = "=0.34.8-preview"` / `tonic 0.14` (`#486`), where strict PQ/TLS 1.3 profile wiring is blocked on upstream `tonic` / `google-cloud-spanner` client-config exposure.
2. **`domains/data/valkey-limitations.md`**:
   - Sync `ch07` updates for Sentinel credential forwarding (`discover_sentinel_master`), shared RESP3 pub/sub socket support, RESP2 `CLIENT TRACKING`, and `RespConfig` limit forwarding against live `vertebra-valkey` and `vertebra-resp` source.
   - Verify Valkey Streams `XAUTOCLAIM` and cluster `{hash_tag}` operational notes stay accurate.
3. **`domains/data/shm-broker-limitations.md`**:
   - Sync `ch05` and `ch08` updates: `SyncDBAPIConnection`/`AsyncDBAPIConnection` transaction support on BigQuery/Spanner/Databricks, `BrokerEngineDiscovery` loading Db2 and Sybase capsules (`vertebra._db2`, `vertebra._sybase`), configurable pool partitions and tracked SHM segments, and multi-URL broker routing.
   - Retain verified Unix-only `SCM_RIGHTS` and macOS `PSHMNAMLEN` boundaries.

## Test Matrix

- Every updated bullet matches post-`ch08` live code with verified `sources:` `repo:` URIs.
- Both `#538` and `#486` upstream gRPC TLS gaps are explicitly recorded with `Refs` framing in `gcp-bigquery-and-spanner-drivers.md`.
- `bb okf validate --strict --json` reports zero errors on all three files.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- `gcp-bigquery-and-spanner-drivers.md` explicitly records the pinned `google-cloud-bigquery = "=0.19.0"` (`#538`) and `google-cloud-spanner = "=0.34.8-preview"` / `tonic 0.14` (`#486`) gRPC TLS gaps.
- `valkey-limitations.md` and `shm-broker-limitations.md` reflect `ch05`, `ch07`, and `ch08` fixes accurately.
- `bb okf validate --strict --json` and `make review-check` pass with zero findings.
