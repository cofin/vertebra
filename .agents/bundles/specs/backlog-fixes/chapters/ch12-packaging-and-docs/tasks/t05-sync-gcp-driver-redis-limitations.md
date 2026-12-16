---
type: Task
id: "ch12:t05"
chapter_id: ch12-packaging-and-docs
title: "Update Google Cloud auth, driver count, and Redis limitation chapters (#529)"
description: "Fix stale claims in embeddings-limitations.md, database-driver-limitations.md, and redis-limitations.md against live source code and ch04-ch07 changes."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/agent/embeddings-limitations.md:47-64"
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md:178-255"
  - ".agents/bundles/knowledge/domains/data/redis-limitations.md:38-64"
  - "src/rs/vertebra-core/src/gcp_auth/source.rs:1-40"
files:
  - .agents/bundles/knowledge/domains/agent/embeddings-limitations.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/domains/data/redis-limitations.md
tests: []
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: embeddings-limits
    resource: "repo:.agents/bundles/knowledge/domains/agent/embeddings-limitations.md"
    title: "Embeddings and GCP identity limitation chapter"
  - id: db-driver-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md"
    title: "Database driver limitation chapter"
  - id: redis-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/redis-limitations.md"
    title: "Redis native driver limitation chapter"
  - id: gcp-wif-source
    resource: "repo:src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json"
    title: "Google Cloud external_account workload identity federation parser"
tags:
  - okf-docs
  - limitations
  - drivers
  - redis
  - gcp
  - issue-529
---

## Objective & Scope Boundary

Resolve stale claims in `embeddings-limitations.md`, `database-driver-limitations.md`, and `redis-limitations.md` for GitHub issue `#529`, and record offline/unit-only test boundaries for live-service cloud and enterprise database features landed in `ch04`–`ch07`.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/agent/embeddings-limitations.md`, `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`, and `.agents/bundles/knowledge/domains/data/redis-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/agent/embeddings-limitations.md:47-64` — `external_account` WIF claim on line 51[^embeddings-limits]
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md:178-255` — companion wheel count (`ten`), cursor context managers, `TlsProfile`, AWS credential chains, and Oracle SEPS notes[^db-driver-limits]
- `.agents/bundles/knowledge/domains/data/redis-limitations.md:38-64` — `Redis 5.0+` `XAUTOCLAIM` claim on line 50, RESP2 tracking, and Sentinel auth forwarding[^redis-limits]
- `src/rs/vertebra-core/src/gcp_auth/source.rs:1-40` — `external_account` parser and supported credential sources[^gcp-wif-source]

## Contracts & Edge Cases

1. **`embeddings-limitations.md`**:
   - Replace the outdated claim on line 51 that `external_account` raises `GoogleCloudAuthError` (`GCP_AUTH_CONFIG_INVALID`) with accurate live behavior referencing `src/rs/vertebra-core/src/gcp_auth/source.rs` (`parse_external_account_json` and supported WIF file/URL/metadata sources after `ch07`, noting only unsupported sources such as `executable` if still restricted in live code).
2. **`database-driver-limitations.md`**:
   - Update line 181 from `"All ten optional database wheels"` to the actual live counts (`14` optional database/cache wheels alongside `storage` and `bundler` for `16` total companion distributions).
   - Verify and sync `ch04`–`ch07` updates against live code: native cursor sync/async context manager support (`db/driver/_common.py`), `TlsProfile` (`SECP384R1MLKEM1024`, `ca_pem`, `tls_profile` across BigQuery/Spanner/storage/HTTPS), AWS `credential_process`/SSO/`source_profile` support, Oracle 3DES PKCS#12 SEPS support, BigQuery `create_session`, Spanner `lazy_begin`, and MSSQL `nextset`/`ca_pem`.
   - Record clear offline mock/unit verification notes for cloud dialers, GSSAPI/Entra/SEPS auth, and external cloud DB features that lack live-service CI coverage.
3. **`redis-limitations.md`**:
   - Update line 50 so `XREADGROUP` and `XACK` note Redis `5.0+` while `XAUTOCLAIM` accurately cites Redis `6.2+`.
   - Verify and sync Sentinel credential forwarding (`discover_sentinel_master`) and RESP2 `CLIENT TRACKING` behavior against live `ch07` code.

## Test Matrix

- Every updated claim in the three limitation chapters matches live source symbols and line behavior.
- `bb okf validate --strict --json` reports zero errors or trust-currency warnings on all three files.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- No stale `external_account` rejection, `"ten optional database wheels"`, or `"Redis 5.0+ ... XAUTOCLAIM"` claims remain.
- Live-service-only cloud/enterprise driver paths are accurately documented as offline unit-tested.
- `bb okf validate --strict --json` passes with zero findings.
