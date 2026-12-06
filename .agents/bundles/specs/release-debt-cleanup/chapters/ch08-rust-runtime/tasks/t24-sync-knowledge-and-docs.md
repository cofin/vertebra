---
type: Task
id: "ch08-rust-runtime:t24"
chapter_id: ch08-rust-runtime
title: "Sync knowledge chapter paths and symbols"
description: "Repoint knowledge chapter sources and links from split Rust files to their new module paths, remove deleted symbols, and confirm CHANGELOG coverage for the chapter."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch08-rust-runtime:t01"
  - "ch08-rust-runtime:t02"
  - "ch08-rust-runtime:t03"
  - "ch08-rust-runtime:t04"
  - "ch08-rust-runtime:t05"
  - "ch08-rust-runtime:t06"
  - "ch08-rust-runtime:t07"
  - "ch08-rust-runtime:t08"
  - "ch08-rust-runtime:t09"
  - "ch08-rust-runtime:t10"
  - "ch08-rust-runtime:t11"
  - "ch08-rust-runtime:t12"
  - "ch08-rust-runtime:t13"
  - "ch08-rust-runtime:t14"
  - "ch08-rust-runtime:t15"
  - "ch08-rust-runtime:t16"
  - "ch08-rust-runtime:t17"
  - "ch08-rust-runtime:t18"
  - "ch08-rust-runtime:t19"
read_set:
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/domains/ipc/transport-and-rings.md
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
files:
  - .agents/bundles/knowledge/architecture/http/outbound-http-client.md
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md
  - .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
  - .agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
  - .agents/bundles/knowledge/domains/data/shm-broker-limitations.md
  - .agents/bundles/knowledge/domains/extensions/alchemy-limitations.md
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
  - .agents/bundles/knowledge/domains/ipc/transport-and-rings.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - CHANGELOG.md
tests: []
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: e7a6b570
verification_evidence: "30 knowledge/skill files repointed to split Rust paths, 0 stale paths, review_setup validate + catalog lint pass"
updated_at: "2026-12-06T09:25:00Z"
commit: e7a6b570
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R9 Docs in step and section 3 documentation plan"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch08-rust-runtime/spec.md
    title: "Chapter documentation plan"
tags:
  - docs
  - knowledge
  - rust
---

# Sync knowledge chapter paths and symbols

## Objective & Scope Boundary

Bring `.agents/bundles/knowledge/**` in line with the moved and deleted Rust items from this chapter's internal tasks (`t01`–`t19`) [^root-spec] [^chapter-spec]. Approved public-change tasks `t20` to `t23` update their own docs and CHANGELOG lines. No production code changes.

## Bounded Read Manifest

- Each file in `files:` cites one of `vertebra-core/src/broker.rs`, `gcp_auth.rs`, `guards.rs`, `outbound/sigv4.rs`, vertebra-py `db.rs` or `asgi.rs`, or storage `store.rs` (grep at plan time).
- Commit messages of `t01` to `t19` for deleted and renamed symbols.

## Contracts & Edge Cases

- Repoint each `sources:` `resource` and inline link to the new file that holds the cited code (for example `src/rs/vertebra-core/src/broker/lease.rs`). Keep the source `id` stable when a footnote uses it; update the `[^id]:` footnote text to the new path.
- Remove deleted symbols (`validate_jwt`, `RateLimiter` in core guards, `dispatch_shm`, wrapper names, `current_unix_ms`) from prose. Mention `vertebra-core/src/sigv4.rs` and `util.rs` helpers where the chapter describes signing or clocks.
- Do not add `verified:` entries or bump `generated:`; the archive step owns that.
- Keep OKF rules: no standalone `---` body rules, no history notes, truth blocks at most 40 lines.
- `CHANGELOG.md` gets no entry for equivalent internal Rust changes. Approved public-change tasks `t20` to `t23` run after this task and write their own CHANGELOG and knowledge edits.
- If any `docs/**` page cites a moved Rust path, update it too and add the file to the commit.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No stale paths | `git grep -n -e 'vertebra-core/src/broker.rs' -e 'vertebra-core/src/gcp_auth.rs' -e 'vertebra-core/src/guards.rs' -e 'vertebra-py/src/db.rs' -e 'vertebra-py/src/asgi.rs' -e 'vertebra-storage/src/store.rs' -- .agents docs AGENTS.md` | Only hits inside this spec's research and chapter files. |
| Footnote parity | Each edited knowledge file | Every `sources:` id has one `[^id]:` footnote and every local path exists. |

## Verification

```bash
git grep -n -e 'vertebra-core/src/broker.rs' -e 'vertebra-core/src/gcp_auth.rs' -e 'vertebra-core/src/guards.rs' -e 'vertebra-py/src/db.rs' -e 'vertebra-py/src/asgi.rs' -e 'vertebra-storage/src/store.rs' -- .agents/bundles/knowledge docs AGENTS.md
```

Then run `/flow:validate` on the bundle.

## Acceptance Criteria

- The grep returns no hits in knowledge chapters, `docs/`, or `AGENTS.md`.
- Every edited knowledge file passes `/flow:validate`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R9 Docs in step and section 3 documentation plan.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch08-rust-runtime/spec.md` — Chapter documentation plan.
