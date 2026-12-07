---
type: Task
id: "ch09-rust-drivers:t34"
chapter_id: ch09-rust-drivers
title: "Sync knowledge chapters and CHANGELOG.md"
description: "Update knowledge chapters that cite moved Rust driver paths and add the internal CHANGELOG entry for the shared vertebra-db helpers."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch09-rust-drivers:t22"
  - "ch09-rust-drivers:t23"
  - "ch09-rust-drivers:t24"
  - "ch09-rust-drivers:t25"
  - "ch09-rust-drivers:t26"
  - "ch09-rust-drivers:t27"
  - "ch09-rust-drivers:t28"
  - "ch09-rust-drivers:t29"
read_set:
  - ".agents/bundles/knowledge/domains/data/postgres-native-driver.md"
  - ".agents/bundles/knowledge/domains/data/postgres-limitations.md"
  - ".agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md"
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md"
  - ".agents/bundles/knowledge/domains/data/sqlite-limitations.md"
  - ".agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md"
  - "CHANGELOG.md"
files:
  - ".agents/bundles/knowledge/domains/data/postgres-native-driver.md"
  - ".agents/bundles/knowledge/domains/data/postgres-limitations.md"
  - ".agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md"
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md"
  - ".agents/bundles/knowledge/domains/data/sqlite-limitations.md"
  - ".agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md"
  - "CHANGELOG.md"
  - ".agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md"
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 99598eb2
last_verified_commit: 19dc7258
verification_evidence: "7 knowledge chapters + changelog sync + 31 docs tooling tests + validate 0 errors"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - docs
  - knowledge
---

# Sync knowledge chapters and CHANGELOG.md

## Objective & Scope Boundary

R9 requires docs in step with moved paths and removed names [^root-spec]. Six knowledge chapters cite files this chapter moves.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/data/postgres-native-driver.md`
- `.agents/bundles/knowledge/domains/data/postgres-limitations.md`
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md`
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`
- `.agents/bundles/knowledge/domains/data/sqlite-limitations.md`
- `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md`
- `CHANGELOG.md`

## Contracts & Edge Cases

- Replace each cited old path (`vertebra-postgres/src/{session,arrow,portal,copy}.rs`, `vertebra-oracle/src/{cursor,client}.rs`, `vertebra-duckdb/src/lib.rs`, `vertebra-sqlite/src/py_client.rs`) with the new module path. Prefer `path::Symbol` over line numbers.
- Name the shared helpers (`vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow`, `vertebra_db::py_bytes`, `vertebra_db::py_cursor::ExecutingGuard`) in `database-drivers-and-dialers.md`.
- Add one internal `CHANGELOG.md` entry for the shared helpers under the unreleased section.
- Update chapter `spec.md` section 3 counter and section 6 snapshot.
- Present tense; no history wording.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Stale paths | `git grep -n -E 'vertebra-postgres/src/(session|arrow|portal|copy)\.rs|vertebra-oracle/src/(cursor|client)\.rs|vertebra-duckdb/src/lib\.rs|vertebra-sqlite/src/py_client\.rs' -- .agents/bundles/knowledge docs` | No hits. |
| Bundle | `/flow:validate` | Pass. |

## Verification

```bash
git grep -n -E 'vertebra-postgres/src/(session|arrow|portal|copy)\.rs|vertebra-oracle/src/(cursor|client)\.rs|vertebra-duckdb/src/lib\.rs|vertebra-sqlite/src/py_client\.rs' -- .agents/bundles/knowledge docs
```

## Acceptance Criteria

- No knowledge chapter or doc cites a moved path.
- `CHANGELOG.md` holds the internal entry.

Provenance: [^scout].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
