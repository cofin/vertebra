---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch01-doc-sync
title: "Correct public guides and limitation records"
description: "Align installation, transaction, storage, and support guidance with shipped behavior."
status: draft
state: planned
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T01:46:10Z
tags: [documentation, compatibility]
sources:
  - id: extension-guide
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py::SpangresDialectMixin"
    title: "Correct dialect, transaction, and Django guidance"
  - id: alembic
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
    title: "Describe direct BigQuery registration"
  - id: storage-keys
    resource: "repo:src/py/vertebra/storage/_common.py::_BaseObjectStore._normalize_key"
    title: "Explain key normalization and prefix behavior"
  - id: runtime
    resource: "repo:src/py/vertebra/cli/run.py::resolve_logging_options"
    title: "Separate runtime constraints from dispatch and logging behavior"
  - id: driver-record
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "Qualify DuckDB catalog reuse and transaction support"
  - id: agent-record
    resource: "repo:src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings"
    title: "Describe catalog validation and checkpoint expiry"
  - id: protocol-record
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCOp"
    title: "Distinguish loaded settings and wire operations from implemented features"
  - id: client-record
    resource: "repo:src/ts/vertebra-client/src/sse.ts::SseClient"
    title: "Align client guidance with exports and event identity"
---
# Correct public guides and limitation records

## 1. Specification, Context & Provenance

<!-- truth: start -->
Readers need installation instructions that match the registered backends. They also need to know which transaction modes work. Spangres rejects two-phase commit.[^extension-guide]

BigQuery registers directly with Alembic.[^alembic] Storage normalizes redundant separators and rejects parent segments.[^storage-keys]

A named memory string alone does not prove that independent opens share a catalog.[^driver-record] An SSE resume cursor does not identify a unique delivery.[^client-record]
<!-- truth: end -->

This chapter establishes the support baseline for [the release plan](../../spec.md). Later chapters update it after behavior changes pass their checks.

## 2. Requirements, Concrete Contracts & Architecture

Use the requirements in section 4. Keep public examples consistent with their matching knowledge records. Distinguish framework support from optional driver availability, native platform requirements, and live vendor compatibility.

### Alternatives Considered

Depth measures how much behavior stays behind the owning interface. Locality measures whether one domain can correct its guidance alone. Higher scores are better.

| Interface | Depth (5) | Locality (5) | Added adapters |
| --- | --- | --- | --- |
| Keep examples beside their guides and cite `repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl` and `repo:src/py/vertebra/storage/_common.py::_BaseObjectStore._normalize_key` | 5 | 5 | 0 |
| Generate a shared support table from registration and key normalization probes at those same interfaces | 2 | 2 | 2 |

Choose the existing guides. A registration probe cannot demonstrate transaction semantics. A normalization probe cannot demonstrate native write behavior.

### Non-Goals

Do not change code, tests, dependencies, or public interfaces. Preserve the correct DuckDB dialect explanation. Leave release notes and final support review to chapter 7.

### Failure Modes

If an example disagrees with a focused check, keep the restriction and report the conflicting case. Do not infer live behavior from a skipped test. Keep current limits visible until regression evidence replaces them.

## 3. Documentation & OKF Knowledge Plan

Update the extensions and storage usage guides, the TypeScript skill, and the domain records named in the worksheets. Sync summaries with detail, preserve accurate citations, and add portable source references for corrected claims.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Observable outcome | Task |
| --- | --- | --- |
| R1.1 | Correct dialect, transaction, and Django guidance [^extension-guide] | t01 |
| R1.2 | Describe direct BigQuery registration [^alembic] | t02 |
| R1.3 | Explain key normalization and prefix behavior [^storage-keys] | t03 |
| R1.4 | Separate runtime constraints from dispatch and logging behavior [^runtime] | t04 |
| R1.5 | Qualify DuckDB catalog reuse and transaction support [^driver-record] | t05 |
| R1.6 | Describe catalog validation and checkpoint expiry [^agent-record] | t06 |
| R1.7 | Distinguish loaded settings and wire operations from implemented features [^protocol-record] | t07 |
| R1.8 | Align client guidance with exports and event identity [^client-record] | t08 |

## 5. Implementation Plan

Each job owns separate text files. Run the existing suites read-only. Compare the rendered transaction guidance with the driver record and inspect the storage examples together.

- [ ] [t01 Correct dialect, transaction, and Django guidance](tasks/t01-extension-guide.md)
- [ ] [t02 Describe direct BigQuery registration](tasks/t02-alembic.md)
- [ ] [t03 Explain key normalization and prefix behavior](tasks/t03-storage-keys.md)
- [ ] [t04 Separate runtime constraints from dispatch and logging behavior](tasks/t04-runtime.md)
- [ ] [t05 Qualify DuckDB catalog reuse and transaction support](tasks/t05-driver-record.md)
- [ ] [t06 Describe catalog validation and checkpoint expiry](tasks/t06-agent-record.md)
- [ ] [t07 Distinguish loaded settings and wire operations from implemented features](tasks/t07-protocol-record.md)
- [ ] [t08 Align client guidance with exports and event identity](tasks/t08-client-record.md)

After all jobs, run `make docs` and `bb okf validate --strict --json`. Confirm the guides render without obsolete installation tabs, normalized paths match the examples, and all edited records resolve their citations.

## 6. Current State & Remaining Plan Snapshot

All tasks are pending. Start chapter 2 after the focused checks, documentation build, knowledge validation, and chapter review pass.
