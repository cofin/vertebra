---
type: Spec
title: Prepare Retirement of the Built-in OKF Catalog
description: Protect existing Dataplex entries and migrate catalog publishing and local OKF authoring out of the core runtime.
flow_id: extract-okf-catalog
has_chapters: false
status: stable
state: completed
planning_quality: degraded
planning_degraded_reason: No eligible tool-calling models found in the Flow harness inventory.
planned_with_model: session-model
plan_revision: 3
plan_commit: cdf651cb88e2152c79292708b2528403f369dcab
current_task: null
last_verified_checkpoint: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
last_reviewed_commit: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
generated: null
verified:
  - by: agent:code-reviewer
    at: "2026-11-28T20:17:00Z"
    commit: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
  - by: agent:quality-reviewer
    at: "2026-11-28T20:17:00Z"
    commit: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
sources:
  - id: client
    resource: src/py/vertebra/agent/knowledge_catalog.py
    title: Dataplex client and sync planner
  - id: format
    resource: src/py/vertebra/agent/okf.py
    title: OKF directory and archive serializer
  - id: context
    resource: https://docs.cloud.google.com/knowledge-catalog/docs/context-sets
    title: Google Cloud context set model
  - id: migration
    resource: https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit
    title: Google Cloud OKF import, publish, and export tooling
tags: [agent, okf, dataplex, migration]
---

# Prepare Retirement of the Built-in OKF Catalog

<!-- truth: start -->
- Catalog sync uses stable path-derived IDs, digest-based diffing, and custom Dataplex aspects. Sync preserves complete entry IDs, refuses stale pruning, and checks existing ownership before mutation [^client].
- Google context sets use system document and query-template entries and a hierarchy for discovery. The supported workflow can publish and export OKF with Data Agent Kit [^context] [^migration].
- The local serializer implements a Vertebra-specific OKF profile and exports deterministic ZIP archives [^format].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

The catalog client exposes a Google Cloud publishing workflow from the core agent package. Protect users of the released API and publish a migration guide. API removal belongs to a follow-up spec when the project schedules a release that permits this change.

### 1.2 Upstream Execution Baseline

The review pins Vertebra to `cdf651cb`. Google Data Agent Kit publishes and exports OKF context sets. The upstream OKF toolkit validates standalone bundles. Validate both supported workflows again when writing the migration guide.

### 1.3 Code Analysis & Interface Summary

| Area | Public interface | Dependency |
| --- | --- | --- |
| Catalog | `SyncKnowledgeCatalogClient.sync_bundle`, `AsyncKnowledgeCatalogClient.sync_bundle` | Remote Dataplex API via native GCP authentication and HTTP |
| Local bundle | `OkfBundle.from_directory`, `OkfBundle.from_zip`, and export methods | Local files, msgspec, private YAML parser |
| Runtime | `vertebra.agent` public lazy exports | In-process imports |

Repository callers consist of the catalog client, lazy exports, tests, and documentation. The client registers no agent resource provider. External callers can use the published imports.

### 1.4 Relevant OKF Knowledge Chapters & Skills

Use the [agent harness chapter](../../knowledge/domains/agent/mcp-and-a2a-protocol-harness.md), [workflow](../../knowledge/workflow.md), and the repository's Python framework and review skills.

## 2. Requirements, Concrete Contracts & Architecture

- R1. Keep the existing sync signatures. Parse the complete resource ID after `/entries/` and carry it through planning. An existing record qualifies for an update or skip only when its source system is `okf`, format is `v0-2`, digest label is a lowercase 64-digit hex value, and source resource matches the desired path. Reject conflicts and local ID collisions before any mutation.
- R2. Disable stale pruning during the compatibility window. Both clients raise `ImproperConfigurationError` for `delete_stale=True` before any remote call. Direct CRUD stays available to callers managing explicit entry IDs.
- R3. Document deprecation on the API reference and in release notes. Cover migration from local Markdown or ZIP, recovery of legacy Markdown from catalog aspects, and publishing to a dedicated staging context set through Google's supported tooling.

Application publishing follows local bundle → Data Agent Kit → Google Knowledge Catalog. Local bundle authoring uses the upstream OKF tooling. A dedicated Python integration package requires a separate decision backed by a consumer.

| Condition | Required behavior |
| --- | --- |
| Flat entry `a` and nested entry `docs/a` | Preserve separate IDs |
| Desired ID occupied by a foreign or malformed record | Reject the sync before any write, even if the digest matches |
| Two desired paths produce the same entry ID | Reject the sync before any write |
| Caller requests stale pruning on an empty or nonempty bundle | Reject before listing entries |
| Existing bundle files are unavailable | Read and archive legacy Markdown and relative paths before publishing to a new target |
| Deterministic archive is part of a caller's workflow | Keep the pinned exporter until the caller selects and verifies its replacement |

A runtime adapter and a separate Python distribution both require ongoing ownership of provider contracts. Upstream publishing tools already cover the supported context-set workflow. Retiring the built-ins keeps the migration focused while preserving the option of a later integration with a concrete consumer.

## 3. Documentation & OKF Knowledge Plan

**[4/4 files documented]**

- [x] `docs/reference/okf-and-catalog.md` carries the migration and compatibility guide.
- [x] `docs/changelog/index.md` records the pruning change and deprecation.
- [x] `docs/reference/agent.md` links to the guide and describes the supported runtime surface.
- [x] `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` reflects published runtime capabilities.

## 4. Requirement-to-Task Traceability Matrix

| Task | Requirements |
| --- | --- |
| t01-protect-catalog-entries | R1, R2 |
| t02-publish-migration | R3 |

## 5. Implementation Plan

- [x] [11f8d8dfe9981ea14112bfa8120f96843bdc28a1] [t01-protect-catalog-entries](tasks/t01-protect-catalog-entries.md)
- [x] [11d73ea8d589c373ec46ba1f50b78fe62d748a9e] [t02-publish-migration](tasks/t02-publish-migration.md)

Fast gate runs Ruff and the focused OKF tests on the client task and docs-link checks on the migration task. Full suites and the clean documentation build run at release verification.

## 6. Current State & Remaining Plan Snapshot

The compatibility release safeguards catalog writes and documents migration. Local fixtures verify nested IDs, ownership conflicts, malformed or out-of-group listing responses, and recovery of Markdown and ZIP bundles. API removal belongs to a follow-up spec after the compatibility release.

[^client]: `src/py/vertebra/agent/knowledge_catalog.py` — resource normalization, payload construction, and sync planning.
[^format]: `src/py/vertebra/agent/okf.py` — parsing, digesting, and directory and ZIP export.
[^context]: [Context sets overview](https://docs.cloud.google.com/knowledge-catalog/docs/context-sets).
[^migration]: [Curate context sets with Data Agent Kit](https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit).
