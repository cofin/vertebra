---
type: Spec
title: Retire Built-in OKF and Knowledge Catalog
description: Remove the standalone OKF and Dataplex catalog APIs from Vertebra core while preserving the shared GCP transport and agent runtime.
flow_id: retire-built-in-okf
has_chapters: false
status: stable
state: completed
plan_revision: 1
plan_commit: 0a74de73
current_task: null
last_reviewed_commit: 130cc93fd2d831911dd90b3d1aaeddccb226c1f2
last_verified_checkpoint: 130cc93fd2d831911dd90b3d1aaeddccb226c1f2
verified:
  - by: agent:code-reviewer
    at: "2026-11-28T20:32:09Z"
    commit: 130cc93fd2d831911dd90b3d1aaeddccb226c1f2
  - by: agent:quality-reviewer
    at: "2026-11-28T20:32:09Z"
    commit: 130cc93fd2d831911dd90b3d1aaeddccb226c1f2
sources:
  - id: agent
    resource: src/py/vertebra/agent/__init__.py
    title: Agent package exports
  - id: transport
    resource: src/rs/vertebra-py/src/gcp_auth.rs
    title: Native GCP authentication and HTTP transport
tags: [agent, okf, dataplex]
---

# Retire Built-in OKF and Knowledge Catalog

<!-- truth: start -->
- The agent runtime publishes its Python symbols through lazy package exports [^agent].
- The native GCP token caches and HTTP functions serve application integrations independently of the catalog modules [^transport].
<!-- truth: end -->

## 1. Specification, Context & Provenance

The compatibility implementation is reviewed. The owner selects immediate removal of the two built-in modules. There are no repository production callers beyond their own lazy exports.

## 2. Requirements, Concrete Contracts & Architecture

- R1. Remove the `vertebra.agent.okf` and `vertebra.agent.knowledge_catalog` modules, their package exports, and the private OKF YAML parser. Importing the removed modules or names raises the standard Python import error. Agent runtime imports continue to work.
- R2. Remove tests for the deleted behavior. Retain native GCP HTTP transport tests under the Google embeddings test area. Preserve the transport and authentication code.
- R3. Remove retired API pages and navigation. Record the removal in the changelog and link to upstream OKF and Data Agent Kit. Preserve repository OKF bundles and document the publishing boundary in engineering knowledge. Include the requested docs palette correction.

## 3. Documentation & OKF Knowledge Plan

**[7/7 files documented]**

- [x] `docs/reference/index.md` removes the retired API reference.
- [x] `docs/reference/agent.md` reflects current exports.
- [x] `zensical.toml` removes the retired navigation entry.
- [x] `docs/changelog/index.md` records the removal and palette correction.
- [x] `CHANGELOG.md` records the removal and palette correction.
- [x] `docs/stylesheets/extra.css` respects theme-specific diagram visibility.
- [x] The agent knowledge chapter records the publishing boundary.

## 4. Requirement-to-Task Traceability Matrix

| Task | Requirements |
| --- | --- |
| t01-remove-built-ins | R1, R2, R3 |

## 5. Implementation Plan

- [x] [130cc93fd2d831911dd90b3d1aaeddccb226c1f2] [t01-remove-built-ins](tasks/t01-remove-built-ins.md)

The fast gate runs Ruff, targeted agent and GCP tests, a strict documentation build, and bundle validation.

## 6. Current State & Remaining Plan Snapshot

The built-in modules, exports, and reference page are removed. Agent imports and native GCP HTTP transport pass the focused tests. Documentation shows one diagram per palette. No implementation tasks remain.

[^agent]: `src/py/vertebra/agent/__init__.py` — Public agent package API.
[^transport]: `src/rs/vertebra-py/src/gcp_auth.rs` — Shared native GCP transport.
