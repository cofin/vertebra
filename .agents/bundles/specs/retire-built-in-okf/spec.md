---
type: Spec
title: Retire Built-in OKF and Knowledge Catalog
description: Remove the standalone OKF and Dataplex catalog APIs from Vertebra core while preserving the shared GCP transport and agent runtime.
flow_id: retire-built-in-okf
has_chapters: false
status: stable
state: active
plan_revision: 1
plan_commit: 0a74de73
current_task: t01-remove-built-ins
last_reviewed_commit: null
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
- R3. Remove retired API pages and navigation. Record the removal in the changelog and link to upstream OKF and Data Agent Kit. Preserve repository OKF bundles and document the publishing boundary in engineering knowledge.

## 3. Documentation & OKF Knowledge Plan

**[0/6 files documented]**

- [ ] Public reference index and agent page reflect current exports.
- [ ] The retired catalog reference has no navigation entry.
- [ ] Both changelogs record removal.
- [ ] The agent knowledge chapter records the publishing boundary.

## 4. Requirement-to-Task Traceability Matrix

| Task | Requirements |
| --- | --- |
| t01-remove-built-ins | R1, R2, R3 |

## 5. Implementation Plan

- [~] [t01-remove-built-ins](tasks/t01-remove-built-ins.md)

The fast gate runs Ruff, targeted agent and GCP tests, a strict documentation build, and bundle validation.

## 6. Current State & Remaining Plan Snapshot

Implement the clean removal and run the release checks before delivery.

[^agent]: `src/py/vertebra/agent/__init__.py` — Public agent package API.
[^transport]: `src/rs/vertebra-py/src/gcp_auth.rs` — Shared native GCP transport.
