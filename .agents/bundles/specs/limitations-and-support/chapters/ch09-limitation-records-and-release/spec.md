---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch09-limitation-records-and-release
title: "Reconcile limitation records and verify release readiness"
description: "Update all domain limitation records once against verified post-fix evidence, sync deleted-test OKF citations, update Unreleased changelog, and run the full release gate."
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-public-guides, ch02-drivers-and-runtime, ch03-shm-broker, ch04-agent-and-apex, ch05-codegen, ch06-grpc-transport, ch07-ts-sdk-core, ch08-ts-framework-adapters]
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T02:16:41Z
tags: [documentation, release, compatibility]
sources:
  - id: changelog
    resource: "repo:docs/changelog/index.md"
    title: "Unreleased changelog"
  - id: unreviewed
    resource: "repo:.agents/bundles/knowledge/domains/unreviewed-limitations.md"
    title: "Limitation chapter coverage"
---
# Reconcile limitation records and verify release readiness

## 1. Specification, Context & Provenance

<!-- truth: start -->
Every domain limitation record is reconciled once after all implementation lanes merge, keeping verified fixes out of defect lists and retaining genuine platform or vendor limits.[^unreviewed]

The final release task documents coordinated DBRPC v2 upgrade/rollback and client/CLI clean breaks in `docs/changelog/index.md` and passes the full combined gate on one revision.[^changelog]
<!-- truth: end -->

## 2. Requirements, Concrete Contracts & Architecture

Run `t01..t08` in parallel to update all domain limitation records and sync OKF citations for test files deleted in `cli-deps-and-package-topology:ch02`. Then run `t09` for the changelog and full release gate.

## 3. Documentation & OKF Knowledge Plan

Run `gmake docs` and `flow okf validate --strict --json` on the merged revision.

## 4. Requirement-to-Task Traceability Matrix

| Closeout scope | Task | Observable result |
| --- | --- | --- |
| Driver, engine, extension, agent, protocol, runtime, storage & SDK records | t01-t08 | All OKF limitation records and citations match verified behavior with zero broken `repo:` links. |
| Changelog & unified release gate | t09 | `bun run build`, `gmake dev`, `gmake lint-all`, `gmake test`, `gmake docs`, and `flow okf validate --strict --json` all exit 0. |

## 5. Implementation Plan

- [ ] [t01 Verify driver and broker limits](tasks/t01-drivers.md)
- [ ] [t02 Verify engine-specific limits](tasks/t02-engines.md)
- [ ] [t03 Verify extension limits](tasks/t03-extensions.md)
- [ ] [t04 Verify agent limits](tasks/t04-agents.md)
- [ ] [t05 Verify protocol limits](tasks/t05-protocols.md)
- [ ] [t06 Verify runtime limits](tasks/t06-runtime.md)
- [ ] [t07 Verify storage and client delivery limits](tasks/t07-storage.md)
- [ ] [t08 Publish adapter support boundaries](tasks/t08-sdk-record.md)
- [ ] [t09 Record the upgrade and verify release readiness](tasks/t09-release.md)

## 6. Current State & Remaining Plan Snapshot

Awaits merge of Lanes 1–5 (`ch01` through `ch08` plus `cli-deps-and-package-topology`).
