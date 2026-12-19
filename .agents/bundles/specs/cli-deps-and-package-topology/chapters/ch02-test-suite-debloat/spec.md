---
type: Spec
parent_flow: cli-deps-and-package-topology
chapter_id: ch02-test-suite-debloat
title: "Prune low-signal doc/tool/AST/negative tests and consolidate monoliths"
description: "Delete doc/tool/benchmark/AST-structure/trivial-negative tests and consolidate copy-pasted Python and Rust test monoliths while preserving CI gates."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: "3c6ace58"
created_at: 2026-12-19T05:00:00Z
tags: [testing, debloat, performance]
sources:
  - id: makefile
    resource: "repo:Makefile"
    title: "Test and CI targets"
  - id: typing-test
    resource: "repo:src/py/tests/unit/test_typing.py"
    title: "Typing behavior and AST auditor tests"
---
# Prune low-signal doc/tool/AST/negative tests and consolidate monoliths

## 1. Specification, Context & Provenance

<!-- truth: start -->
Deleting doc/README/docstring tests, redundant tool/meta/benchmark tests, AST/source-structure/`__mro__`/`__slots__`/`__all__` tests, and trivial `TypeError`/private-`_helper` negative tests removes ~21,200 LOC of low-signal maintenance drag without weakening behavioral coverage.[^makefile][^typing-test]

Consolidating copy-pasted Python and Rust test monoliths removes another ~18,000–25,000 LOC while keeping every CI `-k` selector and wheel-isolation check intact.[^makefile]
<!-- truth: end -->

## 2. Requirements, Concrete Contracts & Architecture

Skip any test file actively edited by Lanes 1–4 (`test_transport.py`, `test_shm_broker.py`, `test_apex.py`, `test_codegen_*.py`, `test_routes.py`, `src/ts/vertebra-client/tests/*`). Preserve all `Makefile` per-driver targets, `ci-full.yml:354-361` Windows SHM `-k` names, and `vertebra-http` non-HTTP3 fail-loud tests.

## 3. Documentation & OKF Knowledge Plan

OKF citations to deleted test files are synced in `limitations-and-support:ch09`.

## 4. Requirement-to-Task Traceability Matrix

| Scope | Tasks | Observable result |
| --- | --- | --- |
| Delete doc/tool/benchmark/AST/negative tests | t01-t03 | ~21,200 LOC deleted; `gmake review-check` and targeted pytest suites stay green. |
| Consolidate Python & Rust monoliths | t04-t06 | ~18,000-25,000 LOC cut across Python and Rust with behavioral coverage and CI `-k` names preserved. |

## 5. Implementation Plan

- [x] [b47d4f0a] [t01 Delete doc, redundant tool/meta, and benchmark tooling tests](tasks/t01-delete-docs-tools-bench-tests.md)
- [x] [b47d4f0a] [t02 Delete AST, import-boundary, MRO/slots, and scattered export tests](tasks/t02-delete-ast-structure-tests.md)
- [x] [b47d4f0a] [t03 Prune typed-param TypeError, private-helper, and trivial-default tests](tasks/t03-prune-negative-and-tiny-tests.md)
- [x] [e053680c] [t04 Consolidate queue backend and test client monoliths](tasks/t04-consolidate-queue-and-client-tests.md)
- [x] [e053680c] [t05 Consolidate SQLSpec adapter and DB-API/dialect/driver test matrices](tasks/t05-consolidate-sqlspec-and-db-tests.md)
- [x] [e053680c] [t06 Consolidate Rust PostgreSQL, GCP auth, and Spanner wire test builders](tasks/t06-consolidate-rust-wire-tests.md)

## 6. Current State & Remaining Plan Snapshot

All tasks are completed and reviewed at `3c6ace58`.
