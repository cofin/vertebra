---
type: Spec
flow_id: native-event-loop
parent_flow: native-event-loop
chapter_id: ch03-platforms-and-rollout
title: "Platforms and rollout"
description: "Measurement-checked chapter covering macOS, Windows, wheel packaging, --loop option, docs, and telemetry."
status: stable
state: planned
planning_status: empirical_dependent
planning_quality: standard
depends_on_chapters:
  - ch02-production-loop
replan_trigger: "ch02-production-loop passes CPython asyncio test subset on 3.12, 3.14t, and 3.15t"
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: "native-event-loop:ch03:t01"
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-23T23:50:03Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - packaging
  - event-loop
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Research dossier"
  - id: packaging-and-pgo
    resource: repo:.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
    title: "Vertebra packaging, release workflow, and PyPI bootstrap steps"
---

# Platforms and rollout

<!-- truth: start -->
- Measurement-checked (`empirical_dependent`). Depends on `ch02-production-loop`; archive if `ch01` returns no-go.[^research-dossier]
- Covers macOS, Windows, wheels, `--loop` option, docs, and telemetry. `auto` never selects it until a later decision.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Extends a proven Linux production loop to macOS, Windows, wheel packaging, CLI selection, docs, and telemetry.[^research-dossier]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Support macOS (`kqueue`) and Windows (IOCP or fallback) with wheel packaging checks.
- **R2**: Add an opt-in `--loop` choice, user docs, and telemetry. Keep `auto` unchanged until a separate rollout decision.
- **R3 (Packaging and distribution boundary)**: If `ch01` passes, default to shipping inside `vertebra-core` (`vertebra._vertebra`). That keeps `BatchBridge` and core's `CompletionRing` in the same `cdylib`, links statically into `vertebra-server`, keeps `Requires-Dist` at `msgspec>=0.23.0`, and adds zero PyPI packages (`lib_vertebra.so` is 17 MB uncompressed). Create and publish `vertebra-loop` on PyPI (pinned to `vertebra-core==<version>` inside `.github/workflows/release.yaml` `upload_pypi`) only if wheel size, platform build constraints, or standalone non-Vertebra installs require a split. As a separate `cdylib`, `vertebra-loop` cannot share `BatchBridge` directly without `eventfd` or a `#[repr(C)]` capsule (ADR-004). Reuse the `0.0.1a0` Trusted Publisher bootstrap in `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` before cutting releases through `release.yaml`. Because PyPI enforces uniqueness on pending publisher `(owner, repo, workflow, environment)` tuples, the existing `cofin/vertebra` `release.yaml` `pypi` workflow cannot use a Pending Publisher for a second package. Generate a temporary PyPI API token, publish a `0.0.1a0` placeholder stub via `uv publish`, attach the shared Trusted Publisher, yank `0.0.1a0`, and revoke the token. Register `vertebra-loop` in `release.yaml`, `pyproject.toml`, `tools/scripts/verify_wheels.py`, `tools/scripts/check_package_metadata.py`, and `.agents/bundles/product/tech-stack.md` before cutting the release.[^packaging-and-pgo]

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Opt-in `--loop` choice across POSIX and Windows wheels | High | Medium | Low | Chosen (if `ch02` passes) |
| Switch `auto` immediately | Low: high blast radius | Low | High | Rejected |

### Non-Goals

- Changing `auto` discovery order inside this spec.

### Failure Modes

- Windows pipe and event handles differ from sockets; plan an explicit IOCP or fallback design during `spec refine`.

## 3. Documentation & OKF Knowledge Plan

- Add `--loop` documentation and limitations only when promoted.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1–R3 | `native-event-loop:ch03:t01` | Expand via `spec refine` if `ch02` passes |

## 5. Implementation Plan

- [ ] ch03:t01: Promote and refine platforms and rollout plan after ch02 (tasks/t01-platforms-and-rollout.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable`, `planning_status: empirical_dependent`. Blocked on `ch02-production-loop`.
