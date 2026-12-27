---
type: Spec
flow_id: native-event-loop
parent_flow: native-event-loop
chapter_id: ch03-platforms-and-rollout
title: "Platforms and rollout"
description: "Measurement-gated chapter covering macOS, Windows, wheel packaging, --loop option, docs, and telemetry."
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
- Measurement-gated (`empirical_dependent`). Depends on `ch02-production-loop`; archive if `ch01` returns no-go.[^research-dossier]
- Covers macOS, Windows, wheels, `--loop` option, docs, and telemetry. `auto` never selects it until a later decision.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Extends a proven Linux production loop to macOS, Windows, wheel packaging, CLI selection, docs, and telemetry.[^research-dossier]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Support macOS (`kqueue`) and Windows (IOCP or fallback) with wheel packaging checks.
- **R2**: Add an opt-in `--loop` choice, user docs, and telemetry. Keep `auto` unchanged until a separate rollout decision.
- **R3 (Packaging and distribution boundary)**: Default to shipping `vloop` inside `vertebra-core` (`vertebra._vertebra` plus a thin `vertebra.vloop` Python wrapper) so it shares `BatchBridge` and core's `CompletionRing` in the same `cdylib`, links statically into `vertebra-server`, keeps `Requires-Dist` at `msgspec>=0.23.0`, and needs no new PyPI package (`lib_vertebra.so` is 17 MB uncompressed). Only split out a separate PyPI package (`vertebra-loop` pinned to `vertebra-core==<version>` inside the existing `.github/workflows/release.yaml` `upload_pypi` matrix, or standalone `vloop` outside the `vertebra-*` version-pin loop) if wheel size, platform build constraints, or standalone non-Vertebra installation require it. Because this is a monorepo where `(cofin, vertebra, release.yaml, pypi)` is already registered (and PyPI enforces uniqueness on pending publisher `(owner, repo, workflow, environment)` tuples), a PyPI Pending Publisher cannot be used to create a second distribution. Before cutting the normal release for any separate package, follow the repository's existing PyPI bootstrap workflow (used for `vertebra-server`): generate a temporary PyPI API token, publish a `0.0.1a0` placeholder stub via `uv publish`, attach the shared `cofin/vertebra` `release.yaml` (`pypi`) Trusted Publisher on the new project, yank `0.0.1a0`, revoke the temporary token, and then release normally through `.github/workflows/release.yaml` (after registering the package in `release.yaml`, `pyproject.toml`, `tools/scripts/verify_wheels.py`, `tools/scripts/check_package_metadata.py`, and `.agents/bundles/product/tech-stack.md`).[^packaging-and-pgo]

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

- [ ] ch03:t01 — Promote and refine platforms and rollout plan after ch02 (tasks/t01-platforms-and-rollout.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `draft`, `planning_status: empirical_dependent`. Blocked on `ch02-production-loop`.
