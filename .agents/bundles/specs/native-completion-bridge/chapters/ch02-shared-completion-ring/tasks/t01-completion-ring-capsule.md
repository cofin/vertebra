---
type: Task
id: "native-completion-bridge:ch02:t01"
chapter_id: ch02-shared-completion-ring
title: "Refine CompletionRingCapsule design if ch01 trigger fires"
description: "Placeholder worksheet promoted into concrete implementation tasks only when ch01 profile data triggers ch02."
status: stable
worksheet_format: compact
state: planned
priority: P2
verification_strategy: documentation_validation
depends_on: []
read_set:
  - "src/rs/vertebra-db/src/broker_capsule.rs:60-93"
  - "src/rs/vertebra-db/src/broker_capsule.rs:430-465"
  - ".agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md"
files:
  - .agents/bundles/specs/native-completion-bridge/chapters/ch02-shared-completion-ring/spec.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: broker-capsule
    resource: repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule
    title: "Cross-cdylib C-ABI vtable capsule pattern"
tags:
  - runtime
  - capsule
  - abi
---

# Refine CompletionRingCapsule design if ch01 trigger fires

## Objective & Scope Boundary
Do not execute unless `ch01-runtime-footprint` meets `replan_trigger`.
When triggered, refine this chapter into concrete Rust implementation tasks, capsule ABI tests, and a new ADR extending ADR-004.[^broker-capsule]
If not triggered, archive this chapter.

## Bounded Read Manifest
- `src/rs/vertebra-db/src/broker_capsule.rs:60-93`
- `src/rs/vertebra-db/src/broker_capsule.rs:430-465`
- `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md`

## Contracts & Edge Cases
- Versioned `#[repr(C)]` `vertebra.CompletionRingCapsule` with `catch_unwind` in all `extern "C"` callbacks.
- Graceful fallback to per-wheel drainer when `_vertebra` or ABI version is absent.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Trigger check | `ch01:t03` profile report | Either promote via `spec refine` or archive |

## Verification
- `bb spec preflight native-completion-bridge --json`

## Acceptance Criteria
- [ ] Trigger decision recorded from `ch01:t03` measurements.
