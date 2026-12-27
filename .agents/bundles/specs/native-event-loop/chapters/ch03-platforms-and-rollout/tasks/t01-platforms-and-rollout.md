---
type: Task
id: "native-event-loop:ch03:t01"
chapter_id: ch03-platforms-and-rollout
title: "Refine platforms and rollout tasks after ch02 passes"
description: "Placeholder worksheet expanded only after ch02-production-loop completes."
status: stable
worksheet_format: compact
state: planned
priority: P2
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/specs/native-event-loop/spec.md"
files:
  - .agents/bundles/specs/native-event-loop/chapters/ch03-platforms-and-rollout/spec.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Research dossier"
tags:
  - runtime
  - packaging
---

# Refine platforms and rollout tasks after ch02 passes

## Objective & Scope Boundary
Do not execute unless `ch02-production-loop` passes.[^research-dossier]
Archive this chapter if `ch01` returns no-go.

## Bounded Read Manifest
- `.agents/bundles/specs/native-event-loop/spec.md`

## Contracts & Edge Cases
- Cover macOS, Windows, wheels, `--loop` option, docs, and telemetry while keeping `auto` unchanged.
- If `vloop` is split out of `vertebra-core` into a separate PyPI package (`vertebra-loop` or standalone `vloop`), include an explicit pre-release bootstrap task matching `packaging-and-pgo.md`: temporary PyPI API token, `uv publish` `0.0.1a0` stub, attach the shared `cofin/vertebra` `release.yaml` (`pypi`) Trusted Publisher, yank `0.0.1a0`, and revoke the token before the `release.yaml` run.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Decision check | `ch02` outcome | Promote via `spec refine` or archive |

## Verification
- `bb spec preflight native-event-loop --json`

## Acceptance Criteria
- [ ] Chapter promoted or archived matching `ch02` outcome.
