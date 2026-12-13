---
type: Task
id: "ch03:t30"
chapter_id: ch03-sqlspec-data-plane
title: "Superseded: MySQL session, MSSQL session, and BigQuery memory ADK codecs consolidated into ch03:t26 and ch03:t27"
description: "Deferred placeholder superseded by consolidated tasks ch03:t26 and ch03:t27."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: P2
verification_strategy: regression_tdd
depends_on: []
read_set: []
files: []
tests: []
estimated_loc: 0
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bq-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py"
    title: "BigQuery ADK memory store"
tags:
  - sqlspec
  - adk
  - deferred
---

# Task ch03:t30: Superseded by `ch03:t26` and `ch03:t27`

## Objective & Scope Boundary

Deferred during plan revision 2. `bigquery/adk/memory.py` is consolidated into `ch03:t26` and `mysql/adk/session.py` + `mssql/adk/session.py` are consolidated into `ch03:t27`[^bq-adk-memory].

## Bounded Read Manifest

- None (consolidated into `ch03:t26` and `ch03:t27`).

## Contracts & Edge Cases

- No execution required; all covered files execute in `ch03:t26` and `ch03:t27`.

## Test Matrix

- Covered by `ch03:t26` and `ch03:t27`.

## Verification

```bash
# Deferred: verified by ch03:t26, ch03:t27, and ch03:t32
true
```

## Acceptance Criteria

- [ ] Superseded by `ch03:t26` and `ch03:t27`.
