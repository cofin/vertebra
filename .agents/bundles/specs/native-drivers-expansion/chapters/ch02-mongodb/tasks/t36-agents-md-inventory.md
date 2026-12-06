---
type: Task
id: "ch02-mongodb:t36"
chapter_id: ch02-mongodb
title: "Add vertebra-mongodb to the AGENTS.md inventory"
description: "Add vertebra-mongodb to the AGENTS.md crate list, make dev extension list, extension counts, mongodb-test line, and db-conformance engine list."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch02-mongodb:t31"
read_set:
  - "AGENTS.md:1-56"
files:
  - AGENTS.md
tests: []
estimated_loc: 12
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: agents-md
    resource: AGENTS.md
    title: "Workspace crate inventory and Makefile command reference"
  - id: makefile
    resource: Makefile
    title: "mongodb-test and mongodb-wheel-check targets from t31"
tags:
  - docs
  - agents
  - mongodb
---

# t36 — Add `vertebra-mongodb` to the `AGENTS.md` inventory

## Objective & Scope Boundary

Update `AGENTS.md` so agent instructions list the new crate and commands [^agents-md] [^makefile]. Keep every `ch01-databricks` update.

## Bounded Read Manifest

- `AGENTS.md:1-56` — Crate list, `make dev` extensions, lint extension counts, engine test lines, `db-conformance` engines.

## Contracts & Edge Cases

- Add `vertebra-mongodb` to the opening crate list and `_mongodb` to the `make dev` extension list.
- Raise the `make lint` / `make lint-all` stubtest extension count by one (from `14` after `ch01-databricks` to `15`).
- Add a `make mongodb-test` line that mentions `make mongodb-wheel-check`.
- Raise the `core-wheel-check` total from `14` (after `ch01-databricks`) to `15` (`13 total wheel checks` at HEAD).
- Add `mongodb` to the `make db-conformance` `ENGINE=<...>` list.
- No standalone `---` rules or exclamation marks.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Inventory | `grep` for `vertebra-mongodb`, `mongodb-test`, `ENGINE=<` line with `mongodb` | All present |
| Count | `grep` for `15-extension` | Present in `make lint` and `make lint-all` lines |
| Wheel-check total | `grep` for `15 total wheel checks` | Present in the `core-wheel-check` line |

## Verification

```bash
grep -q "vertebra-mongodb" AGENTS.md && grep -q "make mongodb-test" AGENTS.md && grep -q "mongodb-wheel-check" AGENTS.md
grep -E "^make db-conformance" AGENTS.md | grep -q "mongodb"
test "$(grep -c '15-extension' AGENTS.md)" -ge 2
grep -q '15 total wheel checks' AGENTS.md
```

## Acceptance Criteria

- [ ] `AGENTS.md` lists `vertebra-mongodb`, `_mongodb`, `make mongodb-test`, and `make mongodb-wheel-check`.
- [ ] `db-conformance` lists `mongodb`; the stubtest count and the `core-wheel-check` total both read `15`.

[^agents-md]: `AGENTS.md` — Workspace crate and Makefile inventory.
[^makefile]: `Makefile` — `mongodb-test` and `mongodb-wheel-check` targets.
