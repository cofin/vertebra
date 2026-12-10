---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t16"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Renumber FP suppression catalog sequentially and sync review skill indexes"
description: "Resolve GITAI_FP_SEQUENCE by numbering all 13 prefixed FP entries 01..13 sequentially across false-positive-suppressions.md, review skills, and skills/index.md."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch05-dead-code-deslop-and-hygiene:t15"
read_set:
  - ".agents/skills/review-core/references/false-positive-suppressions.md:1-107"
  - ".agents/skills/index.md:1-20"
  - ".agents/skills/review-http-ingress/SKILL.md:10-50"
  - ".agents/skills/review-pyo3-bridge/SKILL.md:10-50"
  - ".agents/skills/review-python-framework/SKILL.md:10-55"
  - ".agents/skills/review-performance/SKILL.md:10-50"
  - ".agents/skills/review-typescript-client/SKILL.md:10-50"
  - ".agents/skills/review-tests/SKILL.md:10-50"
  - ".agents/skills/review-docs-okf/SKILL.md:10-48"
  - "tools/scripts/review_setup/_catalog_checks.py:244-310"
files:
  - .agents/skills/review-core/references/false-positive-suppressions.md
  - .agents/skills/index.md
  - .agents/skills/review-http-ingress/SKILL.md
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - .agents/skills/review-python-framework/SKILL.md
  - .agents/skills/review-performance/SKILL.md
  - .agents/skills/review-typescript-client/SKILL.md
  - .agents/skills/review-tests/SKILL.md
  - .agents/skills/review-docs-okf/SKILL.md
tests: []
estimated_loc: 65
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-suppressions
    resource: .agents/skills/review-core/references/false-positive-suppressions.md
    title: "Shared false-positive suppression catalog"
  - id: src-skills-index
    resource: .agents/skills/index.md
    title: "Review skills and agents catalog index"
  - id: src-catalog-checks
    resource: tools/scripts/review_setup/_catalog_checks.py
    title: "Suppression heading format validator"
tags:
  - hygiene
  - docs
  - validation
completed_at: 2026-12-09T23:55:21Z
blocked_reason: null
---

# Task t16: Renumber False-Positive Suppressions Sequentially

## Objective & Scope Boundary

Clear the `GITAI_FP_SEQUENCE` warning from `bb validate --workspace . --json` while preserving `FP-<PREFIX>-<NN>` format required by `make review-check` (`REQ-15`). Edit `false-positive-suppressions.md` [^src-suppressions], the seven affected `review-*/SKILL.md` files, and `.agents/skills/index.md` [^src-skills-index] atomically because `check_skills` enforces bidirectional `FP-*` parity. Run after `t15` so `bb validate` confirms zero errors and zero warnings across the workspace.

## Bounded Read Manifest

- `.agents/skills/review-core/references/false-positive-suppressions.md:1-107` — all 13 suppression entries.
- `.agents/skills/index.md:1-20` — area table listing `FP-*` ranges per domain.
- `.agents/skills/review-http-ingress/SKILL.md:10-50`, `.agents/skills/review-pyo3-bridge/SKILL.md:10-50`, `.agents/skills/review-python-framework/SKILL.md:10-55`, `.agents/skills/review-performance/SKILL.md:10-50`, `.agents/skills/review-typescript-client/SKILL.md:10-50`, `.agents/skills/review-tests/SKILL.md:10-50`, and `.agents/skills/review-docs-okf/SKILL.md:10-48` — truth bullets and `## Suppressions Index` sections.
- `tools/scripts/review_setup/_catalog_checks.py:244-310` — `FP-(?P<prefix>[A-Z]{2,5})-(?P<num>\d{2})` regex [^src-catalog-checks].

## Contracts & Edge Cases

- Renumber the 13 entries in `.agents/skills/review-core/references/false-positive-suppressions.md` sequentially from `01` to `13` while preserving each area prefix:
  - Keep `FP-RT-01`, `FP-RT-02`, `FP-RT-03` unchanged (`review-runtime-ipc/SKILL.md` needs no edit).
  - Rename `FP-HTTP-01` -> `FP-HTTP-04` (`review-http-ingress/SKILL.md`).
  - Rename `FP-FFI-01` -> `FP-FFI-05`, `FP-FFI-02` -> `FP-FFI-06` (`review-pyo3-bridge/SKILL.md`).
  - Rename `FP-PY-01` -> `FP-PY-07`, `FP-PY-02` -> `FP-PY-08`, `FP-PY-03` -> `FP-PY-09` (`review-python-framework/SKILL.md`).
  - Rename `FP-PERF-01` -> `FP-PERF-10` (`review-performance/SKILL.md`).
  - Rename `FP-TS-01` -> `FP-TS-11` (`review-typescript-client/SKILL.md`).
  - Rename `FP-TEST-01` -> `FP-TEST-12` (`review-tests/SKILL.md`).
  - Rename `FP-DOC-01` -> `FP-DOC-13` (`review-docs-okf/SKILL.md`).
- Update both the truth-block `Suppressions:` bullet and the `## Suppressions Index` list in all 7 affected `review-*/SKILL.md` files, and update the corresponding `FP-*` cells in `.agents/skills/index.md`.
- Keep every `Applies to`, `Scope`, `Do not flag`, and `Why` bullet unchanged in `false-positive-suppressions.md`.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Zero warnings and zero errors in workspace validator | `bb validate --workspace . --json` | Returns `"valid": true` and `"findings": []` (zero `GITAI_FP_SEQUENCE` warnings). |
| Bidirectional FP parity across skills and catalog | `make review-check` and `test_review_setup.py` | Both exit `0` with zero `suppressions` or `skills` issues. |

## Verification

Run workspace validation, review setup check, and review setup unit tests:

```bash
bb validate --workspace . --json
make review-check
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short
```

## Acceptance Criteria

- [ ] All 13 entries in `false-positive-suppressions.md` carry sequential `01` through `13` suffixes with their area prefixes intact.
- [ ] All 7 affected `review-*/SKILL.md` files and `.agents/skills/index.md` match the renumbered IDs.
- [ ] `bb validate --workspace . --json` reports `"valid": true` with `"findings": []`, and `make review-check` exits `0`.

[^src-suppressions]: `.agents/skills/review-core/references/false-positive-suppressions.md` — Shared false-positive suppression catalog.
[^src-skills-index]: `.agents/skills/index.md` — Review skills and agents catalog index.
[^src-catalog-checks]: `tools/scripts/review_setup/_catalog_checks.py` — Suppression heading format validator.
