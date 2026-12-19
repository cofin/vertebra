---
type: Task
id: "t16"
chapter_id: ch04-agent-and-apex
title: "Enforce nonnegative limits and mutation approval"
description: "Enforce nonnegative limits and mutation approval and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t15"]
read_set:
  - "src/py/vertebra/extensions/apex/gateway.py::ApexPolicyEvaluator"
  - "src/py/vertebra/extensions/apex/gateway.py:82-145"
  - "src/py/vertebra/extensions/apex/gateway.py:337-377"
  - "src/py/vertebra/extensions/apex/gateway.py:398-443"
  - "src/py/vertebra/extensions/apex/gateway.py:454-488"
  - "src/py/tests/unit/extensions/apex/test_apex.py:353-419"
  - "src/py/tests/unit/extensions/apex/test_apex.py:693-710"
files: ["src/py/vertebra/extensions/apex/gateway.py"]
tests: ["src/py/tests/unit/extensions/apex/test_apex.py"]
estimated_loc: 116
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/gateway.py::ApexPolicyEvaluator"
    title: "Enforce nonnegative limits and mutation approval"
tags: [apex, compatibility]
---
# Enforce nonnegative limits and mutation approval

## Objective & Scope Boundary

Enforce nonnegative limits and mutation approval through `ApexPolicyEvaluator`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/gateway.py::ApexPolicyEvaluator`
- `src/py/vertebra/extensions/apex/gateway.py:82-145`
- `src/py/vertebra/extensions/apex/gateway.py:337-377`
- `src/py/vertebra/extensions/apex/gateway.py:398-443`
- `src/py/vertebra/extensions/apex/gateway.py:454-488`
- `src/py/tests/unit/extensions/apex/test_apex.py:353-419`
- `src/py/tests/unit/extensions/apex/test_apex.py:693-710`

## Contracts & Edge Cases

Require finite nonnegative numbers excluding bool for amount, max_mutation_amount and confirmation_threshold. Reject invalid configuration with ValueError and deny invalid amounts through ApexPolicyDecision. Treat zero as a real ceiling. Allow equality subject to authorization. Retain target and scheme checks. Consume approval once against target and payload before mutation or threshold-triggered calls. Preserve confirmation_required for absent approval. For default ORDS failures raise RuntimeError with operation and status only, without body, URL, token or headers.

## Test Matrix

No denied request acquires a connection or sends HTTP. Test zero, exact ceiling, negative, NaN, infinity, excess and reused approval. A private response marker stays out of errors.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/gateway.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [ ] No denied request acquires a connection or sends HTTP.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
