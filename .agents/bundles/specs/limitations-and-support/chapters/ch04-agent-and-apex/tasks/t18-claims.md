---
type: Task
id: "t18"
chapter_id: ch04-agent-and-apex
title: "Verify scoped APEX handoff claims"
description: "Verify scoped APEX handoff claims and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t17"]
read_set:
  - "src/py/vertebra/extensions/apex/session.py::ApexSessionAuth"
  - "src/py/vertebra/extensions/apex/session.py:57-98"
  - "src/py/vertebra/extensions/apex/session.py:110-174"
  - "src/py/tests/unit/extensions/apex/test_apex.py:139-171"
files: ["src/py/vertebra/extensions/apex/session.py"]
tests: ["src/py/tests/unit/extensions/apex/test_apex.py"]
estimated_loc: 126
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/session.py::ApexSessionAuth"
    title: "Verify scoped APEX handoff claims"
tags: [apex, compatibility]
---
# Verify scoped APEX handoff claims

## Objective & Scope Boundary

Verify scoped APEX handoff claims through `ApexSessionAuth`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/session.py::ApexSessionAuth`
- `src/py/vertebra/extensions/apex/session.py:57-98`
- `src/py/vertebra/extensions/apex/session.py:110-174`
- `src/py/tests/unit/extensions/apex/test_apex.py:139-171`

## Contracts & Edge Cases

Append `iss: str | None = None`, `aud: str | None = None` and `nbf: int | None = None` to ApexHandoffClaims. Add keyword-only `issuer: str | None = None` and `audience: str | None = None` to ApexSessionAuth and update __slots__. Reject blank configuration and empty secrets. Require exact configured claims, nbf no later than now and exp strictly later. Keep existing signing and comparison. Return None for malformed input, invalid context fields or mismatches. Construct the session context before accepting claims. Keep unconfigured legacy tokens valid.

## Test Matrix

Reject missing configured issuer, wrong audience, future nbf, exact expiry and malformed text without exposing credentials. Accept exact nbf and verify header authentication follows the same rules.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/session.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [ ] Reject missing configured issuer, wrong audience, future nbf, exact expiry and malformed text without exposing credentials.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
