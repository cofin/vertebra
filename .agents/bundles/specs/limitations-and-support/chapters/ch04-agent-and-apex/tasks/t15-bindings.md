---
type: Task
id: "t15"
chapter_id: ch04-agent-and-apex
title: "Require executable APEX page bindings"
description: "Require executable APEX page bindings and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/apex/gateway.py::ApexGateway"
  - "src/py/vertebra/extensions/apex/gateway.py:40-80"
  - "src/py/vertebra/extensions/apex/gateway.py:194-245"
  - "src/py/vertebra/extensions/apex/gateway.py:246-324"
  - "src/py/tests/unit/extensions/apex/test_apex.py:317-353"
files: ["src/py/vertebra/extensions/apex/gateway.py"]
tests:
  - "src/py/tests/unit/extensions/apex/test_apex_gateway.py"
  - "src/py/tests/unit/extensions/apex/test_apex.py"
estimated_loc: 142
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5fdab9df
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway"
    title: "Require executable APEX page bindings"
tags: [apex, compatibility]
---
# Require executable APEX page bindings

## Objective & Scope Boundary

Require executable APEX page bindings through `ApexGateway`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/gateway.py::ApexGateway`
- `src/py/vertebra/extensions/apex/gateway.py:40-80`
- `src/py/vertebra/extensions/apex/gateway.py:194-245`
- `src/py/vertebra/extensions/apex/gateway.py:246-324`
- `src/py/tests/unit/extensions/apex/test_apex.py:317-353`

## Contracts & Edge Cases

Add keyword-only `dry_run: bool = False` to register_page_tool. Accept all of policy, pool and context for execution or none with dry_run true. Reject other combinations and app or page mismatches before registration with ValueError. Dry runs return only `{"status":"dry_run"}`. Preserve requires_confirmation when adapting a tool spec. Reject missing callable adapters. Publish PL/SQL and ORDS tools as AgentSkill entries with tool name as ID and name, existing description and apex tag. Add optional string confirmation_token to mutation schemas, never to required fields or downstream binds.

## Test Matrix

Partial registration leaves both registries empty. Convert the unbound fixture to explicit dry run. Bound tools execute, dry runs perform no I/O, and skill lists and confirmation flags match.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/gateway.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [ ] Partial registration leaves both registries empty.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
