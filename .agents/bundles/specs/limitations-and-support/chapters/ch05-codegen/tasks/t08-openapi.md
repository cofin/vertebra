---
type: Task
id: "t08"
chapter_id: ch05-codegen
title: "Publish complete operations and component schemas"
description: "Publish complete operations and component schemas."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t01", "t06", "t07"]
read_set: ["src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator","src/py/vertebra/build/codegen/openapi.py:36-125","src/py/vertebra/build/codegen/openapi.py:126-199"]
files: ["src/py/vertebra/build/codegen/openapi.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_openapi.py"
estimated_loc: 220
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator"
    title: "OpenAPIGenerator"
tags: [codegen, compatibility]
---
# Publish complete operations and component schemas

## Objective & Scope Boundary

Publish complete operations and component schemas. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator`
- `src/py/vertebra/build/codegen/openapi.py:36-125`
- `src/py/vertebra/build/codegen/openapi.py:126-199`

## Contracts & Edge Cases

Use normalized roots and visible_parameters. Add keyword-only `document: dict[str, Any]` default None with nullable annotation to generate and generate_json. Copy servers, security, tags, webhooks and components.securitySchemes. Read handler __openapi__ mapping for description, deprecated, tags, security and extra responses. Reject malformed mappings and duplicate operations. Keep body media type and requiredness. Emit defaults, closed objects, Set uniqueness, stream item types, references and decimal strings with anchored signed fractional and exponent pattern. Preserve numeric bounds.

## Test Matrix

Parse output for optional bodies, converters, errors, aliases and colliding names. Resolve all pointers and check decimal examples and unchanged document input.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/openapi.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [x] Parse output for optional bodies, converters, errors, aliases and colliding names.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
