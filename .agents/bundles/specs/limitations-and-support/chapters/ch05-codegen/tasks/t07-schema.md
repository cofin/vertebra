---
type: Task
id: "t07"
chapter_id: ch05-codegen
title: "Carry JSON Schema constraints into generated types"
description: "Carry JSON Schema constraints into generated types."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t05"]
read_set: ["src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node","src/py/vertebra/build/codegen/_json_schema.py:53-152","src/py/vertebra/build/codegen/_ir.py:72-90"]
files: ["src/py/vertebra/build/codegen/_json_schema.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_json_schema.py"
estimated_loc: 150
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node"
    title: "json_schema_to_type_node"
tags: [codegen, compatibility]
---
# Carry JSON Schema constraints into generated types

## Objective & Scope Boundary

Carry JSON Schema constraints into generated types. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node`
- `src/py/vertebra/build/codegen/_json_schema.py:53-152`
- `src/py/vertebra/build/codegen/_ir.py:72-90`

## Contracts & Edge Cases

Populate defaults, closed and optional_fields from properties, required and additionalProperties. Carry minItems, maxItems, uniqueItems, pattern, decimal format and numeric bounds as AnnotatedType metadata. Decode escaped local pointer tokens and retain named recursion. Resolve scalar definitions. Merge compatible allOf object fields and required sets. Reject incompatible intersections, missing references and unsupported conditional validation with ValueError. Never retrieve external documents.

## Test Matrix

Check a closed recursive schema with empty defaults, escaped keys and repeated definitions. Assert each bound and the error for a conflicting property.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_extractor.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/_json_schema.py src/py/tests/unit/build/codegen/test_codegen_extractor.py
```

## Acceptance Criteria

- [ ] Check a closed recursive schema with empty defaults, escaped keys and repeated definitions.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
