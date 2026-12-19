---
type: Task
id: "t06"
chapter_id: ch05-codegen-and-grpc
title: "Disambiguate recursive component names"
description: "Disambiguate recursive component names."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t05"]
read_set: ["src/py/vertebra/build/codegen/_emitter.py::SchemaEmitter","src/py/vertebra/build/codegen/_emitter.py:56-112","src/py/vertebra/build/codegen/metadata.py:125-158"]
files: ["src/py/vertebra/build/codegen/_emitter.py","src/py/vertebra/build/codegen/metadata.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_typescript.py"]
estimated_loc: 165
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/_emitter.py::SchemaEmitter"
    title: "SchemaEmitter"
tags: [codegen, compatibility]
---
# Disambiguate recursive component names

## Objective & Scope Boundary

Disambiguate recursive component names. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_emitter.py::SchemaEmitter`
- `src/py/vertebra/build/codegen/_emitter.py:56-112`
- `src/py/vertebra/build/codegen/metadata.py:125-158`

## Contracts & Edge Cases

Add `normalize_components(routes: Iterable[RouteMetadata]) -> list[RouteMetadata]` in metadata. Walk visible roots including send and receive. Keep unique names. Suffix conflicting origins with underscore plus eight SHA-256 hex digits of origin. Rewrite declarations and references together on copied nodes. Reject suffix collisions and unequal definitions without distinct origins. Call from collection and SchemaEmitter._collect_route_objects. Track visiting and complete names separately.

## Test Matrix

Resolve two distinct recursive models with equal short names in both registration orders. Verify caller objects remain unchanged and ambiguous hand-built nodes fail.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_typescript.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/_emitter.py src/py/vertebra/build/codegen/metadata.py src/py/tests/unit/build/codegen/test_codegen_typescript.py
```

## Acceptance Criteria

- [ ] Resolve two distinct recursive models with equal short names in both registration orders.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
