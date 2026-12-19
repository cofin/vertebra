---
type: Task
id: "t07"
chapter_id: ch01-doc-sync
title: "Distinguish loaded settings and wire operations from implemented features"
description: "Distinguish loaded settings and wire operations from implemented features against the current implementation."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:135-149"
  - ".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:210-214"
  - ".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:269-274"
  - "src/py/vertebra/build/codegen/plugin.py:43-85"
  - "src/py/vertebra/build/codegen/plugin.py:135-144"
  - "src/rs/vertebra-core/src/dbrpc/mod.rs:10-36"
  - "src/py/vertebra/extensions/broker/dbrpc.py::DBRPCOp"
files:
  - ".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md"
tests: []
estimated_loc: 21
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: protocol-record
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCOp"
    title: "Distinguish loaded settings and wire operations from implemented features"
tags: [documentation, compatibility]
---
# Distinguish loaded settings and wire operations from implemented features

## Objective & Scope Boundary

Distinguish loaded settings and wire operations from implemented features. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:135-149`
- `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:210-214`
- `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:269-274`
- `src/py/vertebra/build/codegen/plugin.py:43-85`
- `src/py/vertebra/build/codegen/plugin.py:135-144`
- `src/rs/vertebra-core/src/dbrpc/mod.rs:10-36`
- `src/py/vertebra/extensions/broker/dbrpc.py::DBRPCOp`

## Contracts & Edge Cases

Correct the summary and detailed operation list. The existing enum includes SAVEPOINT at 6 between ROLLBACK and FETCH_CHUNK. Release and rollback-to are absent. Distinguish a wire number from engine execution. Keep the `CodegenConfig.load` limitation: targets and output are loaded, while title, version, protobuf package and service, route filters, and CSRF names are constructor settings. [^protocol-record]

## Test Matrix

Compare operations 1 through 9 in both languages. No claim of full savepoint handling, additional loader settings, or gRPC-Web support follows from an enum or config declaration.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/unit/build/codegen/test_codegen_suite.py
git diff --check -- .agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md
```

## Acceptance Criteria

- [ ] The text matches each case above. Each changed knowledge claim cites its implementation.
- [ ] The focused checks pass. Report skipped cases separately from verified behavior.
