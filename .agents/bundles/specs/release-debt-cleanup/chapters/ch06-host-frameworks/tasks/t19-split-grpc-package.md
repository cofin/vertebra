---
type: Task
id: "ch06-host-frameworks:t19"
chapter_id: ch06-host-frameworks
title: "Split grpc/__init__.py into modules"
description: "Pure move of the 918-line gRPC package init into status, framing, registry, proto, and plugin modules while keeping every package-level name."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/grpc/__init__.py"
  - "src/py/vertebra/extensions/grpc/routes.py"
files:
  - src/py/vertebra/extensions/grpc/__init__.py
  - src/py/vertebra/extensions/grpc/status.py
  - src/py/vertebra/extensions/grpc/framing.py
  - src/py/vertebra/extensions/grpc/registry.py
  - src/py/vertebra/extensions/grpc/proto.py
  - src/py/vertebra/extensions/grpc/plugin.py
  - src/py/vertebra/extensions/grpc/routes.py
tests:
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/framework/test_typing.py
estimated_loc: 920
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 29fe48d9
last_reviewed_commit: null
verification_evidence: "grpc/__init__.py split into status/framing/registry/proto/plugin (34L init), 84 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 29fe48d9
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - file-split
  - grpc
---

# Split grpc/__init__.py into modules

## Objective & Scope Boundary

`grpc/__init__.py` holds 918 lines of implementation [^scout]. Move it into modules; `__init__.py` keeps only imports and `__all__`.

| New module | Symbols |
| --- | --- |
| `grpc/status.py` | `GrpcStatus`, `GrpcError`, `GrpcContext`, `GrpcMethodKind`, `GrpcMethodSpec`, `GrpcDecoratedCallable` |
| `grpc/framing.py` | `_LPM_HEADER_STRUCT`, `_DEFAULT_MAX_MESSAGE_BYTES`, `encode_lpm_frame`, `decode_lpm_frames`, `percent_encode_grpc_message` |
| `grpc/registry.py` | `grpc_method`, `GrpcServiceRegistry`, `_ASYNC_STREAM_ORIGINS`, `_is_protobuf_type`, `_is_supported_message_type`, `_unwrap_stream_type` |
| `grpc/proto.py` | `ProtobufSchemaGenerator` |
| `grpc/plugin.py` | `GrpcPlugin` |

`grpc/routes.py` imports `GrpcError` and `GrpcStatus` from `grpc/status.py` instead of the package.

## Bounded Read Manifest

- `grpc/__init__.py` (full file) and `grpc/routes.py` imports.
- `docs/reference/extensions.md` and `docs/usage/extensions.md` gRPC sections (paths only).

## Contracts & Edge Cases

- Every name in the current `grpc.__all__` still imports from `vertebra.extensions.grpc`.
- `docs/reference/extensions.md` renders `vertebra.extensions.grpc.GrpcPlugin` and `GrpcServiceRegistry`; both paths keep working through the package re-export.
- Place each private helper with its only caller. If a helper serves two new modules, put it in the lower module of the import chain.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Registry, framing, schema generator, plugin | `test_grpc_service.py` | Passes unchanged |
| Package-level imports | `test_typing.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_grpc_service.py src/py/tests/unit/framework/test_typing.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `grpc/__init__.py` contains imports and `__all__` only.
- No logic change.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
