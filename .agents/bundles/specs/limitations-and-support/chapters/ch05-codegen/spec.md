---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch05-codegen
title: "Align generated schemas, Django collection, and procedure contracts"
description: "Keep client contracts faithful to application types across reload, OpenAPI, Zod 4, Valibot 1, AsyncAPI, Inertia, Protobuf, and procedure binding."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T02:06:31Z
tags: [codegen, compatibility]
sources:
  - id: config
    resource: "repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig"
    title: "Output selection and document metadata"
  - id: reload
    resource: "repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator"
    title: "Initial and child generation"
  - id: schema
    resource: "repo:src/py/vertebra/build/codegen/_emitter.py::SchemaEmitter"
    title: "Named type collection"
  - id: procedures
    resource: "repo:src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry"
    title: "Callable registration and versioning"
  - id: proto
    resource: "repo:src/py/vertebra/build/codegen/protobuf.py::ProtoSpec"
    title: "Parsed service representation"
---
# Align generated schemas, Django collection, and procedure contracts

## 1. Specification, Context & Provenance

<!-- truth: start -->
Generated clients must accept the same public fields after a reload as on initial build.[^config][^reload] The emitter disambiguates colliding component names, collects routes across all 5 hosts including Django, and preserves Protobuf declarations and explicit procedure exposure.[^schema][^procedures][^proto]
<!-- truth: end -->

Split from `ch05-codegen-and-grpc` so pure-Python codegen runs in 5 waves concurrently with `ch06-grpc-transport`.

## 2. Requirements, Concrete Contracts & Architecture

Honor `CodegenConfig` settings on initial generation and reload. Collect routes from Litestar, FastAPI, Starlette, Flask, and Django (`URLResolver`). Emit explicit Zod 4 and Valibot 1 defaults with two-parameter recursive types, keep `StrEnum` in `protobuf.py`, detect async generators in `@procedure`, and verify `.proto` output with `/opt/homebrew/bin/protoc`.

## 3. Documentation & OKF Knowledge Plan

Supply compilation and test evidence to `ch09-limitation-records-and-release`.

## 4. Requirement-to-Task Traceability Matrix

| R5 contract | Tasks | Observable result |
| --- | --- | --- |
| Settings & reload | t01-t03 | Matching outputs after config-only edits; mixed reload events delivered. |
| Field, component & Django visibility | t04-t07 | Recursive names disambiguated; Django routes collected; injected fields excluded. |
| OpenAPI, manifest, TS, Zod 4, Valibot 1 | t08-t13 | Generated clients and validators compile under strict TS and pass runtime fixtures. |
| Channels, pages & procedures | t14-t17, t22 | Channel directions, shared pages, async-gen procedures, and explicit app binding pass. |
| Protobuf & gRPC proto schema | t18-t21 | `protoc` compiles generated `.proto` with tags, oneof, maps, and streaming flags intact. |

## 5. Implementation Plan

- [x] [24f72351] t01 — Load generation settings from project configuration (tasks/t01-settings.md)
- [x] [24f72351] t02 — Apply the same options on reload (tasks/t02-reload.md)
- [x] [24f72351] t03 — Deliver mixed reload events (tasks/t03-events.md)
- [x] [24f72351] t04 — Preserve field identity and defaults (tasks/t04-types.md)
- [x] [24f72351] t05 — Resolve public parameters and Django routes before generation (tasks/t05-visibility.md)
- [x] [24f72351] t06 — Disambiguate recursive component names (tasks/t06-names.md)
- [x] [24f72351] t07 — Carry JSON Schema constraints into generated types (tasks/t07-schema.md)
- [x] [24f72351] t08 — Publish complete operations and component schemas (tasks/t08-openapi.md)
- [x] [24f72351] t09 — Describe visible routes and socket directions (tasks/t09-manifest.md)
- [x] [24f72351] t10 — Type routes and match links by method (tasks/t10-typescript.md)
- [x] [24f72351] t11 — Share validator inputs and recursion detection (tasks/t11-validators.md)
- [x] [24f72351] t12 — Validate generated Zod contracts (tasks/t12-zod.md)
- [x] [24f72351] t13 — Validate generated Valibot contracts (tasks/t13-valibot.md)
- [x] [2a2990d2] t14 — Keep distinct channel operations and schemas (tasks/t14-channels.md)
- [x] [2a2990d2] t15 — Compile channel references and safe paths (tasks/t15-channel-client.md)
- [x] [2a2990d2] t16 — Retain shared page routes (tasks/t16-pages.md)
- [x] [2a2990d2] t17 — Version callable contracts and emit usable clients (tasks/t17-procedures.md)
- [x] [2a2990d2] t18 — Retain Protobuf declarations (tasks/t18-proto-parse.md)
- [x] [2a2990d2] t19 — Resolve imported and recursive message fields (tasks/t19-proto-runtime.md)
- [x] [2a2990d2] t20 — Round-trip field tags and streaming signatures (tasks/t20-proto-render.md)
- [x] [2a2990d2] t21 — Emit complete service schemas (tasks/t21-service-schema.md)
- [x] [2a2990d2] t22 — Register procedures only on the chosen application (tasks/t22-bind.md)

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/extensions/grpc/test_grpc_proto.py
uv run --no-sync ruff check src/py/vertebra/build src/py/vertebra/extensions/grpc/proto.py
```

## 6. Current State & Remaining Plan Snapshot

All 22 pure-Python tasks are pending and run in 5 waves inside Lane 3.
