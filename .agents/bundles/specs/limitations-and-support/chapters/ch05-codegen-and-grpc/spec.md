---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch05-codegen-and-grpc
title: "Align generated schemas and support gRPC-Web"
description: "Keep client contracts faithful to application types and serve Web and native calls through one registry."
status: draft
state: planned
planning_status: complete
depends_on_chapters: [ch04-agent-and-apex]
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T02:06:31Z
tags: [codegen, grpc, compatibility]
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
  - id: ingress
    resource: "repo:src/rs/vertebra-http/src/grpc.rs::is_grpc_request"
    title: "Native POST classification"
  - id: dispatch
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "Authentication, streaming and terminal status"
  - id: native
    resource: "repo:src/py/vertebra/framework/routing/grpc.py::grpc_stream_route"
    title: "Native response and cancellation"
---
# Align generated schemas and support gRPC-Web

## 1. Specification, Context & Provenance

<!-- truth: start -->
Generated clients must accept the same public fields after a reload as they do on the first build. Configuration and child generation take different paths.[^config][^reload]

The emitter collects objects by name. Two unrelated classes can share a name.[^schema] Registration metadata describes callable capabilities, but does not grant permission to expose them.[^procedures]

The native POST classifier matches a prefix that includes Web requests.[^ingress] The mounted registry already owns authentication and deadlines.[^dispatch] Native route helpers own a separate response stream.[^native]
<!-- truth: end -->

This chapter implements R5 of the [root specification](../../spec.md) after chapter 4 passes review.

## 2. Requirements, Concrete Contracts & Architecture

### Generated contracts

Use project settings on initial generation and reload. Apply explicit overrides last. Emit only visible inputs, preserving aliases, actual defaults, requiredness, constraints and recursive identity. A missing property differs from an explicit null. Resolve naming conflicts before rendering any target. Keep channel actions relative to the server and reverse them exactly once in the client.

Carry original field numbers, map keys, enum values, imports, oneof membership and both streaming flags through the parsed service representation.[^proto] Reject unsupported shapes rather than substituting strings. Version the public procedure signature and exposure flags. Only a supplied callable with the matching flag and an explicit application destination becomes a tool or method. Generating a client has no registration side effect.

### Wire contracts

Classify `application/grpc-web-text` and `application/grpc-web` before native gRPC. Separate the envelope from `+proto`, `+msgpack` and `+json`. Use Protobuf for unsuffixed Web calls. Preserve native negotiation. Enforce 4 MiB per message before buffering and during gzip expansion unless the caller supplies `None`.

Decode padded Base64 groups across arbitrary reads. Web unary and server streams end in a single uncompressed `0x80` frame, including on errors. Its four-byte big-endian length covers lowercase `name: value` lines ending in CRLF. Native responses use transport trailers. Preserve repeated metadata in order and encode binary values once. Apply authentication before method disclosure and keep interceptors inside the deadline. Stop work on disconnect even before the first yield.

### Alternatives Considered

Higher scores out of five favor more policy behind one interface and fewer sites to change. Counts refer to new Web transport adapters around `repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry`.[^dispatch]

| Interface | Depth | Locality | Adapters | Decision |
| --- | --- | --- | --- | --- |
| One Web envelope around registry dispatch | 5 | 5 | 1 | Choose. Binary and text share status handling across codecs. |
| Separate Web registry for each encoding | 2 | 2 | 2 | Reject. Authentication and deadline fixes must reach both implementations. |
| Transport per envelope and payload pair | 1 | 1 | 6 | Reject. Every error needs six terminal paths. |

### Non-Goals

Do not expose the process registry automatically, resolve remote schema imports, change listener TLS policy or implement Web client streaming. Keep health and reflection disabled by default.

### Failure Modes

Fail invalid configuration before writes. Reject unresolved references and ambiguous signatures before publication. Web client and bidirectional calls return `UNIMPLEMENTED` without invoking the handler. Invalid text input returns `INVALID_ARGUMENT`, overflow returns `RESOURCE_EXHAUSTED`, and expired deadlines return `DEADLINE_EXCEEDED`. Unexpected registry exceptions expose only `INTERNAL` and a generic message. A disconnected peer receives no further writes.

## 3. Documentation & OKF Knowledge Plan

Record sample outputs, compiler results and observed transport statuses for chapter 7. Compare them with `docs/reference/build-and-wasm/codegen.md`, `docs/reference/extensions/grpc.md`, `.agents/bundles/knowledge/domains/extensions/grpc.md` and `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md`. Chapter 7 owns support edits and the changelog, including manifest version 2 and the default message limit. Keep any unverified optional integrations explicit.

## 4. Requirement-to-Task Traceability Matrix

| R5 contract | Tasks | Observable result |
| --- | --- | --- |
| Settings and reload | t01–t03 | Matching files and filters after a config-only edit. Mixed changes reach healthy clients. |
| Shared field and component semantics | t04–t07 | Distinct recursive names survive registration order. No injected fields appear. |
| HTTP documents, manifest and links | t08–t10 | References resolve. Compiled links select the correct method and encode repeated keys. |
| Validator parity | t11–t13 | Both libraries accept recursive values and reject the same invalid examples. |
| Channels and pages | t14–t16 | Channel types compile in the right direction. Shared components retain every route. |
| Procedure version and exposure | t17, t31 | Flag changes alter versions. An unconfigured second app exposes nothing. |
| Protobuf round trip | t18–t21 | Compiled services preserve tags, oneof groups, typed maps and streaming sides. |
| Envelope and codec separation | t22–t26 | Split padded input decodes. Success and failure produce exactly one final Web status. |
| Call lifecycle | t27–t30 | Repeated values survive, interceptors unwind and idle producers stop before first yield. |
| Mounted interoperability | t32 | A live server returns Web status in the body and native status in HTTP/2 trailers. |

## 5. Implementation Plan

- [ ] t01 — Load generation settings from project configuration (tasks/t01-settings.md)
- [ ] t02 — Apply the same options on reload (tasks/t02-reload.md)
- [ ] t03 — Deliver mixed reload events (tasks/t03-events.md)
- [ ] t04 — Preserve field identity and defaults (tasks/t04-types.md)
- [ ] t05 — Resolve public parameters before generation (tasks/t05-visibility.md)
- [ ] t06 — Disambiguate recursive component names (tasks/t06-names.md)
- [ ] t07 — Carry JSON Schema constraints into generated types (tasks/t07-schema.md)
- [ ] t08 — Publish complete operations and component schemas (tasks/t08-openapi.md)
- [ ] t09 — Describe visible routes and socket directions (tasks/t09-manifest.md)
- [ ] t10 — Type routes and match links by method (tasks/t10-typescript.md)
- [ ] t11 — Share validator inputs and recursion detection (tasks/t11-validators.md)
- [ ] t12 — Validate generated Zod contracts (tasks/t12-zod.md)
- [ ] t13 — Validate generated Valibot contracts (tasks/t13-valibot.md)
- [ ] t14 — Keep distinct channel operations and schemas (tasks/t14-channels.md)
- [ ] t15 — Compile channel references and safe paths (tasks/t15-channel-client.md)
- [ ] t16 — Retain shared page routes (tasks/t16-pages.md)
- [ ] t17 — Version callable contracts and emit usable clients (tasks/t17-procedures.md)
- [ ] t18 — Retain Protobuf declarations (tasks/t18-proto-parse.md)
- [ ] t19 — Resolve imported and recursive message fields (tasks/t19-proto-runtime.md)
- [ ] t20 — Round-trip field tags and streaming signatures (tasks/t20-proto-render.md)
- [ ] t21 — Emit complete service schemas (tasks/t21-service-schema.md)
- [ ] t22 — Bound incremental message decoding (tasks/t22-limits.md)
- [ ] t23 — Keep Web bodies out of native decoding (tasks/t23-ingress.md)
- [ ] t24 — Separate Web envelopes from codecs (tasks/t24-web-wire.md)
- [ ] t25 — Dispatch typed JSON and enforce decoded limits (tasks/t25-codec.md)
- [ ] t26 — Terminate every Web call exactly once (tasks/t26-web-dispatch.md)
- [ ] t27 — Preserve repeated and binary metadata (tasks/t27-metadata.md)
- [ ] t28 — Run interceptors inside deadlines (tasks/t28-interceptors.md)
- [ ] t29 — Enable optional health and reflection services (tasks/t29-discovery.md)
- [ ] t30 — Cancel producers before the first yield (tasks/t30-disconnect.md)
- [ ] t31 — Register procedures only on the chosen application (tasks/t31-bind.md)
- [ ] t32 — Exercise mounted services across transports (tasks/t32-wire-check.md)
Follow local task dependencies. Shared test files serialize edits. Use strict compiler and runtime fixtures following `src/py/tests/unit/build/codegen/test_codegen_typescript.py:674-679`. Run compilation with the project TypeScript compiler and Bun, Zod 4, Valibot 1 and protoc available. Treat unavailable dependencies as missing evidence.

Run the Rust wire tests, rebuild native modules and exercise the Python suites together.

```sh
cargo test --quiet --manifest-path src/rs/Cargo.toml -p vertebra-http --test it grpc_wire
make dev
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/extensions/grpc src/py/tests/integration/server/test_a2a_grpc_ingress.py
uv run --no-sync ruff check src/py/vertebra/build src/py/vertebra/extensions/grpc src/py/vertebra/framework/routing/grpc.py src/py/vertebra/utils/grpc.py
```

## 6. Current State & Remaining Plan Snapshot

All worksheets are pending. Start with project settings after chapter 4. Require generated client compilation, live transport checks and review before chapter 6. The root release checks still apply.
