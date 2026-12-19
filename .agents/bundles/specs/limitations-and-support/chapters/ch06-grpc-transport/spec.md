---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch06-grpc-transport
title: "Serve native gRPC and gRPC-Web through one registry"
description: "Separate Web and native gRPC ingress, support streaming Base64 and JSON codecs, fix pre-yield native disconnect cancellation, and add optional health and reflection."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 3
last_reviewed_commit: "a004684f"
created_at: 2026-12-19T02:06:31Z
tags: [grpc, http, compatibility]
sources:
  - id: ingress
    resource: "repo:src/rs/vertebra-http/src/grpc.rs::is_grpc_request"
    title: "Native POST classification"
  - id: dispatch
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "Authentication, streaming and terminal status"
  - id: native
    resource: "repo:src/rs/vertebra-py/src/grpc.rs::GrpcResponseStream"
    title: "Native response stream limits and disconnect detection"
---
# Serve native gRPC and gRPC-Web through one registry

## 1. Specification, Context & Provenance

<!-- truth: start -->
The native POST classifier currently matches `application/grpc-web` as native gRPC.[^ingress] `GrpcServiceRegistry` owns authentication and deadlines while `GrpcResponseStream` must support `Option<usize>` limits and `STATE_OPEN` disconnect detection before the first yield.[^dispatch][^native]
<!-- truth: end -->

Split from `ch05-codegen-and-grpc` so gRPC-Web and native transport run in 6 waves concurrently with `ch05-codegen`.

## 2. Requirements, Concrete Contracts & Architecture

Classify `application/grpc-web-text` and `application/grpc-web` before native gRPC. Enforce 4 MiB default per message with `None` unbounded option across both native Rust and ASGI paths. End every Web call with one uncompressed `0x80` trailer frame, support repeated/binary metadata, interceptors inside deadlines, optional health & reflection in `extensions/grpc/discovery.py`, and pre-yield disconnect cancellation.

## 3. Documentation & OKF Knowledge Plan

Supply live transport test evidence to `ch09-limitation-records-and-release`.

## 4. Requirement-to-Task Traceability Matrix

| R5 transport contract | Tasks | Observable result |
| --- | --- | --- |
| Limits, ingress & native stream | t01-t03 | Web bodies bypass native decoder; `max_message_bytes=None` and pre-yield disconnect work on real `GrpcResponseStream`. |
| Metadata, Web wire & dispatch | t04-t07 | Split Base64 decodes; single `0x80` trailer on success/error; interceptors and `mount_prefix` work. |
| Discovery, disconnect & live check | t08-t10 | Health/reflection interop passes; mounted h2c and gRPC-Web pass live checks. |

## 5. Implementation Plan

- [x] [616c5600] t01 — Bound incremental message decoding (tasks/t01-limits.md)
- [x] [616c5600] t02 — Keep Web bodies out of native decoding (tasks/t02-ingress.md)
- [x] [616c5600] t03 — Fix native GrpcResponseStream pre-yield disconnect, Option<usize> limits, and route parity (tasks/t03-native-stream.md)
- [x] [616c5600] t04 — Preserve repeated and binary metadata in GrpcContext (tasks/t04-metadata-ctx.md)
- [x] [616c5600] t05 — Separate Web envelopes from codecs (tasks/t05-web-wire.md)
- [x] [616c5600] t06 — Dispatch typed JSON, enforce limits, and terminate every Web call once (tasks/t06-web-dispatch.md)
- [x] [616c5600] t07 — Run interceptors inside deadlines and strip mount prefixes (tasks/t07-interceptors.md)
- [x] [616c5600] t08 — Enable optional health and reflection services (tasks/t08-discovery.md)
- [x] [616c5600] t09 — Cancel ASGI producers before the first yield (tasks/t09-asgi-disconnect.md)
- [x] [616c5600] t10 — Exercise mounted services across transports (tasks/t10-wire-check.md)

```sh
cargo test --quiet --manifest-path src/rs/Cargo.toml -p vertebra-http --test it grpc_wire
gmake dev-ext EXT=core && cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc src/py/tests/integration/server/test_a2a_grpc_ingress.py
```

## 6. Current State & Remaining Plan Snapshot

All 10 tasks are completed (`616c5600`) and verified across Rust wire/dispatcher tests (51/51 + 7/7) and Python unit + live embedded/SHM integration tests (180/180).
