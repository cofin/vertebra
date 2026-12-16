---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch03-build-codegen-grpc-apex
title: "Build, Codegen, gRPC, and Oracle APEX Fixes"
description: "Resolve six backlog issues (#451, #452, #463, #546, #547, #548) across vertebra.build, vertebra.build.codegen, vertebra.extensions.grpc, and vertebra.extensions.apex."
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: 09acc1c10
created_at: "2026-12-15T22:25:00Z"
tags:
  - build
  - codegen
  - grpc
  - apex
  - bugfix
sources:
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Project workflow, Ruff/Mypy rules, and Fast Chapter Gate"
  - id: build-typecheck
    resource: repo:src/py/vertebra/build/typecheck.py::TSGO_CHECKSUMS
    title: "Managed tsgo platform mapping, checksums, and runner"
  - id: build-executor
    resource: repo:src/py/vertebra/build/executor.py::build_exec_argv
    title: "Frontend package manager executor and environment helpers"
  - id: build-testrunner
    resource: repo:src/py/vertebra/build/testrunner.py::run_js_test_suite
    title: "JavaScript/TypeScript test suite discovery and runner"
  - id: codegen-openapi
    resource: repo:src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator._apply_constraints
    title: "OpenAPI 3.1.0 specification generator"
  - id: codegen-zod
    resource: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator._apply_constraints
    title: "Zod 4 schema generator"
  - id: codegen-procedures
    resource: repo:src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry
    title: "Thread-safe RPC procedure registry"
  - id: codegen-protobuf
    resource: repo:src/py/vertebra/build/codegen/protobuf.py::ProtobufParser.parse
    title: "Bidirectional Protobuf v3 parser and generator"
  - id: codegen-plugin
    resource: repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig
    title: "Codegen configuration and plugin orchestration"
  - id: grpc-utils
    resource: repo:src/py/vertebra/utils/grpc.py::encode_lpm_frame
    title: "Pure gRPC LPM frame codec"
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry.handle_asgi
    title: "ASGI gRPC service registry and dispatcher"
  - id: grpc-routes
    resource: repo:src/py/vertebra/framework/routing/grpc.py::grpc_unary_route
    title: "Native unary and server-streaming gRPC route helpers"
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine.sync_batch
    title: "Oracle APEX offline HLC sync engine"
  - id: apex-session
    resource: repo:src/py/vertebra/extensions/apex/session.py::OracleSessionManager.build_attach_plsql
    title: "Oracle APEX handoff auth and scoped PL/SQL session manager"
  - id: apex-gateway
    resource: repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_ords_rest
    title: "Oracle APEX and ORDS MCP/A2A gateway"
  - id: apex-openapi
    resource: repo:src/py/vertebra/extensions/apex/openapi.py::DualityViewMCPHandler
    title: "ORDS OpenAPI and 26ai Duality View MCP handler"
  - id: http-client
    resource: repo:src/py/vertebra/utils/http_client.py::AsyncHttpClient
    title: "Shared native outbound HTTP client"
---

# Chapter 03: Build, Codegen, gRPC, and Oracle APEX Fixes

<!-- truth: start -->
- Resolves six GitHub issues (`#451`, `#452`, `#463`, `#546`, `#547`, `#548`) across eight serialized/parallel task worksheets (`ch03:t01`..`ch03:t08`) with zero shared files among concurrently ready tasks.
- Populates verified SHA-256 checksums for all six `tsgo` targets (`7.0.0-dev.20250601.1`) including `win32-arm64` (`#451`) and propagates `<frontend_root>/node_modules` ahead of caller `NODE_PATH` in Vite/asset, `tsgo`, and JS test runners (`#452`).
- Fixes OpenAPI 3.1 numeric exclusive bounds, Zod regex escaping and empty unions, `CodegenConfig.enable_procedures` defaults, `ProcedureRegistry` read locking, and balanced nested Protobuf parsing plus integer mapping (`#546`).
- Wires gzip LPM compression/decompression, `grpc-timeout` deadline enforcement, `grpc-status-details-bin` trailers, pre-header HTTP/auth/method/codec checks, `INTERNAL` error redaction, and native inbound size/cancel semantics (`#547`).
- Adds built-in `AsyncHttpClient` default ORDS transports to `ApexGateway`, `DualityViewMCPHandler`, and `ORDSMCPSynthesizer` (`#463`), persists offline sync mutations to Oracle, propagates handoff `roles` and `workspace_id`, clears VPD context on detach, and omits empty ORDS bearer tokens (`#548`).
- Shared docs and OKF limitation chapters remain untouched until `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

`ch03-build-codegen-grpc-apex` is an independent root chapter PR in the `backlog-fixes` stack covering six open Python issues (`#451`, `#452`, `#463`, `#546`, `#547`, `#548`). Every change stays confined to `src/py/vertebra/build/`, `src/py/vertebra/utils/grpc.py`, `src/py/vertebra/framework/routing/grpc.py`, `src/py/vertebra/extensions/grpc/`, `src/py/vertebra/extensions/apex/`, and their canonical unit test modules under `src/py/tests/unit/`.

### 1.2 Baseline Invariants

- All Python edits omit `from __future__ import annotations`, use PEP 585/604/695 annotations, keep zero inline `#` comments, and satisfy Ruff + Mypy strict checks[^workflow].
- No task modifies `src/py/vertebra/cli/` (owned by `ch01`), `src/rs/`, `src/ts/`, or `.agents/bundles/knowledge/**` (owned by `ch12`).
- Every task writes observable assertions into existing canonical unit test files using `@pytest.mark.parametrize` where inputs vary.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R3.1`..`R3.6`)

- **`R3.1` (`#451`, `ch03:t01`)**: Add `("win32", "arm64"): "win32-arm64"` and `("win32", "aarch64"): "win32-arm64"` to `TSGO_PLATFORMS`[^build-typecheck], populate `TSGO_CHECKSUMS["7.0.0-dev.20250601.1"]` with verified npm tarball SHA-256 digests for all six platforms, and keep fail-closed behavior for unpinned versions.
- **`R3.2` (`#452`, `ch03:t02` -> `ch03:t03`)**: Add a shared `build_node_path_env` helper in `executor.py`[^build-executor] that prepends `<frontend_root>/node_modules` ahead of existing `NODE_PATH` entries, and apply it in `_vite.py`, `spa.py`, `typecheck.py`[^build-typecheck], and `testrunner.py`[^build-testrunner].
- **`R3.3` (`#546`, `ch03:t04` -> `ch03:t05`)**:
  - `OpenAPIGenerator._apply_constraints` emits numeric `exclusiveMinimum` and `exclusiveMaximum` values per JSON Schema 2020-12[^codegen-openapi].
  - `ZodGenerator._apply_constraints` preserves existing backslash escapes in regex patterns, and `_render_union` skips `z.enum([])` on empty unions[^codegen-zod].
  - `CodegenConfig.enable_procedures` defaults to `False` consistently with `CodegenConfig.from_targets`[^codegen-plugin].
  - `ProcedureRegistry` guards `get`, `get_all`, `get_version`, `__len__`, and `__contains__` with `_lock`[^codegen-procedures].
  - `ProtobufParser.parse` parses nested `message`, `enum`, `oneof`, and `option` blocks with balanced-brace scanning, and `ProtobufGenerator._node_to_proto_type` maps `PrimitiveType(kind="number", format="integer")` to `int64`[^codegen-protobuf].
- **`R3.4` (`#547`, `ch03:t06`)**:
  - `encode_lpm_frame` and `decode_lpm_frames` compress and decompress flag-`1` LPM payloads using `gzip` while enforcing `max_message_bytes`[^grpc-utils].
  - `GrpcServiceRegistry` negotiates `grpc-encoding`/`grpc-accept-encoding`, enforces `ctx.timeout_seconds` deadlines (`DEADLINE_EXCEEDED`), includes `grpc-status-details-bin` in `_send_trailers`, validates HTTP `POST`, auth, method lookup, and codec before emitting `http.response.start`, and redacts unhandled `INTERNAL` exception messages[^grpc-registry].
  - `grpc_unary_route` and `grpc_stream_route` enforce inbound `max_message_bytes`, map malformed `grpc-timeout` to `INVALID_ARGUMENT`, and map `asyncio.CancelledError` to `CANCELLED`[^grpc-routes].
- **`R3.5` (`#463`, `ch03:t07`)**: Provide built-in `AsyncHttpClient`-backed[^http-client] default ORDS transports in `ApexGateway` (`ords_base_url` / `http_client` parameters)[^apex-gateway], `DualityViewMCPHandler`, and `ORDSMCPSynthesizer`[^apex-openapi] while preserving custom transport injection and failing fast when no transport or URL is available.
- **`R3.6` (`#548`, `ch03:t08`)**:
  - Persist accepted `ApexOfflineSyncEngine.sync_batch` `set_item` mutations once inside `OracleSessionManager.acquire_scoped(pool, context, ...)`, update `_etags`, enforce strict `<= watermark` checks, bound in-memory maps, and require `row_handler` for non-`set_item` mutations[^apex-bridge].
  - Preserve `roles` in `ApexHandoffClaims.to_session_context`, wire `workspace_id` in `build_attach_plsql`, clear VPD context in `build_detach_plsql`, and omit empty ORDS bearer tokens in `execute_ords_rest`[^apex-session][^apex-gateway].

### Non-Goals

- Do not touch `cli/js.py` (`ch01`), Rust crates (`src/rs/vertebra-bundler/`), TypeScript packages (`src/ts/`), or `.agents/bundles/knowledge/` (`ch12`).
- Do not introduce live network or live Oracle database dependencies into unit tests; use local fakes and `AsyncHttpRequester` test doubles.

### Failure Modes

- **Unverified or altered `tsgo` checksums**: Using placeholder hashes fails verification or weakens supply-chain integrity; `ch03:t01` pins the exact SHA-256 digests verified from `@typescript/native-preview-*` `7.0.0-dev.20250601.1` tarballs.
- **ASGI event ordering in `GrpcServiceRegistry`**: Existing tests inspect `events[-1]["headers"]` for `grpc-status`; delaying `http.response.start` until after pre-dispatch checks must still emit `http.response.trailers` (or update Trailers-Only assertions consistently) without breaking HTTP/2 semantics.
- **APEX `FakeOraclePool` statement count**: Because `ApexOfflineSyncEngine.sync_batch` previously executed an empty `pass` block inside `acquire_scoped`, adding real SQL execution changes `len(pool.conn.executed)` in `test_apex.py`; `ch03:t08` updates that assertion to verify the persistence statement explicitly.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| `NODE_PATH` Injection (`#452`) | Shared `build_node_path_env` in `executor.py`[^build-executor] consumed by `_vite.py`, `spa.py`, `typecheck.py`, `testrunner.py` | (B) Duplicate `os.environ` splicing in each module; (C) Mutate `os.environ["NODE_PATH"]` globally | **Depth:** high (`1` canonical env builder); **Locality:** isolated to 4 build modules with zero global env leakage; **Adapters:** `0` wrapper processes. |
| Nested Protobuf Parsing (`#546`) | Balanced `{ ... }` block scanner helper inside `protobuf.py`[^codegen-protobuf] | (B) Add external `lark`/`antlr` parser dependency; (C) Deeper regex backtracking | **Depth:** high (`0` new runtime deps); **Locality:** self-contained inside `ProtobufParser`; **Adapters:** `0` grammar adapters. |
| Default ORDS HTTP Transport (`#463`) | Internal adapter wrapping `AsyncHttpClient` / `AsyncHttpRequester`[^http-client] inside `apex/openapi.py` and `apex/gateway.py` | (B) Add `httpx` dependency; (C) Require callers to inject custom transports everywhere | **Depth:** high (reuses existing Rust-backed pooled client); **Locality:** 2 APEX modules (`<= 3` files); **Adapters:** `1` private transport adapter class. |

## 3. Documentation & OKF Knowledge Plan

No shared documentation or knowledge chapters are edited in `ch03`. Once `ch03` merges, `ch12-packaging-and-docs` (`#529`) updates `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md` and `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md` to remove the resolved `#451`, `#452`, `#463`, and `#546`–`#548` limitation bullets.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Owning Files | Canonical Test File |
| --- | --- | --- | --- | --- |
| `R3.1` `tsgo` checksums & `win32-arm64` | `#451` | `ch03:t01` | `build/typecheck.py` | `tests/unit/build/test_typecheck.py` |
| `R3.2` `NODE_PATH` helper & asset runner | `#452` | `ch03:t02` | `build/executor.py`, `build/_vite.py`, `build/spa.py` | `tests/unit/build/test_tauri_target_and_executor.py` |
| `R3.2` `NODE_PATH` typecheck & testrunner | `#452` | `ch03:t03` | `build/typecheck.py`, `build/testrunner.py` | `tests/unit/build/test_typecheck.py`, `tests/unit/build/test_js_test_runner.py` |
| `R3.3` OpenAPI 3.1, Zod, CodegenConfig | `#546` | `ch03:t04` | `build/codegen/openapi.py`, `build/codegen/zod.py`, `build/codegen/plugin.py` | `tests/unit/build/codegen/test_codegen_suite.py`, `tests/unit/build/codegen/test_codegen_zod.py` |
| `R3.3` ProcedureRegistry lock & Protobuf | `#546` | `ch03:t05` | `build/codegen/procedures.py`, `build/codegen/protobuf.py` | `tests/unit/build/codegen/test_codegen_suite.py`, `tests/unit/build/codegen/test_codegen_typescript.py` |
| `R3.4` gRPC compression, timeout, details, redaction | `#547` | `ch03:t06` | `utils/grpc.py`, `extensions/grpc/registry.py`, `framework/routing/grpc.py` | `tests/unit/extensions/grpc/test_routes.py` |
| `R3.5` Built-in ORDS HTTP transport | `#463` | `ch03:t07` | `extensions/apex/gateway.py`, `extensions/apex/openapi.py` | `tests/unit/extensions/apex/test_apex.py` |
| `R3.6` APEX sync SQL, handoff, VPD, bearer guard | `#548` | `ch03:t08` | `extensions/apex/bridge.py`, `extensions/apex/session.py`, `extensions/apex/gateway.py` | `tests/unit/extensions/apex/test_apex.py` |

## 5. Implementation Plan

- [x] [15243f6] `ch03:t01` — `#451`: Populate `TSGO_CHECKSUMS` for `7.0.0-dev.20250601.1` and add `win32-arm64` platform mapping (`build/typecheck.py`)
- [x] [15243f6] `ch03:t02` — `#452`: Add `build_node_path_env` in `build/executor.py` and wire into `build/_vite.py` and `build/spa.py`
- [x] [15243f6] `ch03:t03` — `#452`: Wire `build_node_path_env` into `build/typecheck.py` and `build/testrunner.py` (`depends_on: ["ch03:t01", "ch03:t02"]`)
- [x] [15243f6] `ch03:t04` — `#546`: Emit OpenAPI 3.1 numeric bounds, fix Zod regex escaping and empty unions, and align `CodegenConfig.enable_procedures` (`build/codegen/{openapi,zod,plugin}.py`)
- [x] [15243f6] `ch03:t05` — `#546`: Lock `ProcedureRegistry` reads and support balanced nested Protobuf blocks plus `int64` mapping (`build/codegen/{procedures,protobuf}.py`, `depends_on: ["ch03:t04"]`)
- [x] [15243f6] `ch03:t06` — `#547`: Wire gzip LPM compression, `grpc-timeout`, `grpc-status-details-bin`, pre-header checks, `INTERNAL` redaction, and native route inbound/cancel fixes
- [x] [15243f6] `ch03:t07` — `#463`: Wire default `AsyncHttpClient` ORDS transports in `ApexGateway`, `DualityViewMCPHandler`, and `ORDSMCPSynthesizer`
- [x] [15243f6] `ch03:t08` — `#548`: Persist `ApexOfflineSyncEngine` mutations to Oracle, propagate handoff `roles`/`workspace_id`, clear VPD on detach, and guard empty ORDS bearer tokens (`depends_on: ["ch03:t07"]`)

### Chapter Verification Checkpoint

After completing `ch03:t01`..`ch03:t08`, run the scoped Fast Chapter Gate covering all touched Python files and canonical tests (`uv run --no-sync ruff check ...`, `uv run --no-sync mypy ...`, and targeted `pytest -q --tb=short`) before committing the PR branch.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch03-build-codegen-grpc-apex` is planned (`status: draft`, `state: planned`, `plan_revision: 1`) with eight executable task worksheets (`ch03:t01`..`ch03:t08`) ready for execution in two non-overlapping steps (`t01, t02, t04, t06, t07` in step 1; `t03, t05, t08` in step 2).
