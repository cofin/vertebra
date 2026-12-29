---
type: Guide
title: "Route Codegen Targets & Inertia v3 Middleware"
description: "How vertebra.build.codegen turns Vertebra routes into TypeNode IR and TypeScript, Zod, Valibot, OpenAPI, Protobuf, and procedure client output, and how SyncInertiaMiddleware / AsyncInertiaMiddleware build Inertia v3 responses."
status: stable
tags:
  - architecture
  - frontend
  - codegen
  - typescript
  - inertia
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-executor
    at: "2026-11-29T22:09:00Z"
    commit: 5ae44413
  - by: agent:codex
    at: "2026-11-28T04:11:05Z"
    commit: 1b934b31942f637a62633a0b768ea2e1613b488b
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-executor
    at: "2026-11-17T05:50:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-build-codegen-init-py
    resource: repo:src/py/vertebra/build/codegen/__init__.py
    title: "Python implementation module (src/py/vertebra/build/codegen/__init__.py)"
  - id: src-build-codegen-ir-py
    resource: repo:src/py/vertebra/build/codegen/_ir.py
    title: "Python implementation module (src/py/vertebra/build/codegen/_ir.py)"
  - id: src-build-codegen-extractor-py
    resource: repo:src/py/vertebra/build/codegen/_extractor.py
    title: "Python implementation module (src/py/vertebra/build/codegen/_extractor.py)"
  - id: src-build-codegen-typescript-py
    resource: repo:src/py/vertebra/build/codegen/typescript.py
    title: "Python implementation module (src/py/vertebra/build/codegen/typescript.py)"
  - id: src-build-codegen-manifest-py
    resource: repo:src/py/vertebra/build/codegen/_manifest.py
    title: "Python implementation module (src/py/vertebra/build/codegen/_manifest.py)"
  - id: src-build-codegen-zod-py
    resource: repo:src/py/vertebra/build/codegen/zod.py
    title: "Python implementation module (src/py/vertebra/build/codegen/zod.py)"
  - id: src-build-codegen-valibot-py
    resource: repo:src/py/vertebra/build/codegen/valibot.py
    title: "Python implementation module (src/py/vertebra/build/codegen/valibot.py)"
  - id: src-build-codegen-openapi-py
    resource: repo:src/py/vertebra/build/codegen/openapi.py
    title: "Python implementation module (src/py/vertebra/build/codegen/openapi.py)"
  - id: src-build-codegen-protobuf-py
    resource: repo:src/py/vertebra/build/codegen/protobuf.py
    title: "Python implementation module (src/py/vertebra/build/codegen/protobuf.py)"
  - id: src-build-codegen-procedures-py
    resource: repo:src/py/vertebra/build/codegen/procedures.py
    title: "Python implementation module (src/py/vertebra/build/codegen/procedures.py)"
  - id: src-build-codegen-plugin-py
    resource: repo:src/py/vertebra/build/codegen/plugin.py
    title: "Python implementation module (src/py/vertebra/build/codegen/plugin.py)"
  - id: src-build-orchestrator-py
    resource: repo:src/py/vertebra/build/_orchestrator.py
    title: "BuildOrchestrator runtime routes.ts codegen emitter"
  - id: src-framework-inertia-init-py
    resource: repo:src/py/vertebra/framework/frontend/inertia/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/inertia/__init__.py)"
  - id: src-framework-ssr-init-py
    resource: repo:src/py/vertebra/framework/frontend/ssr/__init__.py
    title: "SSR clients and render_page_shell HTML shell renderer"
  - id: src-framework-router-py
    resource: repo:src/py/vertebra/framework/routing/router.py
    title: "Python implementation module (src/py/vertebra/framework/routing/router.py)"
  - id: src-tests-unit-build-codegen-test-codegen-extractor-py
    resource: repo:src/py/tests/unit/build/codegen/test_codegen_extractor.py
    title: "Python implementation module (src/py/tests/unit/build/codegen/test_codegen_extractor.py)"
---

# Route Codegen Targets & Inertia v3 Middleware

<!-- truth: start -->
- `TypeExtractor` lowers `Vertebra` route signatures, `enum.Enum` values, msgspec scalar string formats (`uuid`, `date-time`, `date`, `time`, `duration`, `decimal`), defaulted optional parameters, and `msgspec.Struct` schemas into a canonical `TypeNode` IR shared across TypeScript, Zod 4, Valibot v1, OpenAPI 3.1.0, Protobuf v3, and procedure generators.
- `CodegenPlugin.emit_all` is the single codegen path used by both `BuildOrchestrator._run_codegen` (`vtb js generate-types`, `vtb build`, `vtb dev`) and Python callers, selecting schema targets (`zod`, `valibot`, `openapi`, `protobuf`) from `[tool.vertebra]` `codegen_targets` (default `("zod",)`) or repeatable CLI `--target` flags.
- `TypeScriptGenerator` emits ambient `types.d.ts` (`export declare const routes`, `export declare const websocketRoutes`, `export declare function wsUrl`), while `render_routes_ts` (shared with `BuildOrchestrator._render_routes_ts`) emits runtime `routes.ts`.
- `SyncInertiaMiddleware` and `AsyncInertiaMiddleware` implement Inertia v3 (`X-Inertia`, BLAKE2b `digest_size=4` manifest version, async prop/iterable resolution, `onceProps` and `X-Inertia-Reset` metadata, `409 X-Inertia-Location` version mismatches, `Link` early hints, and `render_page_shell` SSR/CSR shell injection).
<!-- truth: end -->

[`vertebra.build.codegen`](../../../../../src/py/vertebra/build/codegen/__init__.py)[^src-build-codegen-init-py] converts handler signatures on a `Vertebra` application into a msgspec-tagged IR, then renders client artifacts through a single [`CodegenPlugin.emit_all`](../../../../../src/py/vertebra/build/codegen/plugin.py)[^src-build-codegen-plugin-py] pipeline used by both [`BuildOrchestrator`](../../../../../src/py/vertebra/build/_orchestrator.py)[^src-build-orchestrator-py] (`vtb js generate-types`, `vtb build`, `vtb dev`; see [Bundler, HMR & SSR](bundler-hmr-and-ssr.md)) and Python callers.

```mermaid
flowchart LR
    Vertebra["Vertebra.routes (Route)"] --> Collector["RouteCollector (_extractor.py)"]
    Collector --> Extractor["TypeExtractor (_extractor.py)"]
    Extractor --> IR["TypeNode IR + RouteMetadata"]
    IR --> Plugin["CodegenPlugin.emit_all (plugin.py)"]
    Plugin --> TS["TypeScriptGenerator (types.d.ts) + render_routes_ts (routes.ts) + ManifestGenerator (manifest.json)"]
    Plugin --> Zod["ZodGenerator (schemas.zod.ts)"]
    Plugin --> Valibot["ValibotGenerator (schemas.valibot.ts)"]
    Plugin --> Extra["OpenAPIGenerator (openapi.json), ProtobufGenerator (service.proto), ProcedureClientGenerator"]
```

## IR and extraction (`_ir.py`, `_extractor.py`)

[`TypeNode`](../../../../../src/py/vertebra/build/codegen/_ir.py)[^src-build-codegen-ir-py] is `msgspec.Struct(frozen=True, tag_field="_type", tag=True)` with subclasses `PrimitiveType`, `LiteralType`, `ArrayType`, `TupleType`, `GenericType` (`Set`, `Record`), `UnionType`, `ObjectType` (`fields`, `name`, `optional_fields`), `NamedTypeRef` (recursive models), `AnnotatedType`, `StreamType`, `RawType` (TypeVars), and `UnknownType`. Each implements `to_typescript()` and `iter_children()`.

[`TypeExtractor.from_hint`](../../../../../src/py/vertebra/build/codegen/_extractor.py)[^src-build-codegen-extractor-py] maps:

- `int` → `PrimitiveType("number", format="integer")`, `float` → `number`, `str` → `string`, `bool` → `boolean`, `None` → `null`, `bytes`/`bytearray`/`memoryview` → `Uint8Array`, `Any`/`object` → `UnknownType`.
- `uuid.UUID`, `datetime.datetime`, `datetime.date`, `datetime.time`, `datetime.timedelta`, and `decimal.Decimal` → `PrimitiveType("string", format=...)` (`uuid`, `date-time`, `date`, `time`, `duration`, `decimal`).
- `enum.Enum` → `LiteralType` (single member) or `UnionType` of `LiteralType` values; `list`, `set`, `dict`, `tuple` (`tuple[T, ...]` → array), PEP 604 and `Union`, `Literal`, `Annotated`, and sync/async iterators and generators (`StreamType`).
- `msgspec.Struct` (`msgspec.structs.fields`; a default makes the field optional) and dataclasses, cached per class.

`TypedDict`, `NamedTuple`, and Pydantic models fall through to `UnknownType`. `extract(handler)` returns one `TypeNode` per non-`self`/`cls` parameter (wrapping parameters with defaults in `ParameterMarker(required=False)`) plus the return type; it does not classify path, query, or body locations.

[`RouteCollector.collect(app)`](../../../../../src/py/vertebra/build/codegen/_extractor.py) extracts `RouteMetadata` per route from any supported framework application (`vertebra.Vertebra`, Litestar, FastAPI, Starlette, Flask, and Django `urlpatterns`), filtering out DI-injected parameters (`Dependency`, `NamedDependency`, `TypeDependency`, or parameters matching the route/app `DIRegistry`). `operation_id` is the lowercased method plus path segments joined by `.`, with `{id}` → `by_id`, `-` → `_`, and `root` for `/` (`GET /users/{id}` → `get.users.by_id`).

## Generators

| Generator | Module | Output |
| --- | --- | --- |
| `TypeScriptGenerator` / `render_routes_ts` | `typescript.py` | `TypeScriptGenerator` emits `// DO NOT EDIT` header, `export interface <Name>` per named `ObjectType` (`?` for optional fields), `export namespace Procedures { ... }` nested by `operation_id` segment, ambient `export declare const routes`, and WebSocket types/declarations when WebSocket routes exist. `render_routes_ts` (delegated by `BuildOrchestrator._render_routes_ts`) emits runtime `routes.ts` (`export const routes = { ... } as const;`, plus `websocketRoutes`, `WebSocketRouteName`, and `wsUrl` when WebSocket routes exist). `format_typescript` trims trailing whitespace. |
| `ZodGenerator` | `zod.py` | `import { z } from "zod";` using Zod 4 validators (`z.int()`, `z.uuid()`, `z.iso.datetime({ offset: true, local: true })`, `z.iso.date()`, `z.iso.time()`, `z.iso.duration()`, `z.enum(...)`, `z.record(z.string(), ...)`, `.optional()`). Supports `generate` and `emit_schema`. |
| `ManifestGenerator` | `_manifest.py` | `{"routes": {operation_id: {handlerName, method, paramsSchema, procedureId, protocol, responseSchema, route, channelKey?}}, "version": 1, "websocketRoutes"?: ...}`. |
| `ValibotGenerator` | `valibot.py` | `import * as v from 'valibot';` using Valibot v1 validators (`v.pipe(v.number(), v.integer())`, `v.pipe(v.string(), v.uuid())`, `v.pipe(v.string(), v.isoDate())`, aware and naive ISO `date-time`/`time`/`duration` regex pipes, `v.picklist([...])` for string enums and literal unions, `v.record(v.string(), ...)`, `v.optional(...)`, flattened `v.pipe(...)` constraints with strict `v.gtValue`/`v.ltValue`, and `v.InferOutput<typeof ...Schema>`). Verified with `tsc --strict` and `bun` against `valibot` v1. |
| `OpenAPIGenerator` | `openapi.py` | `generate` / `generate_json` producing an `"openapi": "3.1.0"` document with `integer` and scalar string formats. |
| `ProtobufGenerator` / `ProtobufParser` | `protobuf.py` | Bidirectional `.proto` ↔ `TypeNode` IR + `RouteMetadata`: `ProtobufGenerator` emits `syntax = "proto3";` messages plus one `service` (`unary`, `server_streaming`, `client_streaming`, `bidi` RPCs and `google.api.http` annotations), while `ProtobufParser` parses `.proto` files into `ProtoFileSpec`, `msgspec.Struct` stubs (`generate_python_stubs`), and `RouteMetadata` (`to_routes`). |
| `ProcedureClientGenerator` | `procedures.py` | Interfaces plus an `export interface ProcedureRpcClient` map from the `ProcedureRegistry` filled by `@procedure`. |

Unified parameter, body, and dependency markers come directly from [`vertebra.framework.params`](../../../../../src/py/vertebra/framework/params/__init__.py) (`Parameter`, `Body`, `FromBody`, `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `JSONBody`, `MsgPackBody`, `MultipartBody`, `URLEncodedBody`, `SkipValidation`) and [`vertebra.di`](../../../../../src/py/vertebra/di/__init__.py) (`Dependency`, `NamedDependency`, `TypeDependency`), and `_json_schema.py` defines `resolve_parameter_node` (used by Zod, Valibot, and OpenAPI targets) and `json_schema_to_type_node`.

[`CodegenPlugin(config, registry)`](../../../../../src/py/vertebra/build/codegen/plugin.py)[^src-build-codegen-plugin-py] subclasses `InitPlugin` and stores `CodegenConfig` under `CODEGEN_STATE_KEY = "codegen"` (`install_state`, `on_app_init` across Vertebra and Litestar `AppConfig`) while `emit_all(routes, output_dir=None)` writes all enabled targets (`types.d.ts`, `routes.ts`, `manifest.json`, `schemas.valibot.ts`, `schemas.zod.ts`, `openapi.json`, `service.proto`, and `procedures.client.ts`). `CodegenConfig.from_targets(targets, ...)` normalizes target names (`zod`, `valibot`, `openapi`, `protobuf`) with `enable_typescript`/`enable_routes`/`enable_manifest` enabled, and `CodegenConfig.load(pyproject_path)` loads `[tool.vertebra]` `codegen_targets` and `codegen_output` relative to the project directory. Direct `CodegenConfig()` defaults remain `output_dir=src/generated`, Valibot/Zod/OpenAPI/procedures on, Protobuf/typescript/routes/manifest off, `openapi_title="Vertebra API"`, `openapi_version="1.0.0"`.

## Watch helpers (`watch.py`)

`CodegenWatcher(project_dir, callback, poll_interval=0.5)` reruns `callback` on `.py` changes, skipping `.venv`, `node_modules`, `build`, `dist`, `target`, and cache directories. `HmrNotifier(base_url).notify()` POSTs to `/__vertebra/hmr/signal` on the Rust server. `HmrEventRouter.route_event(files)` uses `classify_file` (`python`/`frontend`/`config`/`unknown`) to broadcast `full-reload` or `update` messages to subscribed WebSocket clients.

## Inertia v3 (`framework/frontend/inertia/__init__.py`)

[`SyncInertiaMiddleware(config=None, ssr_client=None)` and `AsyncInertiaMiddleware(config=None, ssr_client=None)`](../../../../../src/py/vertebra/framework/frontend/inertia/__init__.py)[^src-framework-inertia-init-py] inherit `_BaseInertiaMiddleware` and turn an `InertiaResponse(component, props, encrypt_history, clear_history)` (helper `inertia()`) into an `InertiaHttpResponse(status, headers, body, early_hints)`. `AsyncInertiaMiddleware` awaits async prop callables and async iterables via `_resolve_async_value`, while `SyncInertiaMiddleware` resolves synchronous callables.

A [native route](../../../../../docs/usage/frontend-and-ssr.md#inertia-v3) awaits `AsyncInertiaMiddleware.process(request, inertia(component, props))` and returns its status, headers, and body through the native response tuple.

- **Version**: `get_version()` returns `InertiaConfig.version`, else the first 8 hex chars of the BLAKE2b digest (`digest_size=4`) of `manifest_path` (`dist/.vite/manifest.json`), else `"dev"`.
- **Headers & URLs**: Header lookups (`_get_header`) are case-insensitive across mapping and sequence header formats, and `_build_request_url` preserves query strings on `page["url"]` and `409` conflict redirects.
- **Conflict**: An `X-Inertia: true` `GET` whose `X-Inertia-Version` differs returns `409` with `X-Inertia-Location: <request.url>`.
- **XHR visit**: `200`, `Content-Type: application/json`, `X-Inertia: true`, `Vary: X-Inertia`, body is the JSON page object.
- **Initial visit & SSR shell**: `200` HTML rendered by [`render_page_shell`](../../../../../src/py/vertebra/framework/frontend/ssr/__init__.py)[^src-framework-ssr-init-py] with `<div id="app">`, optional SSR `head`/`body` from `ssr_client.render(page)` when `ssr_enabled` (CSR fallback on error), resolved `asset_manifest` tags (`early_hints` emitting HTTP `Link` headers and `csp_nonce_header` nonce propagation), `static_props`, and `<script data-page="app" type="application/json">`; templates containing only `<!--ssr-body-->` (without `<!--inertia-->` or `@inertia`) still receive the `<div id="app">` wrapper and `data-page` script.
- **Page object & shared data**: `component`, `props` (configured `shared_data` merged first and preserved during partial reloads), `url`, `version`, optional `encryptHistory`/`clearHistory`, and metadata `deferredProps`, `mergeProps`, `prependProps`, `deepMergeProps`, `scrollProps`, and `onceProps`.
- **Prop wrappers & reset**: `DeferredProp(once=..., expires_in=...)`, `MergeProp(prepend=...)`, `DeepMergeProp`, `OnceProp(expires_in=...)`, `ScrollProp`, and `OptionalProp`. `DeferredProp.once` emits `onceProps` metadata and honors `X-Inertia-Except-Once-Props`, while `X-Inertia-Reset` clears merge and `onceProps` metadata for named props without emitting non-standard fields. Partial reloads honor `X-Inertia-Partial-Component`, `X-Inertia-Partial-Data`, and `X-Inertia-Partial-Except`.

`InertiaConfig` fields are listed in [Routing & App](../../domains/framework/routing-and-app.md).

Provenance sources: [^src-build-codegen-typescript-py], [^src-build-codegen-manifest-py], [^src-build-codegen-zod-py], [^src-build-codegen-valibot-py], [^src-build-codegen-openapi-py], [^src-build-codegen-protobuf-py], [^src-build-codegen-procedures-py], [^src-framework-router-py], [^src-tests-unit-build-codegen-test-codegen-extractor-py].

[^src-build-codegen-init-py]: `src/py/vertebra/build/codegen/__init__.py` — Python implementation module (src/py/vertebra/build/codegen/__init__.py).
[^src-build-codegen-ir-py]: `src/py/vertebra/build/codegen/_ir.py` — Python implementation module (src/py/vertebra/build/codegen/_ir.py).
[^src-build-codegen-extractor-py]: `src/py/vertebra/build/codegen/_extractor.py` — Python implementation module (src/py/vertebra/build/codegen/_extractor.py).
[^src-build-codegen-typescript-py]: `src/py/vertebra/build/codegen/typescript.py` — Python implementation module (src/py/vertebra/build/codegen/typescript.py).
[^src-build-codegen-manifest-py]: `src/py/vertebra/build/codegen/_manifest.py` — Python implementation module (src/py/vertebra/build/codegen/_manifest.py).
[^src-build-codegen-zod-py]: `src/py/vertebra/build/codegen/zod.py` — Python implementation module (src/py/vertebra/build/codegen/zod.py).
[^src-build-codegen-valibot-py]: `src/py/vertebra/build/codegen/valibot.py` — Python implementation module (src/py/vertebra/build/codegen/valibot.py).
[^src-build-codegen-openapi-py]: `src/py/vertebra/build/codegen/openapi.py` — Python implementation module (src/py/vertebra/build/codegen/openapi.py).
[^src-build-codegen-protobuf-py]: `src/py/vertebra/build/codegen/protobuf.py` — Python implementation module (src/py/vertebra/build/codegen/protobuf.py).
[^src-build-codegen-procedures-py]: `src/py/vertebra/build/codegen/procedures.py` — Python implementation module (src/py/vertebra/build/codegen/procedures.py).
[^src-build-codegen-plugin-py]: `src/py/vertebra/build/codegen/plugin.py` — Python implementation module (src/py/vertebra/build/codegen/plugin.py).
[^src-build-orchestrator-py]: `src/py/vertebra/build/_orchestrator.py` — `BuildOrchestrator` runtime `routes.ts` codegen emitter.
[^src-framework-inertia-init-py]: `src/py/vertebra/framework/frontend/inertia/__init__.py` — Python implementation module (src/py/vertebra/framework/frontend/inertia/__init__.py).
[^src-framework-ssr-init-py]: `src/py/vertebra/framework/frontend/ssr/__init__.py` — SSR clients and `render_page_shell` HTML shell renderer.
[^src-framework-router-py]: `src/py/vertebra/framework/routing/router.py` — Python implementation module (src/py/vertebra/framework/routing/router.py).
[^src-tests-unit-build-codegen-test-codegen-extractor-py]: `src/py/tests/unit/build/codegen/test_codegen_extractor.py` — Python implementation module (src/py/tests/unit/build/codegen/test_codegen_extractor.py).
