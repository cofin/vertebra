---
type: Concept
title: Codegen, gRPC, APEX, and Broker Limitations
description: Residual support boundaries, intentional design choices, and external runtime constraints across vertebra.build.codegen, vertebra.extensions.grpc, vertebra.extensions.apex, and vertebra.extensions.broker.
status: stable
tags:
  - domains
  - extensions
  - codegen
  - grpc
  - apex
  - broker
  - limitations
generated:
  by: agent:executor
  at: "2026-12-15T14:50:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:35:00Z"
    commit: 48cc1425
  - by: agent:bb-executor
    at: "2026-12-17T06:00:00Z"
    commit: 5adf4c459
  - by: agent:executor
    at: "2026-12-15T14:50:00Z"
    commit: 0e7787446
sources:
  - id: codegen-asyncapi
    resource: repo:src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator.generate
    title: AsyncAPI 3.0.0 generator, components.schemas, explicit directions, and channels runtime template
  - id: codegen-inertia
    resource: repo:src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages
    title: Multi-route Inertia page extraction, hoisted named types, and shared prop inference
  - id: codegen-openapi
    resource: repo:src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator._apply_constraints
    title: OpenAPI 3.1.0 generator, metadata extras, and JSON Schema 2020-12 bounds emission
  - id: codegen-emitter
    resource: repo:src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter.generate
    title: Shared validator emitter, recursive ref hoisting, and dependency ordering
  - id: codegen-procedures
    resource: repo:src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry
    title: Thread-safe global procedure registry, contract version hashing, and TS runtime client generator
  - id: codegen-protobuf
    resource: repo:src/py/vertebra/build/codegen/protobuf.py::ProtobufParser.parse
    title: Balanced-brace proto3 parser (imports, reserved, map, oneof, streams), IR conversion, and stub generator
  - id: codegen-zod
    resource: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator._apply_constraints
    title: Zod 4 schema emitter, decimal regex, defaults, constraints, and lazy recursive refs
  - id: codegen-valibot
    resource: repo:src/py/vertebra/build/codegen/valibot.py::ValibotGenerator._apply_constraints
    title: Valibot 1 schema emitter, decimal regex, defaults, constraints, and lazy recursive refs
  - id: codegen-ts
    resource: repo:src/py/vertebra/build/codegen/typescript.py::_ROUTES_RUNTIME_PREAMBLE
    title: TypeScript route generator, visible parameters, conflict checks, and runtime matcher preamble
  - id: codegen-watch
    resource: repo:src/py/vertebra/build/codegen/watch.py::CodegenWatcher
    title: Codegen file watcher (.py, .pyi, pyproject.toml) and ordered HmrEventRouter
  - id: frontend-dev-hmr
    resource: repo:src/py/vertebra/framework/frontend/dev.py::HmrNotifier
    title: HmrNotifier HTTP signal sender (moved from build/codegen/watch.py)
  - id: codegen-extractor
    resource: repo:src/py/vertebra/build/codegen/_extractor.py::TypeExtractor.from_hint
    title: Python type hint extractor and IR fallback rules
  - id: codegen-json-schema
    resource: repo:src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node
    title: JSON Schema to IR converter with local $ref, allOf, and strict keyword checks
  - id: codegen-metadata
    resource: repo:src/py/vertebra/build/codegen/metadata.py::RouteCollector.collect
    title: Multi-framework route collector (including Django URLResolver) and DI parameter exclusion
  - id: codegen-manifest
    resource: repo:src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator.generate
    title: Codegen Manifest v2 generator
  - id: codegen-plugin
    resource: repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig.load
    title: CodegenConfig loading from BuildConfig and explicit procedure binding
  - id: grpc-framing
    resource: repo:src/py/vertebra/utils/grpc.py::decode_lpm_frames
    title: Incremental LpmDecoder, 4 MiB default cap, chunked gzip inflation cap, and metadata/timeout codecs
  - id: grpc-status
    resource: repo:src/py/vertebra/extensions/grpc/status.py::GrpcContext
    title: gRPC status codes, errors, repeated/-bin/initial/trailing metadata context, and GrpcInterceptor
  - id: grpc-web-wire
    resource: repo:src/py/vertebra/extensions/grpc/framing.py::WebTextDecoder
    title: gRPC-Web media type parsing, streaming Base64 WebTextDecoder, and 0x80 trailer frame encoder
  - id: grpc-discovery
    resource: repo:src/py/vertebra/extensions/grpc/discovery.py::GrpcHealthService
    title: Optional gRPC Health (v1) and Server Reflection (v1) services with synthetic Struct descriptors
  - id: grpc-plugin
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcPlugin.__init__
    title: GrpcPlugin configuration, compression, interceptors, health/reflection wiring, and mutual-exclusion check
  - id: grpc-proto
    resource: repo:src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator._scalar_or_message_type
    title: ProtoSpec-backed proto3 schema generation with IntEnum, oneof, imports, and stable tags
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry.handle_asgi
    title: GrpcServiceRegistry unified native gRPC and gRPC-Web ASGI dispatch, interceptors, metadata, and disconnect cancellation
  - id: grpc-routes
    resource: repo:src/py/vertebra/framework/routing/grpc.py::_CloseWatch
    title: Native gRPC unary and server-streaming route helpers with max_message_bytes and pre-first-yield _CloseWatch
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine.sync_batch
    title: APEX island registry, atomic tracked ETag/watermark offline sync, and DataFusion federation
  - id: apex-gateway
    resource: repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_plsql_process
    title: APEX policy evaluator, complete/dry-run page bindings, PL/SQL process runner, and ORDS REST runner
  - id: apex-openapi
    resource: repo:src/py/vertebra/extensions/apex/openapi.py::DualityViewMCPHandler.put_document
    title: Duality View handler, ORDS MCP synthesizer, shallow local $ref OpenAPI loader, and W3C trace propagation
  - id: apex-session
    resource: repo:src/py/vertebra/extensions/apex/session.py::OracleSessionManager.build_detach_plsql
    title: APEX handoff auth (iss/aud/nbf) and shielded Oracle session attach/detach cleanup
  - id: broker-config
    resource: repo:src/py/vertebra/extensions/broker/_config.py::BrokerConfig
    title: BrokerConfig positive-bound validation, partition/segment bounds, and missing transport options
  - id: broker-errors
    resource: repo:src/py/vertebra/extensions/broker/errors.py::BrokerAttachError
    title: Broker exception hierarchy
  - id: broker-dbrpc
    resource: repo:src/py/vertebra/extensions/broker/dbrpc.py::decode_dbrpc_request
    title: DBRPC v2 header layout (<HBQIQ), ops 1..=11, named params, and PEP 249 error/sqlstate decoding
  - id: broker-engines
    resource: repo:src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery.ENGINE_MODULES
    title: Native broker engine discovery module list (8 capsules)
  - id: broker-lease
    resource: repo:src/py/vertebra/extensions/broker/_lease.py::SyncConnectionLease
    title: Connection lease lifecycle, renew() fencing, and quarantine behavior
  - id: broker-stream
    resource: repo:src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream._claim_response
    title: Broker stream has_more pagination, cancel handling, and DBRPCOp.CLOSE
  - id: broker-host
    resource: repo:src/py/vertebra/extensions/broker/host.py::BrokerHost._recover_single_lease
    title: BrokerHost single-thread executor, UDS attach, and g+1 lease recovery with unconditional disposal
  - id: broker-plugin
    resource: repo:src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin.on_app_init
    title: BrokerPlugin state keys, partition-scoped metrics, and shutdown hook
  - id: broker-transport
    resource: repo:src/py/vertebra/extensions/broker/transport.py::SyncBrokerTransport.close
    title: Broker transport dialect tags, selective StatementCache invalidation, savepoints, and partition wake handling
---

# Codegen, gRPC, APEX, and Broker Limitations

<!-- truth: start -->
- This chapter records verified capabilities and residual limits across Python modules in `src/py/vertebra/build/codegen/`, `src/py/vertebra/extensions/grpc/`, `src/py/vertebra/extensions/apex/`, and `src/py/vertebra/extensions/broker/`, plus `utils/grpc.py`, `framework/routing/grpc.py`, and `framework/frontend/dev.py`. Rust (`src/rs/**`), TypeScript (`src/ts/**`), and test suites are audited in sibling chapters.
- `build/codegen` loads full `CodegenConfig` output flags, route filters, OpenAPI/Protobuf metadata, and CSRF names from `BuildConfig` across initial builds and watch reloads (watching `.py`, `.pyi`, and `pyproject.toml`), collects Django (`URLResolver`) alongside Vertebra, Litestar, FastAPI/Starlette, and Flask with cross-framework DI exclusion and component disambiguation, emits Manifest `version: 2`, strict-compiling Zod 4 and Valibot 1 validators (with defaults, constraints, decimal regex, recursive `lazy()` refs, and `_emit_input_type_ref`), AsyncAPI `components.schemas` with explicit channel directions, multi-route Inertia pages, signature-versioned `@procedure` contracts with explicit MCP/gRPC binding on `CodegenPlugin`, and `protoc`-verified Protobuf (`imports`, `reserved`, `map`, `oneof`, `0`-first `IntEnum`, client/server streams) [^codegen-plugin] [^codegen-metadata] [^codegen-manifest] [^codegen-zod] [^codegen-valibot] [^codegen-asyncapi] [^codegen-inertia] [^codegen-procedures] [^codegen-protobuf] [^codegen-watch].
- Residual `build/codegen` limits: `TypeExtractor` maps `NamedTuple`, `NewType`, `Final`, `ClassVar`, `Self`, and Pydantic models to `UnknownType`; `json_schema_to_type_node` rejects external `$ref` and conditional keywords (`if`/`then`/`else`/`not`/`dependent*`); `OpenAPIGenerator` defaults responses to `"200"` `"application/json"` unless overridden via `handler.__openapi__["responses"]`; validators map non-`Set`/non-`Record` generics, `RawType`, `StreamType`, and `UnknownType` to `unknown()`; `ProcedureRegistry` remains a global singleton without namespaces; `ProtobufParser` skips `syntax`/`edition`/`option`/`extensions`, and `ProtobufGenerator.generate` from `RouteMetadata` emits sequential tags and `NotImplementedError` Python stubs [^codegen-extractor] [^codegen-json-schema] [^codegen-openapi] [^codegen-emitter] [^codegen-procedures] [^codegen-protobuf].
- `extensions/grpc` provides bounded incremental `LpmDecoder` (`4 MiB` default, `None` unbounded, 64 KiB chunked gzip cap), unified native gRPC and gRPC-Web (`application/grpc-web`, `application/grpc-web-text`, `+proto`/`+msgpack`/`+json` for `msgspec.Struct` and lazy `google.protobuf.json_format`), streaming `WebTextDecoder` quartets, single uncompressed `0x80` CRLF trailer frames, repeated/`-bin`/initial/trailing `GrpcContext` metadata, frozen-order async `GrpcInterceptor` chains inside deadlines, `mount_prefix`/`root_path` handling, optional `GrpcHealthService` (`health=True`) and `GrpcReflectionService` (`reflection=True`, including recursive structs), ASGI disconnect cancellation with lazy input-stream pulling (safe for server-speaks-first bidi), and native `grpc_unary_route`/`grpc_stream_route` with `max_message_bytes: int | None`, redacted `INTERNAL`, and pre-first-yield `_CloseWatch` [^grpc-framing] [^grpc-status] [^grpc-web-wire] [^grpc-discovery] [^grpc-plugin] [^grpc-registry] [^grpc-routes].
- Residual `extensions/grpc` limits: ASGI dispatch omits the Trailers-Only single-frame optimization; gRPC-Web rejects client and bidi streaming with `UNIMPLEMENTED`; auth supports Bearer JWT via `JWKSVerifier` only (running before method lookup); compression supports `identity` and `gzip` only; `GrpcPlugin` omits TLS/ALPN and keepalive options; `GrpcReflectionService` maps non-scalar/struct fields to `TYPE_BYTES` and deduplicates synthetic structs by `__name__`; and native `grpc_unary_route`/`grpc_stream_route` remain unary and server-streaming `POST` `application/grpc+proto` only [^grpc-registry] [^grpc-plugin] [^grpc-discovery] [^grpc-routes].
- `extensions/apex` enforces complete `(policy, pool, context)` bindings unless `dry_run=True`, finite nonnegative `max_mutation_amount` (including `0.0`), `confirmation_token`, A2A skill registration for PL/SQL and ORDS tools, atomic ETag/watermark staging in `ApexOfflineSyncEngine.sync_batch`, `iss`/`aud`/`nbf` validation in `ApexHandoffClaims`, shielded pooled Oracle session cleanup (`module`, `action`, `client_identifier`, `ecid`, `CLIENT_INFO`), per-segment ORDS path encoding, query params on `POST`/`PUT`/`PATCH`, shallow local `$ref` avoiding cyclic responses, W3C trace context propagation, and owned-only `aclose()` [^apex-bridge] [^apex-gateway] [^apex-openapi] [^apex-session].
- Residual `extensions/apex` limits: offline sync stays per-process memory (`max_tracked_entries=10_000`) and PL/SQL, session attach/detach, and ORDS flows remain verified against local doubles (`FakeOraclePool`/`WireServer`/`StubRequester`) rather than live Oracle APEX/ORDS instances; `ApexSessionAuth` remains HMAC-SHA256 hex only with zero clock skew leeway; `DualityViewMCPHandler` remains `GET`/`PUT` only; `ORDSMCPSynthesizer` sends no auth or custom headers; `ApexFederatedQuery` executes only Arrow and local Parquet in DataFusion [^apex-bridge] [^apex-gateway] [^apex-openapi] [^apex-session].
- `extensions/broker` enforces DBRPC v2 (`DBRPC_VERSION = 2`, 23-byte `<HBQIQ` header, ops `1..=11` including savepoints, mutually exclusive `params`/`named_params`, canonical PEP 249 `error_class` + `sqlstate`, explicit `has_more` paging for Postgres row pages and SQLite Arrow pages), lease `renew()` fencing, `g+1` crash recovery with unconditional disposal, partition-scoped `BrokerPlugin` metrics, selective `StatementCache.invalidate`, and positive-bound `BrokerConfig` validation across all 8 `ENGINE_MODULES` capsules (`_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_db2`, `_sybase`) [^broker-config] [^broker-dbrpc] [^broker-engines] [^broker-lease] [^broker-stream] [^broker-host] [^broker-plugin] [^broker-transport].
- Residual `extensions/broker` limits: `DBRPCOp` omits `PREPARE`/`PING`/`RESET_SESSION`/`SET_AUTOCOMMIT`, isolation level, read-only flag, timeout, trace context, vendor error code, and column types; `_DIALECT_TAGS` still lists `bigquery`/`spanner`/`spangres` (`7..9`) for statement caching while neither list includes `databricks`, `mongodb`, `redis`, or `valkey`; `BrokerConfig` omits TLS, secret rotation, backoff, and idle eviction; `BrokerHost` attaches over POSIX UDS only; unrouted transactions (`dialect_tag=0, engine_pool_id=None`) skip DBRPC; and SHM channels remain poll-only [^broker-config] [^broker-dbrpc] [^broker-engines] [^broker-host] [^broker-transport].
<!-- truth: end -->

This chapter separates verified residual boundaries and open gaps from intentional design choices and external runtime, protocol, or vendor constraints across four Python packages. It complements [gRPC Services & Wire Framing](grpc.md) and [Oracle APEX, ORDS & 26ai Duality View Integration](oracle-apex.md).

## Residual Boundaries and Open Gaps

### `build/codegen`

- **AsyncAPI (`asyncapi.py`)** [^codegen-asyncapi]:
  - `AsyncAPIGenerator.generate` emits `components.schemas` via `OpenAPIGenerator`, indexes channels and operations by `(address, method, protocol, action)` (raising on incompatible duplicates), detects `StreamType`, `AsyncIterator`, `AsyncIterable`, and `AsyncGenerator` SSE returns, preserves non-`GET` HTTP method bindings, omits absent WebSocket directions (emitting `default` only when both schemas are absent), and `render_channels_ts` hoists named and recursive `$ref` declarations, resolves RFC 6901 local pointers and `allOf`, matches `{*name}`, `{name:type}`, `<type:name>`, `:name`, and `*name` catch-alls in `CHANNEL_PARAM_PATTERN`, and renders client-perspective `receive`/`send` (`never` when absent).
  - Residual limits: external `$ref` is rejected (`ValueError`); `not`, validation constraints, and string formats other than `binary` (`Uint8Array`) are ignored in TypeScript channel rendering; `_format_server_ws_url` maps only `wss` and `https` to `wss://` and maps other schemes to `ws://`.
- **Inertia (`inertia.py`)** [^codegen-inertia]:
  - `extract_inertia_pages` and `_extract_pages_from_routes` retain every `(component, method, path)` triple (rendering union types in `PagePropsMap` and a `routes` list in `inertia-pages.json`) and hoist recursive named TypeScript declarations (`named_types`).
  - Residual limits: `_type_node_to_props_type` erases `InertiaResponse` returns to `Record<string, unknown|any>` and wraps non-object, non-`Record`, non-null returns in `{ readonly content: <type> }`; `_extract_shared_props_from_app` types `extra_session_page_props` as optional `fallback_type`; `_infer_value_ts_type` infers empty lists as `unknown[]`, empty dicts as `Record<string, unknown>`, and `int`/`float` as `number`; `_discover_app_inertia_candidates` skips `HEAD`, `OPTIONS`, `WEBSOCKET`, and `WS` and requires `opt['component']` or `opt['page']`.
- **OpenAPI and shared schema emitter (`openapi.py`, `_emitter.py`)** [^codegen-openapi] [^codegen-emitter]:
  - `OpenAPIGenerator.generate` emits OpenAPI `3.1.0` with JSON Schema 2020-12 bounds, optional document extras (`servers`, `security`, `tags`, `webhooks`, `components.securitySchemes`), handler `__openapi__` overrides (`description`, `deprecated`, `tags`, `security`, `responses`), `requestBody.required` driven by `res.required`, brace/angle/colon path parameter normalization, `Set` (`uniqueItems: true`), `StreamType` arrays, `additionalProperties: false` for closed objects, struct defaults, decimal regex `pattern` alongside `format: "decimal"`, component disambiguation via `_collect_route_objects`, and `ValueError` on duplicate `(path, method)` or `operationId`.
  - Residual limits: `_build_operation` defaults responses to status `"200"` with `"application/json"` unless overridden via `handler.__openapi__["responses"]`; `_type_to_schema` emits `{}` for non-`Set`, non-`Record` generics, `RawType`, and `UnknownType`.
- **Procedures (`procedures.py`, `plugin.py`)** [^codegen-procedures] [^codegen-plugin]:
  - `ProcedureRegistry.get_version` hashes sorted canonical JSON of full procedure contracts (parameter names, aliases, locations, media types, constraints, defaults, optionality, canonical recursive IR, `is_async`, `stream_kind`, `mcp_*`, `grpc_enabled`). `ProcedureClientGenerator.generate_typescript_client` emits both `ProcedureRpcClient` and `createProcedureClient(call)` with quoted non-identifier parameter names and `AsyncIterable<T>` stream support. `CodegenPlugin` binds supplied procedures explicitly into caller-provided `mcp_registry` and `grpc_registry` instances without global auto-activation.
  - Residual limits: `ProcedureRegistry` remains a global singleton without namespaces or scoped registries, and `ProcedureClientGenerator` emits declared interfaces alphabetically rather than in `_dependency_order()`.
- **Protobuf (`protobuf.py`)** [^codegen-protobuf]:
  - `ProtobufParser.parse` and `ProtobufGenerator` support balanced nested blocks, `imports` resolution (including built-in `google/protobuf/empty.proto`, with cycle and missing-file detection), `reserved` tag and name statements, `map<K, V>` with valid proto3 key types, `oneof` blocks (enforced at runtime via `_OneofValidatedStruct`), `enum` with `enum_numbers`, client and server streaming across IR, generation, and stubs, two-pass forward/cyclic runtime ref resolution, and `ValueError` on unknown or unrepresentable types and duplicate RPC names.
  - Residual limits: `ProtobufParser.parse` skips `syntax`, `edition`, `option`, and `extensions` statements and defaults missing `package` to `"vertebra.v1"`; `ProtobufGenerator.generate` from `RouteMetadata` emits `enums={}` (direct `ProtoSpec` and `ProtobufSchemaGenerator` emit enums) and assigns sequential field tags by iteration order without tag preservation; `load_runtime_types` and `generate_python_stubs` place `optional`, `repeated`, and `map` fields after required fields; `generate_python_stubs` emits `NotImplementedError` `subscription` and `mutation` stubs.
- **Zod 4, Valibot 1, and validator emitter (`zod.py`, `valibot.py`, `_emitter.py`)** [^codegen-zod] [^codegen-valibot] [^codegen-emitter]:
  - `ZodGenerator` (Zod 4: `z.int()`, `z.uuid()`, `z.iso.*`, `z.lazy()`, `z.strictObject`, `z.enum`, `z.input<typeof ...>`) and `ValibotGenerator` (Valibot 1: `v.pipe`, `v.lazy`, `v.strictObject`, `v.picklist`, `v.InferInput<typeof ...>`) emit decimal regex checks, validated defaults (thunked for lists and dicts), `minItems`/`maxItems`/`uniqueItems` (`__vtbUniqueItems`), `additionalProperties: false`, cyclic/recursive structural aliases with `_emit_input_type_ref`, `visible_parameters` with path parameter names, and WebSocket `Receive`/`Send` exports.
  - Residual limits: `_node_to_expr` forces `Record` key types to `string` and maps non-`Set`, non-`Record` generics, `RawType`, `StreamType`, and `UnknownType` to `unknown()`; `emit_schema` registers only `ObjectType` `$defs` entries in `_declared`.
- **TypeScript routes (`typescript.py`)** [^codegen-ts]:
  - `TypeScriptGenerator` uses `visible_parameters` (honoring `include_in_schema`, `external_name`, and optional default flags) for HTTP and WebSocket blocks, disambiguates colliding components, and raises `_RouteConflictError` on conflicting route IDs or channel keys (collapsing only identical trailing-slash aliases). `_ROUTES_RUNTIME_PREAMBLE` detects catch-alls for `{*name}`, `:path}`, and `<path:name>`, accepts an optional `method` filter in `toRoute(url, method?)` and `isRoute`, and serializes array query values in `appendQuery`.
  - Residual limits: `_type_ref` strips `AnnotatedType` and ignores `PrimitiveType.format`; `generate` declares `routes: Record<string, { readonly method: string; readonly path: string }>` in `types.d.ts`.
- **Watch and HMR (`watch.py`, `framework/frontend/dev.py`)** [^codegen-watch] [^frontend-dev-hmr]:
  - `CodegenWatcher` watches `.py`, `.pyi`, and `pyproject.toml`, and `HmrEventRouter.route_event` processes `config`, `python`, and `frontend` updates in order without dropping co-batched events, logs warnings when `_loop` is `None` or closed, and closes stale client sockets.
  - Residual limits: `CodegenWatcher` excludes `package.json`, `tsconfig.json`, and frontend files and uses hardcoded `_IGNORED_PATH_PARTS` without `.gitignore` parsing; `HmrNotifier` uses synchronous `urllib.request.urlopen` against `/__vertebra/hmr/signal` with a `1s` timeout, no auth or TLS options, and DEBUG-level failure logging.
- **Supporting codegen modules (`_extractor.py`, `_json_schema.py`, `metadata.py`, `_manifest.py`, `plugin.py`)**:
  - `TypeExtractor.from_hint` supports `frozenset`, `Mapping`/`MutableMapping`, `Sequence`/`MutableSequence`, `TypedDict` (`Required`/`NotRequired`/`ReadOnly`/`__closed__`), `TypeVar` bounds/constraints, `msgspec.Struct` `encode_name`/`forbid_unknown_fields`/literal defaults, `dataclass` defaults, and `ParameterKwarg`/`BodyKwarg`/`Dependency` defaults; residual limits: `NamedTuple`, `NewType`, `Final`, `ClassVar`, `Self`, and Pydantic models map to `UnknownType()`, `enum.Enum` extracts `.value`, and `extract` falls back to raw `__annotations__` on resolution errors [^codegen-extractor].
  - `json_schema_to_type_node` supports local `$ref` (RFC 6901 unescaping and cyclic `NamedTypeRef`), `allOf` object merging, `minItems`/`maxItems`/`uniqueItems`, `default`, and `additionalProperties: false` (`closed=True`), rejecting unsupported conditional keywords (`if`/`then`/`else`/`not`/`dependentSchemas`/`dependentRequired`) and external `$ref` with `ValueError`; residual limits: formats outside `{binary, uuid, date-time, date, time, duration, decimal}` are ignored [^codegen-json-schema].
  - `RouteCollector.collect` covers Vertebra, Litestar, FastAPI/Starlette, Flask, and Django (`URLResolver`), excludes DI/framework seeds across frameworks, enforces alias/path/name conflict checks, and normalizes colliding component names; residual limit: `_INTERNAL_WS_HANDLER_NAMES` remain skipped [^codegen-metadata].
  - `ManifestGenerator.generate` emits `version: 2`, filters `include_in_schema`, emits `parameters` (`location`, `name`, `required`), `component`, `channelKey`, `receiveSchema`, `sendSchema`, and `websocketRoutes`, and rejects duplicate operation or channel keys [^codegen-manifest].
  - `CodegenConfig.load` delegates to `BuildConfig.load` and `CodegenConfig.from_build`, loading all output flags, targets, route filters, OpenAPI/Protobuf metadata, and CSRF names with validation across initial build and watch reload [^codegen-plugin].

### `extensions/grpc`

- **Framing, web wire, and status (`utils/grpc.py`, `framing.py`, `status.py`)** [^grpc-framing] [^grpc-web-wire] [^grpc-status]:
  - `decode_lpm_frames` defaults `max_message_bytes` to `4 MiB` (`None` unbounded) and delegates to incremental `LpmDecoder` (`push`/`pop_frame`/`feed`/`finish`, enforcing pre- and post-decompression caps via 64 KiB chunked gzip inflation `_decompress_gzip_frame`). `WebTextDecoder` streams 4-byte Base64 quartets (rejecting incomplete trailing quartets on `finish()`), and `web_trailers` emits one uncompressed `0x80` CRLF trailer frame. `GrpcContext` stores `metadata_items` and exposes `get_all(name)` (preserving repeated keys and decoded `-bin` binary values) plus validated `add_initial_metadata` and `add_trailing_metadata`.
  - Residual limits: `GrpcMethodSpec` carries no auth, timeout, compression, or retry fields, and compression supports `identity` and `gzip` only.
- **Plugin and discovery (`registry.py`, `discovery.py`)** [^grpc-plugin] [^grpc-discovery]:
  - `GrpcPlugin.__init__` accepts `compression`, `interceptors`, `health=True` (`GrpcHealthService` `Check`/`Watch` with `NOT_SERVING` shutdown), and `reflection=True` (`GrpcReflectionService` `ServerReflectionInfo` with recursive `msgspec.Struct` synthetic descriptors).
  - Residual limits: `GrpcPlugin.__init__` exposes no TLS/ALPN or keepalive options; `GrpcHealthService` requires optional `grpcio-health-checking`; `GrpcReflectionService` requires optional `grpcio-reflection` and `protobuf`, maps non-scalar/struct field types to `TYPE_BYTES`, and deduplicates synthetic structs by unqualified `__name__`.
- **Schema generator (`proto.py`)** [^grpc-proto]:
  - `ProtobufSchemaGenerator` delegates to `ProtoSpec` and `ProtobufGenerator.generate_spec`, supporting `0`-first `IntEnum`, `oneof` unions, `google.protobuf.Empty` and `google.protobuf.Timestamp` imports, `Annotated[..., {'proto_tag': int}]` stable tags, `sort_fields`, qualified collision-free naming, `Decimal`/`UUID` as `string`, full dependency closure in `render_struct_message`, and `ValueError` on unrepresentable types (`Any`, non-`IntEnum`, illegal map keys, repeated/map in `oneof`).
  - Residual limits: skips `option` statements and raises `ValueError` on `TupleType`.
- **ASGI registry (`registry.py`)** [^grpc-registry]:
  - `GrpcServiceRegistry.handle_asgi` dispatches native gRPC and gRPC-Web (`application/grpc-web`, `application/grpc-web-text`, `+proto`/`+msgpack`/`+json` for `msgspec.Struct` and lazy `google.protobuf.json_format`), executes frozen-order async `GrpcInterceptor` chains inside `asyncio.timeout_at` deadlines, resolves `mount_prefix`/`root_path`, cancels handlers on ASGI `http.disconnect` while keeping lazy input-stream pulling safe for server-speaks-first bidi streams, sends custom initial/trailing metadata via `_CallResponder`, and redacts unexpected exceptions to `GrpcStatus.INTERNAL`.
  - Residual limits: pre-dispatch rejections still send HTTP `200` `http.response.start` followed by `http.response.trailers` (no Trailers-Only single-frame optimization on ASGI); gRPC-Web rejects client-streaming and bidi-streaming RPCs with `UNIMPLEMENTED`; auth supports Bearer JWT via `JWKSVerifier` only (running before unknown-method lookup); compression supports `identity` and `gzip` only. In addition, `_execute_with_lifecycle` returns early on `CancelledError` when `responder.disconnected` is `True` only if no new cancellation arrived on the outer task (`task is None` or `task.cancelling() <= outer_cancelling_before`). It re-raises `CancelledError` when `task.cancelling() > outer_cancelling_before`, even if `responder.disconnected` is `True`.
- **Native route helpers (`framework/routing/grpc.py`, `routes.py`)** [^grpc-routes]:
  - `grpc_unary_route` and `grpc_stream_route` enforce `max_message_bytes: int | None` (default `4 MiB`), redact unexpected exceptions to `GrpcStatus.INTERNAL`, enforce `grpc-timeout` and `grpc-encoding` via `LpmDecoder`, and arm `_CloseWatch` before `_pump` (pre-first-yield disconnect cancellation, configurable `close_poll_seconds=1.0`).
  - Residual limits: only unary and server-streaming `POST` `application/grpc+proto` helpers exist (no client/bidi streaming, no msgpack/json, no outbound compression, auth, or custom metadata).

### `extensions/apex`

- **Islands, offline sync, and federation (`bridge.py`)** [^apex-bridge]:
  - `ApexOfflineSyncEngine.sync_batch` validates non-blank ETags and keys, rejects unregistered `supplied_etag` values and unregistered non-`set_item` mutations, and stages `_item_watermarks`, `_etags`, and live updates atomically until PL/SQL persistence succeeds.
  - Residual limits: state stays in per-process memory (`max_tracked_entries=10_000`) and PL/SQL execution is verified only against `FakeOraclePool` doubles rather than a live Oracle APEX instance; ETag CAS in `sync_batch` compares `self._etags.get(res_key) == observed_etags.get(res_key)`, so it cannot distinguish `v1 -> v2 -> v1` ABA and skips writing if `res_key` was evicted during `await`; `ApexIslandRegistry.render_island_html` overwrites duplicate `region_static_id` entries and embeds `session_id` and `app_user` into HTML `data-props`; `ApexFederatedQuery` registers only `"arrow"` and local `"parquet"` in DataFusion (`vortex`, `postgres`, `oracle`, and remote parquet remain in `_logical_sources`, causing `build_federated_plan` to return empty plan strings whenever any logical source exists).
- **Gateway (`gateway.py`)** [^apex-gateway]:
  - `ApexGateway` requires complete `(policy, pool, context)` bindings matching `app_id`/`page_id` on `register_page_tool` unless `dry_run=True` (rejecting mixing `dry_run=True` with bindings), includes optional `confirmation_token` in `ApexPageToolSpec.to_tool_spec` when `is_mutating=True`, validates finite nonnegative amounts and enforces `amount > policy.max_mutation_amount` including `0.0`, preserves `requires_confirmation` in `register_skill`, registers A2A skills from `register_plsql_tool` and `register_ords_tool`, and closes only internally owned `_owned_http_client` instances in `aclose()`.
  - Residual limits: `_PLSQL_PROC_RE` allows only 2–3 dot-separated segments of 1–64 chars (no standalone procedures, DB links, or 128-byte Oracle identifiers) and `_BIND_NAME_RE` caps bind names at 64 chars; `execute_plsql_process` truncates `action` to 64 chars and discards OUT parameters, cursors, and commit control; `ApexPageToolSpec` types every item as required `"string"`; `build_agent_card` emits one interface with no security or auth metadata; ORDS REST calls are verified against local `StubRequester`/`WireServer` doubles rather than a live Oracle ORDS endpoint.
- **Duality Views and ORDS OpenAPI (`openapi.py`)** [^apex-openapi]:
  - `ApexOpenAPIGenerator` owns a lazy `_default_transport` with `aclose()` shared across `to_mcp_tools()` and `to_mcp_resources()`, and `_DefaultAsyncHttpORDSTransport` closes only owned clients; `DualityViewMCPHandler` percent-encodes `view_name` and `id` segments, enforces non-blank non-wildcard `etag` when `etag_checked=True`, and injects W3C trace context; `ORDSMCPSynthesizer.build_tools` supports `{param}` and `:param` templates with per-segment encoding, query parameters on `POST`/`PUT`/`PATCH`, empty `{}` bodies on body methods, `requires_confirmation` on mutating endpoints and duality views, and W3C trace context on both endpoint and `_dv_fn` tools; `load_ords_openapi` resolves shallow local `$ref` on path items and operations (avoiding cyclic responses) and deep local `$ref` + `allOf` merging on parameters and `requestBody`.
  - Residual limits: `DualityViewMCPHandler` implements `GET` and `PUT` only (no `POST`, `PATCH`, `DELETE`, or list/query) and raises `RuntimeError` on HTTP status `>= 400`; `ORDSMCPSynthesizer` sends no auth or custom headers; `build_resources` returns static metadata only; `load_ords_openapi` ignores `oneOf`/`anyOf`, responses, security, servers, and pagination links; ORDS paths remain verified only against local doubles.
- **Sessions and handoff auth (`session.py`)** [^apex-session]:
  - `ApexHandoffClaims` and `ApexSessionAuth` validate non-empty secret, header, issuer, and audience values and enforce `iss`, `aud`, and `nbf`. `OracleSessionManager.build_detach_plsql` and `acquire_scoped` clear `CLIENT_INFO` (`DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL)`), reset `module`, `action`, `client_identifier`, `ecid`, `econtext_id`, and `client_info`, shield cleanup from cancellation, evict or close dirty/failed connections, and surface cleanup errors.
  - Residual limits: `ApexSessionAuth.verify_handoff_token` accepts HMAC-SHA256 hex signatures only (no asymmetric keys, JWKS, or `kid`) and enforces `exp`/`nbf` with zero clock skew leeway; `acquire_scoped` attach/detach PL/SQL execution is verified against `FakeOraclePool` doubles rather than a live Oracle database.

### `extensions/broker`

- **Config, DBRPC v2 framing, and errors (`_config.py`, `dbrpc.py`, `errors.py`)** [^broker-config] [^broker-dbrpc] [^broker-errors]:
  - `BrokerConfig` enforces positive bounds on `pool_size`, `lease_ttl_ms`, `acquire_timeout_ms`, and `statement_cache_capacity`, non-negative `max_overflow`, and `1..4096` on `max_partitions` and `max_tracked_segments` (rejecting `bool`). DBRPC v2 (`DBRPC_VERSION = 2`, 23-byte `<HBQIQ` header, `DBRPCOp` `1..=11` including `RELEASE_SAVEPOINT` and `ROLLBACK_TO_SAVEPOINT`) carries mutually exclusive `params`/`named_params` and decodes 12-element responses (`has_more`, `sqlstate`, `error_class`, `error_message`) into typed PEP 249 `DatabaseError` subclasses via `checked_response`.
  - Residual limits: `BrokerConfig` omits TLS, secret rotation, backoff, and idle-eviction options; `DBRPCOp` omits `PREPARE`, `PING`, `RESET_SESSION`, and `SET_AUTOCOMMIT`; `DBRPCRequest` omits isolation level, read-only flag, timeout, and trace context; `DBRPCResponse` omits vendor error code and column types.
- **Engine discovery and dialect tags (`engines.py` vs `transport.py`)** [^broker-engines] [^broker-transport]:
  - `_SUPPORTED_BROKER_DIALECT_TAGS = frozenset({1, 2, 3, 4, 5, 6, 15, 16})` aligns with the 8 `BrokerEngineDiscovery.ENGINE_MODULES` capsules (`_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_db2`, `_sybase`), rejecting unsupported tags with `NotSupportedError`.
  - Residual limits: `_BaseBrokerTransport._DIALECT_TAGS` still lists `bigquery` (`7`), `spanner` (`8`), and `spangres` (`9`) for statement caching; neither list includes `databricks`, `mongodb`, `redis`, or `valkey`.
- **Leases, streams, host, plugin, and transport (`_lease.py`, `_stream.py`, `host.py`, `plugin.py`, `transport.py`)** [^broker-lease] [^broker-stream] [^broker-host] [^broker-plugin] [^broker-transport]:
  - `SyncConnectionLease.renew()` and `AsyncConnectionLease.renew()` extend leases with generation fencing; `_BaseBrokerStream._claim_response` relies solely on `resp.has_more` (unblocking multi-batch Postgres row paging and SQLite Arrow paging), preserves `named_params`, validates premature EOF (`DataError`), checks `CANCEL`/`CLOSE` responses via `checked_response`, and raises `first_error` in `_cancel_impl`; `BrokerHost` rejects non-owner `transport=None`, raises `BrokerAttachError` on `5.0s` startup timeout, matches `(slot, gen)` or `(slot, gen - 1)` during `g+1` recovery while pruning stale keys and invoking `dispose_fn` unconditionally, and surfaces disposal/rollback errors; `BrokerPlugin._project_metrics` returns partition-scoped counters without leaking global-only counts; `LeaseBroker.from_env()` applies only when `role == "worker"` or `config is None`; `_release_impl` raises `ValueError` on malformed `lease_id`; `invalidate_statements(dialect=..., raw_sql=...)` provides selective invalidation via `StatementCache.invalidate`; `AsyncBrokerTransport.begin_transaction` matches sync pinned-session rebind, both transports expose savepoint helpers and reject half-specified transaction routes; `_on_slot_freed` wakes only the freed partition or unpartitioned (`None`) waiters.
  - Residual limits: `SyncBrokerLeaseSource` and `AsyncBrokerLeaseSource` protocols declare only `acquire` and `quarantine`; `str` chunks in `chunk_source` wrap as `arrow_shm` with `status=0` and `has_more=False`; `BrokerHost` attaches over POSIX UDS only (no TCP/TLS); unrouted transactions (`dialect_tag=0, engine_pool_id=None`) skip DBRPC and no isolation-level or read-only helpers exist; SHM channels remain poll-only without subscribe callbacks, wildcards, persistence, acks, or backpressure. `BrokerMetrics.statement_cache_hits` counts SHM hits only, while `statement_cache_l1_hits` counts transport-local L1 hits. `BrokerPlugin` zpages exposes `statement_cache_l1_hits` and a combined `statement_cache_hit_ratio`, while `snapshot_metrics` (`DbPoolMetricSample`) keeps `statement_cache_hits` as SHM-only. `BrokerConfig.__post_init__` requires `statement_cache_capacity` of at least 1 because named segments clamp 0 up to 4 in `lease/mod.rs`. `BrokerHost` formats stack frames as plain text with `_format_traceback` (`traceback.format_tb`) and omits `exc_info`, so log handlers do not receive live traceback frames or local variables.

## Intentional Design Choices

- **`build/codegen`**:
  - `AsyncAPIGenerator.generate` targets AsyncAPI `3.0.0` with HTTP/WebSocket protocol bindings [^codegen-asyncapi].
  - `render_page_props_ts` always emits `readonly errors: Record<string, string>`, optional `csrf_token?: string`, and `readonly [key: string]: unknown`; `render_inertia_dts` augments `@inertiajs/core` with `sharedPageProps` and `flashDataType` [^codegen-inertia].
  - `OpenAPIGenerator.generate` excludes WebSocket routes (covered by AsyncAPI), and `generate_json` emits compact unindented JSON via `encode_json` [^codegen-openapi].
  - `procedure` registers into a global singleton `ProcedureRegistry` and raises `ValueError` on duplicate names; MCP and gRPC activation require explicit app registration via `CodegenPlugin` rather than global auto-activation [^codegen-procedures] [^codegen-plugin].
  - `format_typescript` trims trailing whitespace and appends a final newline rather than bundling a full formatter; `interpolatePath` rejects empty, `.`, `..`, `/`, `\`, and `\0` segments to block path traversal [^codegen-ts].
  - `CodegenWatcher` enforces floors of `20 ms` native debounce and `25 ms` poll timeout, and joins on stop for `max(poll_interval * 2, 0.2)` [^codegen-watch].
- **`extensions/grpc`**:
  - `GrpcError` substitutes `status.name` when `details` is empty [^grpc-status].
  - `GrpcPlugin.__init__` raises `ValueError` when a caller-supplied `registry` is combined with `jwks`, `auth_required`, non-default `max_message_bytes`, `compression=False`, or non-empty `interceptors` to prevent conflicting ownership settings [^grpc-plugin].
  - `GrpcServiceRegistry` supports `application/grpc`, `application/grpc-web`, `application/grpc-web-text`, and `+proto`/`+msgpack`/`+json` subtypes, defaults `max_message_bytes` to `4 MiB` (`None` for unbounded), and rejects request frame counts other than `1` on unary and server-streaming calls with `INVALID_ARGUMENT` [^grpc-registry] [^grpc-web-wire].
  - `@grpc_method` requires 1 to 2 parameters (excluding `self`), explicit annotations, default `package="vertebra"`, and `msgspec.Struct` or `SerializeToString`/`FromString` types at decoration time [^grpc-registry].
- **`extensions/apex`**:
  - `ApexPolicyEvaluator` denies all targets when `allowed_targets` is empty (deny-by-default) and defaults `confirmation_threshold` to `10000.0` [^apex-gateway].
  - `execute_ords_rest` uses `AsyncHttpClient(follow_redirects=False)` against `ords_base_url` when no `ords_transport` is injected, raising `UnsupportedBackendError` only for relative `service_alias` values without `ords_base_url` or an injected transport [^apex-gateway].
- **`extensions/broker`**:
  - `BrokerConfig` defaults to `pool_size=20`, `max_overflow=10`, `lease_ttl_ms=30_000`, `acquire_timeout_ms=5_000`, `statement_cache_capacity=512`, `role="owner"`, `state_key="db_broker"`, `metrics_state_key="db_broker_metrics"`, `max_partitions=64`, and `max_tracked_segments=None` [^broker-config].
  - `DBRPC_VERSION = 2` fixes a 23-byte little-endian header (`<HBQIQ`: `u16 version`, `u8 op` `1..=11`, `u64 request_id`, `u32 lease_slot`, `u64 lease_generation`) with no mixed-version v1 fallback [^broker-dbrpc].
  - Quarantined leases raise `LeaseQuarantinedError` on explicit `release()` and are skipped silently on `__exit__` and `__aexit__` [^broker-lease].
  - `_BaseBrokerStream` defaults `chunk_size` to `1024` [^broker-stream].
  - `_HostExecutor` serializes pool open, rollback, and close calls on one daemon thread (`vtb-broker-host`) with `10.0s` default timeouts for `submit`, `stop`, and `on_worker_exit`; UDS attach requires non-empty `secret` and `shm_fd` [^broker-host].
  - `_watch_broker_wakes` uses a `25 ms` `wait_for_wake_async` timeout and 32-bit unsigned modular wake deltas [^broker-transport].

## External Runtime, Protocol, and Vendor Constraints

- **Browser/SSR WebSocket fallback (`build/codegen`)**: `resolveWsUrl` in `typescript.py` and `channels.ts` in `asyncapi.py` fall back to `"ws://localhost"` when no browser origin is available (for example, under SSR) [^codegen-ts] [^codegen-asyncapi].
- **Optional native file watcher (`build/codegen`)**: Native filesystem watching depends on the optional `vertebra.build._native` extension; when missing or when OS watcher setup raises `OSError` or `RuntimeError`, `CodegenWatcher` falls back silently to `st_mtime_ns` polling [^codegen-watch].
- **gRPC specification bounds and optional discovery libraries (`extensions/grpc`)**: `GrpcStatus` covers canonical codes `0..16`, the `4 MiB` default message cap matches standard gRPC defaults, Protobuf JSON encoding requires `google.protobuf.json_format`, `GrpcHealthService` requires `grpcio-health-checking`, and `GrpcReflectionService` requires `grpcio-reflection` and `protobuf` [^grpc-status] [^grpc-framing] [^grpc-discovery].
- **Asyncio task requirement (`extensions/grpc`)**: Close-watch cancellation in `framework/routing/grpc.py` cancels `asyncio.current_task()`, so gRPC handlers must run inside an active task (which native `_RequestTask` provides automatically on server dispatch) [^grpc-routes].
- **Oracle identifier and end-to-end metric limits (`extensions/apex`)**: `_APEX_ITEM_RE` and `_SAFE_IDENT_RE` cap identifiers at 128 characters to match Oracle naming limits, and `OracleSessionManager.acquire_scoped` truncates `module` to `48`, `action` to `64`, `client_identifier` to `64`, and `ecid` to `64` characters to match Oracle session attribute limits [^apex-bridge] [^apex-session].
- **Local DataFusion connector boundary (`extensions/apex`)**: Without external catalog connectors, DataFusion in `ApexFederatedQuery` executes only Arrow inputs and local Parquet files (`file://` or bare paths), leaving `vortex`, `postgres`, `oracle`, and remote Parquet URLs logical-only [^apex-bridge].
- **POSIX UDS and fd-passing transport (`extensions/broker`)**: `BrokerHost` attaches over Unix domain sockets with `shm_fd` file-descriptor passing, limiting attachment to same-host POSIX processes [^broker-host].
- **Sync-to-async native bridge (`extensions/broker`)**: `AsyncBrokerTransport` offloads `reclaim_worker_leases`, `get_pinned_session`, `unpin_session`, `execute_dbrpc`, `publish`, `drain_channel`, `drain_all_channels`, and transaction/savepoint DBRPC calls to `SyncPool.default()` so synchronous native broker and SHM operations do not block the event loop [^broker-transport].
- **Optional compiled engine extensions (`extensions/broker`)**: `BrokerEngineDiscovery.register_installed` loads compiled database extensions via `import_optional`, skipping any engine not installed in the runtime environment [^broker-engines].

## Scope Notes

This audit covers only Python source modules under `src/py/vertebra/build/codegen/`, `src/py/vertebra/extensions/grpc/`, `src/py/vertebra/extensions/apex/`, and `src/py/vertebra/extensions/broker/`, plus the extracted helpers in `utils/grpc.py`, `framework/routing/grpc.py`, and `framework/frontend/dev.py`. Rust implementations (`src/rs/**`, including `LeaseBroker`, `BrokerAttachServer`, `BrokerEngineRegistry`, `GrpcResponseStream`, `grpc_timeout_seconds`, and `SourceWatcher`), TypeScript client consumers (`src/ts/**`), and test suites (`tests/**`) are documented in their respective chapters.

[^codegen-asyncapi]: `src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator.generate`: AsyncAPI 3.0.0 generator, `components.schemas`, explicit directions, and channels runtime template.
[^codegen-inertia]: `src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages`: Multi-route Inertia page extraction, hoisted named types, and shared prop inference.
[^codegen-openapi]: `src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator._apply_constraints`: OpenAPI 3.1.0 generator, metadata extras, and JSON Schema 2020-12 bounds emission.
[^codegen-emitter]: `src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter.generate`: Shared validator emitter, recursive ref hoisting, and dependency ordering.
[^codegen-procedures]: `src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry`: Thread-safe global procedure registry, contract version hashing, and TS runtime client generator.
[^codegen-protobuf]: `src/py/vertebra/build/codegen/protobuf.py::ProtobufParser.parse`: Balanced-brace proto3 parser (`imports`, `reserved`, `map`, `oneof`, streams), IR conversion, and stub generator.
[^codegen-zod]: `src/py/vertebra/build/codegen/zod.py::ZodGenerator._apply_constraints`: Zod 4 schema emitter, decimal regex, defaults, constraints, and lazy recursive refs.
[^codegen-valibot]: `src/py/vertebra/build/codegen/valibot.py::ValibotGenerator._apply_constraints`: Valibot 1 schema emitter, decimal regex, defaults, constraints, and lazy recursive refs.
[^codegen-ts]: `src/py/vertebra/build/codegen/typescript.py::_ROUTES_RUNTIME_PREAMBLE`: TypeScript route generator, visible parameters, conflict checks, and runtime matcher preamble.
[^codegen-watch]: `src/py/vertebra/build/codegen/watch.py::CodegenWatcher`: Codegen file watcher (`.py`, `.pyi`, `pyproject.toml`) and ordered `HmrEventRouter`.
[^frontend-dev-hmr]: `src/py/vertebra/framework/frontend/dev.py::HmrNotifier`: `HmrNotifier` HTTP signal sender.
[^codegen-extractor]: `src/py/vertebra/build/codegen/_extractor.py::TypeExtractor.from_hint`: Python type hint extractor and IR fallback rules.
[^codegen-json-schema]: `src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node`: JSON Schema to IR converter with local `$ref`, `allOf`, and strict keyword checks.
[^codegen-metadata]: `src/py/vertebra/build/codegen/metadata.py::RouteCollector.collect`: Multi-framework route collector (including Django `URLResolver`) and DI parameter exclusion.
[^codegen-manifest]: `src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator.generate`: Codegen Manifest v2 generator.
[^codegen-plugin]: `src/py/vertebra/build/codegen/plugin.py::CodegenConfig.load`: `CodegenConfig` loading from `BuildConfig` and explicit procedure binding.
[^grpc-framing]: `src/py/vertebra/utils/grpc.py::decode_lpm_frames`: Incremental `LpmDecoder`, `4 MiB` default cap, chunked gzip inflation cap, and metadata/timeout codecs.
[^grpc-status]: `src/py/vertebra/extensions/grpc/status.py::GrpcContext`: gRPC status codes, errors, repeated/`-bin`/initial/trailing metadata context, and `GrpcInterceptor`.
[^grpc-web-wire]: `src/py/vertebra/extensions/grpc/framing.py::WebTextDecoder`: gRPC-Web media type parsing, streaming Base64 `WebTextDecoder`, and `0x80` trailer frame encoder.
[^grpc-discovery]: `src/py/vertebra/extensions/grpc/discovery.py::GrpcHealthService`: Optional gRPC Health (v1) and Server Reflection (v1) services with synthetic `Struct` descriptors.
[^grpc-plugin]: `src/py/vertebra/extensions/grpc/registry.py::GrpcPlugin.__init__`: `GrpcPlugin` configuration, compression, interceptors, health/reflection wiring, and mutual-exclusion check.
[^grpc-proto]: `src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator._scalar_or_message_type`: `ProtoSpec`-backed proto3 schema generation with `IntEnum`, `oneof`, imports, and stable tags.
[^grpc-registry]: `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry.handle_asgi`: `GrpcServiceRegistry` unified native gRPC and gRPC-Web ASGI dispatch, interceptors, metadata, and disconnect cancellation.
[^grpc-routes]: `src/py/vertebra/framework/routing/grpc.py::_CloseWatch`: Native gRPC unary and server-streaming route helpers with `max_message_bytes` and pre-first-yield `_CloseWatch`.
[^apex-bridge]: `src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine.sync_batch`: APEX island registry, atomic tracked ETag/watermark offline sync, and DataFusion federation.
[^apex-gateway]: `src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_plsql_process`: APEX policy evaluator, complete/dry-run page bindings, PL/SQL process runner, and ORDS REST runner.
[^apex-openapi]: `src/py/vertebra/extensions/apex/openapi.py::DualityViewMCPHandler.put_document`: Duality View handler, ORDS MCP synthesizer, shallow local `$ref` OpenAPI loader, and W3C trace propagation.
[^apex-session]: `src/py/vertebra/extensions/apex/session.py::OracleSessionManager.build_detach_plsql`: APEX handoff auth (`iss`/`aud`/`nbf`) and shielded Oracle session attach/detach cleanup.
[^broker-config]: `src/py/vertebra/extensions/broker/_config.py::BrokerConfig`: `BrokerConfig` positive-bound validation, partition/segment bounds, and missing transport options.
[^broker-errors]: `src/py/vertebra/extensions/broker/errors.py::BrokerAttachError`: Broker exception hierarchy.
[^broker-dbrpc]: `src/py/vertebra/extensions/broker/dbrpc.py::decode_dbrpc_request`: DBRPC v2 header layout (`<HBQIQ`), ops `1..=11`, named params, and PEP 249 error/`sqlstate` decoding.
[^broker-engines]: `src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery.ENGINE_MODULES`: Native broker engine discovery module list (8 capsules).
[^broker-lease]: `src/py/vertebra/extensions/broker/_lease.py::SyncConnectionLease`: Connection lease lifecycle, `renew()` fencing, and quarantine behavior.
[^broker-stream]: `src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream._claim_response`: Broker stream `has_more` pagination, cancel handling, and `DBRPCOp.CLOSE`.
[^broker-host]: `src/py/vertebra/extensions/broker/host.py::BrokerHost._recover_single_lease`: `BrokerHost` single-thread executor, UDS attach, and `g+1` lease recovery with unconditional disposal.
[^broker-plugin]: `src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin.on_app_init`: `BrokerPlugin` state keys, partition-scoped metrics, and shutdown hook.
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py::SyncBrokerTransport.close`: Broker transport dialect tags, selective `StatementCache` invalidation, savepoints, and partition wake handling.
