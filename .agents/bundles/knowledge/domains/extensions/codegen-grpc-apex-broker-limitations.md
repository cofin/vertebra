---
type: Concept
title: Codegen, gRPC, APEX, and Broker Limitations
description: Verified bugs, missing protocol options, intentional design choices, and external runtime constraints across vertebra.build.codegen, vertebra.extensions.grpc, vertebra.extensions.apex, and vertebra.extensions.broker.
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
    at: "2026-12-15T14:50:00Z"
    commit: 0e7787446
sources:
  - id: codegen-asyncapi
    resource: repo:src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator.generate
    title: AsyncAPI 3.0.0 generator, binding normalization, and channels runtime template
  - id: codegen-inertia
    resource: repo:src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages
    title: Inertia page extraction, inline prop rendering, and shared prop inference
  - id: codegen-openapi
    resource: repo:src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator._apply_constraints
    title: OpenAPI 3.1.0 generator and Draft-04 exclusive bounds emission
  - id: codegen-emitter
    resource: repo:src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter.generate
    title: Shared validator emitter, object deduplication, and dependency ordering
  - id: codegen-procedures
    resource: repo:src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry
    title: Global procedure registry, version hashing, and TS interface generator
  - id: codegen-protobuf
    resource: repo:src/py/vertebra/build/codegen/protobuf.py::ProtobufParser.parse
    title: Balanced-brace proto3 parser, IR conversion, and stub generator
  - id: codegen-zod
    resource: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator._apply_constraints
    title: Zod schema emitter, regex escaping, and union rendering
  - id: codegen-valibot
    resource: repo:src/py/vertebra/build/codegen/valibot.py::ValibotGenerator._apply_constraints
    title: Valibot schema emitter, format table, and regex escaping
  - id: codegen-ts
    resource: repo:src/py/vertebra/build/codegen/typescript.py::_ROUTES_RUNTIME_PREAMBLE
    title: TypeScript route generator, deduplication, and runtime matcher preamble
  - id: codegen-watch
    resource: repo:src/py/vertebra/build/codegen/watch.py::CodegenWatcher
    title: Codegen file watcher and HmrEventRouter (re-exports HmrNotifier)
  - id: frontend-dev-hmr
    resource: repo:src/py/vertebra/framework/frontend/dev.py::HmrNotifier
    title: HmrNotifier HTTP signal sender (moved from build/codegen/watch.py)
  - id: codegen-extractor
    resource: repo:src/py/vertebra/build/codegen/_extractor.py::TypeExtractor.from_hint
    title: Python type hint extractor and IR fallback rules
  - id: codegen-json-schema
    resource: repo:src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node
    title: JSON Schema to IR converter
  - id: codegen-metadata
    resource: repo:src/py/vertebra/build/codegen/metadata.py::RouteCollector.collect
    title: Multi-framework route collector and DI parameter exclusion
  - id: codegen-manifest
    resource: repo:src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator.generate
    title: Codegen manifest generator
  - id: codegen-plugin
    resource: repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig.load
    title: CodegenConfig loading and defaults
  - id: grpc-framing
    resource: repo:src/py/vertebra/utils/grpc.py::decode_lpm_frames
    title: Pure gRPC LPM framing and status codec (re-exported by extensions/grpc/framing.py and status.py)
  - id: grpc-status
    resource: repo:src/py/vertebra/extensions/grpc/status.py::GrpcContext
    title: gRPC status codes, errors, context, and method specs
  - id: grpc-plugin
    resource: repo:src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin.__init__
    title: GrpcPlugin configuration and mutual-exclusion check
  - id: grpc-proto
    resource: repo:src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator._scalar_or_message_type
    title: Protobuf schema generation from Python structs
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry._send_trailers
    title: GrpcServiceRegistry ASGI dispatch, auth, codecs, and trailers
  - id: grpc-routes
    resource: repo:src/py/vertebra/framework/routing/grpc.py::_CloseWatch
    title: Native gRPC unary and server-streaming route helpers (re-exported by extensions/grpc/routes.py)
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine.sync_batch
    title: APEX island registry, offline sync engine, and DataFusion federation
  - id: apex-gateway
    resource: repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_plsql_process
    title: APEX policy evaluator, PL/SQL process runner, and ORDS REST runner
  - id: apex-openapi
    resource: repo:src/py/vertebra/extensions/apex/openapi.py::DualityViewMCPHandler.put_document
    title: Duality View handler, ORDS MCP synthesizer, and OpenAPI loader
  - id: apex-session
    resource: repo:src/py/vertebra/extensions/apex/session.py::OracleSessionManager.build_detach_plsql
    title: APEX handoff auth and scoped Oracle session attach/detach
  - id: broker-config
    resource: repo:src/py/vertebra/extensions/broker/_config.py::BrokerConfig
    title: BrokerConfig defaults and missing validation options
  - id: broker-errors
    resource: repo:src/py/vertebra/extensions/broker/errors.py::BrokerAttachError
    title: Broker exception hierarchy
  - id: broker-dbrpc
    resource: repo:src/py/vertebra/extensions/broker/dbrpc.py::decode_dbrpc_request
    title: DBRPC v1 header layout, op enum, and request decoder
  - id: broker-engines
    resource: repo:src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery.ENGINE_MODULES
    title: Native broker engine discovery module list
  - id: broker-lease
    resource: repo:src/py/vertebra/extensions/broker/_lease.py::SyncConnectionLease
    title: Connection lease lifecycle and quarantine behavior
  - id: broker-stream
    resource: repo:src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream._mark_exhausted_if_terminal
    title: Broker stream EOF heuristic, cancel handling, and missing CLOSE
  - id: broker-host
    resource: repo:src/py/vertebra/extensions/broker/host.py::BrokerHost._recover_single_lease
    title: BrokerHost single-thread executor, UDS attach, and lease recovery
  - id: broker-plugin
    resource: repo:src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin.on_app_init
    title: BrokerPlugin state keys, metrics, and missing shutdown hook
  - id: broker-transport
    resource: repo:src/py/vertebra/extensions/broker/transport.py::SyncBrokerTransport.close
    title: Broker transport dialect tags, statement cache, close, and wake handling
---

# Codegen, gRPC, APEX, and Broker Limitations

<!-- truth: start -->
- This chapter records verified limits across 34 Python modules in `src/py/vertebra/build/codegen/`, `src/py/vertebra/extensions/grpc/`, `src/py/vertebra/extensions/apex/`, and `src/py/vertebra/extensions/broker/`, plus the extracted `utils/grpc.py`, `framework/routing/grpc.py`, and `framework/frontend/dev.py` definitions (issue #430). Rust (`src/rs/**`), TypeScript (`src/ts/**`), and tests are outside this audit.
- `OpenAPIGenerator` declares OpenAPI `3.1.0` while emitting Draft-04 boolean `exclusiveMinimum` and `exclusiveMaximum` flags [^codegen-openapi].
- `ZodGenerator._apply_constraints` double-escapes backslashes inside regex literals (turning `\d` into `/\\d/`), and `ZodGenerator._render_union` emits `z.enum([])` on empty unions [^codegen-zod].
- `ProcedureRegistry` reads `_procedures` without acquiring `_lock`, and `CodegenConfig.enable_procedures` defaults to `True` on the struct vs `False` in `from_targets` [^codegen-procedures] [^codegen-plugin].
- `ProtobufParser` uses `[^{}]*` regexes that reject nested messages, enums, `oneof`, and option bodies; `ProtobufGenerator` drops client streaming and emits Python `int` as `double` [^codegen-protobuf].
- `encode_lpm_frame` sets compression flag `1` without compressing payloads, and `decode_lpm_frames` and `GrpcServiceRegistry` discard the flag without decompressing [^grpc-framing] [^grpc-registry].
- `GrpcServiceRegistry` never enforces parsed `grpc-timeout` deadlines, omits `grpc-status-details-bin` in `_send_trailers`, emits HTTP `200` before auth/method checks, and returns raw `str(exc)` on `INTERNAL` errors [^grpc-registry].
- `grpc_unary_route` and `grpc_stream_route` cap only outbound message size, map malformed `grpc-timeout` to `UNKNOWN`, and map `asyncio.CancelledError` to `UNAVAILABLE` [^grpc-routes].
- `ApexOfflineSyncEngine.sync_batch` keeps watermarks and ETags in unbounded process memory, never updates `_etags`, and executes `async with OracleSessionManager.acquire_scoped(...): pass` without writing mutations to Oracle [^apex-bridge].
- `ApexHandoffClaims.to_session_context` drops `roles`, `build_attach_plsql` ignores `workspace_id`, and `build_detach_plsql` skips VPD clearing when `context_clear_proc` is `None` [^apex-session].
- `ApexGateway.execute_ords_rest` sends `Authorization: Bearer ` when `bearer_token` is empty, and requires `ords_base_url` or an absolute `service_alias` when no `ords_transport` is injected [^apex-gateway] [^apex-openapi].
- `BrokerEngineDiscovery.ENGINE_MODULES` lists 6 native modules, while `_BaseBrokerTransport._DIALECT_TAGS` lists 9 tags (adding `bigquery`, `spanner`, `spangres`); neither includes `databricks`, `db2`, `mongodb`, `sybase`, `redis`, or `valkey` [^broker-engines] [^broker-transport].
- `decode_dbrpc_request` does not verify `lease_slot` or `lease_generation`, `_BaseBrokerStream.close` and `aclose` never send `DBRPCOp.CLOSE`, and `SyncBrokerTransport.close` and `AsyncBrokerTransport.close` are no-ops [^broker-dbrpc] [^broker-stream] [^broker-transport].
- `BrokerPlugin.on_app_init` overwrites fixed `db_broker` and `db_broker_plugin` keys regardless of `config.state_key` and registers no shutdown or unlink hook [^broker-plugin].
- `reclaim_worker` drops `_active_leases` without updating `_pool_counters` or `_pinned_sessions`, and unknown dialects hash under `dialect_tag = 0` in `get_or_compile_statement` [^broker-transport].
<!-- truth: end -->

This chapter separates verified bugs and missing code gaps from intentional design choices and external runtime, protocol, or vendor constraints across four Python packages. It complements [gRPC Services & Wire Framing](grpc.md) and [Oracle APEX, ORDS & 26ai Duality View Integration](oracle-apex.md).

## Verified Bugs and Missing Code Gaps

### `build/codegen`

- **AsyncAPI (`asyncapi.py`)** [^codegen-asyncapi]:
  - `AsyncAPIGenerator.generate` skips any route whose normalized `{param}` path matches `covered_addresses`, ignoring HTTP method and prior plugin channels.
  - No `components.schemas` section is emitted: `_type_node_to_inline_json_schema` inlines all objects, maps `NamedTypeRef`, `RawType`, `UnknownType`, and non-`Record` generics to `{}`, and strips `AnnotatedType` constraints.
  - `_extract_sse_stream_item` checks only `StreamType` and `AsyncIterator` return annotations (missing unwrapped `AsyncGenerator` and `AsyncIterable`) and emits only `action: "send"` with `bindings: {"http": {}}`.
  - In `_CHANNELS_RUNTIME_TEMPLATE` (`channels.ts`), `CHANNEL_PARAM_PATTERN` matches only `{name}` and `{name:type}`, omitting `*`, `<type:name>`, and `:name` handled by `_ADDRESS_PARAM_RE`; it rejects empty, `.`, `..`, and `/` segments with no catch-all support.
  - `_message_obj_to_ts` resolves only `#/components/messages/<name>` with no JSON Pointer unescaping or external references.
  - `_json_schema_to_inline_ts` returns `"unknown"` for unresolved or cyclic `$ref` entries and ignores `allOf`, `not`, validation constraints, and every `format` value except `binary` (`Uint8Array`).
  - `_resolve_channel_message_types` handles only `"receive"` and `"send"` actions (`http` receive defaults to `never`; send and `ws` receive default to `unknown`).
  - `_normalize_bindings` turns non-dict binding values into `{}`, defaults absent bindings to `{"ws": {}}` unless `protocol` is HTTP or SSE, and `_channel_protocol` defaults any non-`http` binding to `"ws"`.
  - `_format_server_ws_url` maps only `wss` and `https` to `wss://` and maps all other protocols to `ws://`.
  - `_build_ws_messages` emits `default: {payload: {type: "object"}}` when both WebSocket schemas are absent or `UnknownType`.
- **Inertia (`inertia.py`)** [^codegen-inertia]:
  - `extract_inertia_pages` and `_extract_pages_from_routes` keep one route per `component` using sort key `(0 if GET else 1, path, method)`, dropping other routes sharing the same component.
  - `_render_inline_ts` collapses `NamedTypeRef` and `UnknownType` to `fallback_type` (`"unknown"` or `"any"`) and strips `AnnotatedType` wrappers, omitting named references, recursion, and constraints.
  - `_type_node_to_props_type` erases `InertiaResponse` returns to `Record<string, unknown|any>` and wraps non-object, non-`Record`, non-null returns in `{ readonly content: <type> }`.
  - `_extract_shared_props_from_app` types `extra_session_page_props` as optional `fallback_type`.
  - `_infer_value_ts_type` infers from runtime values only: empty lists become `unknown[]`, empty dicts become `Record<string, unknown>`, and `int` and `float` both become `number`.
  - `_discover_app_inertia_candidates` skips `HEAD`, `OPTIONS`, `WEBSOCKET`, and `WS`, and requires `opt['component']` or `opt['page']`.
- **OpenAPI and shared schema emitter (`openapi.py`, `_emitter.py`)** [^codegen-openapi] [^codegen-emitter]:
  - Bug: `OpenAPIGenerator.generate` declares `"openapi": "3.1.0"`, but `_apply_constraints` emits Draft-04 boolean `"exclusiveMinimum": true` and `"exclusiveMaximum": true` paired with `"minimum"` and `"maximum"` instead of JSON Schema 2020-12 numeric bounds.
  - `generate` omits `servers`, `security`, `securitySchemes`, `tags`, and `webhooks`.
  - `_build_operation` emits only status `"200"` with `"application/json"`, omits descriptions, error responses, and `deprecated`, and always sets `requestBody.required: true` when any body exists.
  - `_PATH_PARAM_PATTERN` matches only `{name}` and `{name:type}` (missing `<type:name>` and `:name`), and duplicate normalized `(path, method)` pairs silently overwrite earlier entries.
  - `_type_to_schema` emits `{}` for non-`Record` generics (including `Set`, omitting `uniqueItems`), `RawType`, `StreamType`, and `UnknownType`, and omits `additionalProperties: false` and struct defaults.
  - `_primitive_schema` emits non-standard `{"type": "string", "format": "decimal"}` for `decimal.Decimal` (produced by `_extractor.py` [^codegen-extractor]).
  - `SchemaEmitter._collect_objects` uses `setdefault(node.name, node)`, silently dropping distinct structs that share a class name.
- **Procedures (`procedures.py`)** [^codegen-procedures]:
  - `get_version` hashes only `name`, `param.name`, `param.type_node.to_typescript()`, and `return_type.to_typescript()` (16-char SHA-256 hex prefix), ignoring `optional`, constraints, `is_async`, `mcp_*`, and `grpc_enabled`.
  - `ProcedureClientGenerator.generate_typescript_client` emits only `export interface ProcedureRpcClient` (no runtime stub, HTTP paths, or stream handling), sorts declared interfaces alphabetically instead of using `_dependency_order()`, and interpolates `param.name` raw without quoting non-identifiers.
  - `mcp_enabled` and `grpc_enabled` are stored as metadata only.
- **Protobuf (`protobuf.py`)** [^codegen-protobuf]:
  - `ProtobufParser.parse` uses balanced `{ ... }` scanning for nested messages, nested enums (disambiguating colliding nested names as `Outer_Inner`), `oneof` (flattened as optional fields), RPC `{ option ...; }` bodies, and block options, raising `ValueError` on unbalanced braces; it still ignores `syntax`, `edition`, and `import`, skips `option`/`reserved`/`extensions` statements, and defaults missing `package` to `"vertebra.v1"`.
  - Lossy mappings: `_scalar_or_ref_to_ir` falls back to `string` for unknown types; `_resolve_runtime_field_type` falls back to `Any`; `map<K, V>` forces key type `string`; `load_runtime_types` drops forward-referenced message and enum map values to `Any`; `ProtobufGenerator._node_to_proto_type` maps `format="integer"` to `int64` and other numbers to `double`, emits no `enum` blocks, and degrades multi-variant unions to `"string"`.
  - Client streaming is dropped: `ProtobufParser.parse` stores `client_streaming` on `ProtoMethodSpec` without wrapping client streams in `RouteMetadata`; `ProtobufGenerator.generate` emits `stream ` only on responses; `generate_python_stubs` emits only `subscription` or `mutation` `NotImplementedError` stubs.
  - `ProtobufGenerator.generate` skips duplicate pascalized `rpc_name` entries and passes empty `optional_fields` for synthetic messages; `_render_message` assigns sequential field tags by iteration order; `load_runtime_types` and `generate_python_stubs` move `optional`, `repeated`, and `map` fields after required fields.
- **Zod, Valibot, and validator emitter (`zod.py`, `valibot.py`, `_emitter.py`)** [^codegen-zod] [^codegen-valibot] [^codegen-emitter]:
  - Bug: `ZodGenerator._apply_constraints` runs `str(value).replace("\\", "\\\\").replace("/", "\\/")`, turning regex tokens like `\d` into `\\d` inside `/\\d/`. `ValibotGenerator._apply_constraints` preserves existing escapes via `re.sub`.
  - Bug: `ZodGenerator._render_union` omits the non-empty guard present in `valibot.py` and emits `z.enum([])` on empty unions.
  - Neither `_VALIBOT_FORMATS` nor `_ZOD_FORMATS` maps `format="decimal"`, so decimals fall back to plain `string()`.
  - Neither `_VALIBOT_CONSTRAINTS` nor `_ZOD_CONSTRAINTS` emits `default` or array/object constraints (`minItems`, `maxItems`, `uniqueItems`, `additionalProperties`).
  - `_BaseValidatorEmitter._dependency_order` emits no `z.lazy()` or `v.lazy()` for cyclic structs; `_node_to_expr` forces `Record` key type to `string` and maps non-`Set`, non-`Record` generics, `RawType`, `StreamType`, and `UnknownType` to `unknown()`.
  - `_BaseValidatorEmitter.generate` omits `path_param_names` when calling `resolve_parameter_node` and ignores WebSocket `receive_schema` and `send_schema`; `emit_schema` ignores non-`ObjectType` `$defs` entries.
- **TypeScript routes (`typescript.py`)** [^codegen-ts]:
  - `TypeScriptGenerator._type_ref` strips `AnnotatedType` and ignores `PrimitiveType.format`.
  - `_render_namespace_block` and `_render_websocket_block` emit raw `route.params` without calling `resolve_parameter_node`, skipping `include_in_schema=False` dependencies, `external_name` aliases, and optional default flags.
  - `generate` emits untyped `routes: Record<string, { readonly method: string; readonly path: string }>`.
  - In `_ROUTES_RUNTIME_PREAMBLE` (`routes.ts`), `toRoute` detects catch-alls only via `:path}` (missing `{*name}` and `<path:name>` handled by `interpolatePath` and `compileRouteMatcher`) and ignores HTTP method (using `GET` only as a tie-breaker); `appendQuery` accepts scalar query values only (no arrays).
  - `_deduplicate_by_operation_id` and `_deduplicate_websocket_routes` silently drop colliding routes except when preferring non-trailing-slash paths.
- **Watch and HMR (`watch.py`, `framework/frontend/dev.py`)** [^codegen-watch] [^frontend-dev-hmr]:
  - `CodegenWatcher` watches only `.py` and `.pyi` files, excluding `pyproject.toml`, `package.json`, `tsconfig.json`, and frontend files recognized by `classify_file`, and uses hardcoded `_IGNORED_PATH_PARTS` with no `.gitignore` support.
  - `HmrNotifier` (now defined in `vertebra.framework.frontend.dev` and re-exported from `watch.py`) uses synchronous `urllib.request.urlopen` with hardcoded `/__vertebra/hmr/signal`, a `1s` timeout, no auth or TLS options, and logs HTTP/network failures only at DEBUG.
  - Bug: `HmrEventRouter.route_event` returns immediately on any `config` file change (dropping co-batched `python` and `frontend` updates), silently drops broadcasts when `_loop is None`, and discards failing clients without closing their sockets.
- **Supporting codegen modules (`_extractor.py`, `_json_schema.py`, `metadata.py`, `_manifest.py`, `plugin.py`)**:
  - `TypeExtractor.from_hint` returns `UnknownType()` for `frozenset`, `Mapping`, `Sequence`, `TypedDict`, `NamedTuple`, `NewType`, `Final`, `ClassVar`, `Self`, and Pydantic models; `TypeVar` drops bounds into `RawType(__name__)`; `enum.Enum` extracts `.value` only; `extract` falls back to raw `__annotations__` on resolution errors [^codegen-extractor].
  - `json_schema_to_type_node` ignores `allOf`, `not`, `if`/`then`/`else`, `minItems`, `maxItems`, `uniqueItems`, `default`, non-dict `additionalProperties`, and formats outside `{binary, uuid, date-time, date, time, duration, decimal}` [^codegen-json-schema].
  - `RouteCollector.collect` has no Django collector (only Vertebra, Litestar, FastAPI/Starlette, and Flask), skips `_INTERNAL_WS_HANDLER_NAMES`, and excludes DI parameters only for Vertebra routes [^codegen-metadata].
  - `ManifestGenerator.generate` emits fixed `version: 1`, skips `include_in_schema` filtering, and omits WebSocket message schemas, `component`, and parameter locations [^codegen-manifest].
  - `CodegenConfig.load` reads only `codegen_targets` and `codegen_output` from `pyproject.toml` (ignoring title, version, route filters, protobuf names, and CSRF names) [^codegen-plugin].
  - Bug: `enable_procedures` defaults to `True` on `CodegenConfig` but to `False` in `CodegenConfig.from_targets` [^codegen-plugin].

### `extensions/grpc`

- **Framing and status (`utils/grpc.py`, `framing.py`, `status.py`)** [^grpc-framing] [^grpc-status]:
  - Bug: `encode_lpm_frame` (re-exported by `framing.py`) sets header flag `1` when `compressed=True` without compressing bytes, and `decode_lpm_frames` accepts flags `0` and `1` and discards the flag without decompressing.
  - `decode_lpm_frames` requires complete buffers (no incremental state) and defaults `max_message_bytes=None` rather than applying `_DEFAULT_MAX_MESSAGE_BYTES` (`4 MiB`).
  - `GrpcContext.metadata` is a single-value `dict[str, str]` (no multi-value or binary `*-bin` metadata), and `GrpcMethodSpec` carries no auth, timeout, compression, or retry fields.
- **Plugin (`plugin.py`)** [^grpc-plugin]:
  - `GrpcPlugin.__init__` exposes no TLS/ALPN, reflection, health service, keepalive, compression, or interceptor options.
- **Schema generator (`proto.py`)** [^grpc-proto]:
  - `ProtobufSchemaGenerator` emits no `enum`, `oneof`, `import`, `option`, or `google.protobuf.Empty`.
  - Structs are deduplicated by unqualified `__name__`.
  - `_scalar_or_message_type` maps only `int`, `float`, `str`, `UUID`, `bool`, `bytes`, `bytearray`, and `Struct`, silently falling back to `bytes` for `datetime`, `Decimal`, `Enum`, `Literal`, `tuple`, `Any`, and non-`Optional` unions.
  - `_discover_nested_structs` skips `DictType.key_type`, `TupleType`, and `Annotated`.
  - Field numbers are assigned sequentially with no stable tag preservation, and `render_struct_message` returns only the root message block without nested dependencies.
- **ASGI registry (`registry.py`)** [^grpc-registry]:
  - Missing enforcement: `_build_context` parses `grpc-timeout` into `GrpcContext.timeout_seconds` (requiring pure digits before the unit suffix), but `handle_asgi` and `_dispatch_spec` never enforce deadlines or cancel handlers.
  - Bug: `_prime_frame_header` and `_iter_lpm_frames` ignore `grpc-encoding` and `grpc-accept-encoding` and pass compressed-flag `1` payloads through as raw bytes.
  - `_resolve_codec` omits `grpc-web`, `grpc-web-text`, and `grpc+json`.
  - `handle_asgi` does not verify that the HTTP method is `POST`, always sends HTTP `200` `http.response.start` before auth, method, or codec checks (no Trailers-Only responses), and sends no custom initial or trailing metadata.
  - Bug: `_send_trailers` omits `grpc-status-details-bin` even when `GrpcError.status_details` is set (unlike `routes.py`).
  - Unhandled exceptions return `GrpcStatus.INTERNAL` with raw `str(exc)`, exposing internal exception text.
  - Auth supports Bearer JWT via `JWKSVerifier` only, runs before unknown-method checks, and returns `UNAUTHENTICATED` whenever `auth_required=True` without a verifier.
  - `_build_context` overwrites duplicate metadata keys in `dict[str, str]`.
- **Native route helpers (`framework/routing/grpc.py`, `routes.py`)** [^grpc-routes]:
  - Only `grpc_unary_route` and `grpc_stream_route` exist (now defined in `vertebra.framework.routing.grpc` and re-exported by `routes.py`; no client-streaming or bidi-streaming); both hardcode `POST` and `application/grpc+proto` with no msgpack, compression, auth, or custom metadata options.
  - Bug: `max_message_bytes` (`4 MiB` default) caps only outbound `GrpcResponseStream`, not inbound `_decode`.
  - `_CloseWatch` polls `stream.closed` every `1.0s` and arms only after the first outbound message is sent.
  - Bug: malformed `grpc-timeout` inside the `try` block yields `UNKNOWN` instead of `INVALID_ARGUMENT`, and `asyncio.CancelledError` emits `UNAVAILABLE` (`"server shutting down"`) instead of `CANCELLED`.

### `extensions/apex`

- **Islands, offline sync, and federation (`bridge.py`)** [^apex-bridge]:
  - `ApexIslandRegistry.render_island_html` overwrites duplicate `region_static_id` entries and embeds `session_id` and `app_user` into HTML `data-props`.
  - `ApexOfflineSyncEngine.sync_batch` bounds `_item_watermarks` and `_etags` to `max_tracked_entries` (`10_000` default) in per-process memory with FIFO/LRU eviction, updates `_etags` after accepted mutations, enforces `hlc_timestamp <= watermark` rejection, rejects non-`set_item` mutations when `row_handler` is `None`, and persists `set_item` mutations via `APEX_UTIL.SET_SESSION_STATE` inside `acquire_scoped`; when `mutation.etag` is `None` and the `resource_key` is unregistered, no ETag check is applied, and PL/SQL execution is verified only against in-memory `FakeOraclePool` doubles rather than a live Oracle APEX instance.
  - `ApexFederatedSource.format` allows `"parquet"`, `"vortex"`, `"arrow"`, `"postgres"`, and `"oracle"`, but `_is_local_datafusion_source` registers only `"arrow"` and local `"parquet"` (`file://` or no `://`). `vortex`, `postgres`, `oracle`, and remote parquet stay in `_logical_sources` only, and `build_federated_plan` returns empty `logical_plan`, `physical_plan`, and `plan` strings whenever any logical source exists.
- **Gateway (`gateway.py`)** [^apex-gateway]:
  - `_PLSQL_PROC_RE` permits only 2 or 3 dot-separated segments of 1 to 64 characters (rejecting standalone procedures, DB links, and 128-byte Oracle identifiers); `_BIND_NAME_RE` caps bind names at 64 characters.
  - `execute_plsql_process` truncates `action` to 64 characters and discards OUT parameters, cursors, and commit control.
  - `execute_ords_rest` strips `bearer_token` and omits the `Authorization` header when empty; ORDS REST transport calls were verified against `StubRequester` and local `WireServer`, not a live Oracle ORDS endpoint.
  - Without an injected `ords_transport`, `execute_ords_rest` sends `POST` via `AsyncHttpClient(follow_redirects=False)` (or injected `http_client`), raises `UnsupportedBackendError` for relative `service_alias` values when `ords_base_url` is `None` or empty, wraps non-dict JSON responses as `{"data": decoded}`, and relies on callers invoking `await gateway.aclose()` to close internally created `AsyncHttpClient` instances.
  - `register_plsql_tool` and `register_ords_tool` skip A2A skill registration.
  - `register_page_tool` silently binds `_noop_page_tool_fn` if any of `policy`, `pool`, or `context` is `None`.
  - `register_skill` drops `requires_confirmation` for non-`Tool` inputs.
  - `ApexPageToolSpec.to_tool_spec` types every item as required `"string"` and omits `confirmation_token`.
  - `build_agent_card` emits one interface with no security or auth metadata.
  - `ApexPolicyEvaluator` bypasses `max_mutation_amount` when set to `0.0` or when `amount <= 0.0`.
- **Duality Views and ORDS OpenAPI (`openapi.py`)** [^apex-openapi]:
  - Without an injected `transport`, `DualityViewMCPHandler` and `ORDSMCPSynthesizer` lazily instantiate `AsyncHttpClient(follow_redirects=False)` via `_DefaultAsyncHttpORDSTransport` (which uses `trust_env=True` by default and relies on `await handler.aclose()` / `await synthesizer.aclose()` to close internally created clients); `ApexOpenAPIGenerator.to_mcp_tools()` / `to_mcp_resources()` construct `ORDSMCPSynthesizer` transiently without returning a handle to `aclose()` when no `transport` is passed.
  - `DualityViewMCPHandler` implements only `GET` and `PUT` (no `POST`, `PATCH`, `DELETE`, or list/query), raises bare `RuntimeError` on HTTP status `>= 400`, skips `If-Match` when `etag` is falsy even with `etag_checked=True`, and interpolates `id` without URL-encoding.
  - `_dv_fn` omits `context`, dropping W3C trace injection on MCP tool calls.
  - `ORDSMCPSynthesizer.build_tools` sends no auth, custom, or trace headers, matches only `{param}` (not ORDS `:param`), skips URL-encoding of path params, omits empty JSON bodies, and never sets `requires_confirmation`; `build_resources` returns static metadata only.
  - `ApexOpenAPIGenerator.load_ords_openapi` parses only `application/json` `requestBody` objects with top-level `properties`, ignoring `$ref`, `allOf`/`oneOf`/`anyOf`, responses, security, servers, and pagination links.
- **Sessions and handoff auth (`session.py`)** [^apex-session]:
  - `ApexSessionAuth.verify_handoff_token` accepts only HMAC-SHA256 hex signatures (no asymmetric keys, JWKS, `kid`, `iss`, `aud`, or `nbf`) and checks `claims.exp <= current_epoch` with zero clock skew leeway.
  - `acquire_scoped` does not clear `conn.module` or `CLIENT_INFO` on exit and suppresses eviction or close errors on detach failure; `workspace_id` attachment (`APEX_UTIL.SET_SECURITY_GROUP_ID`) and default VPD clearing (`DBMS_SESSION.CLEAR_CONTEXT`) were verified against in-memory `FakeOraclePool` connections rather than a live Oracle database.

### `extensions/broker`

- **Config and errors (`_config.py`, `errors.py`, `transport.py`)** [^broker-config] [^broker-errors] [^broker-transport]:
  - `BrokerConfig` omits TLS, secret rotation, backoff, and idle-eviction options and does not validate against `<= 0` numeric values.
  - `errors.py` defines only 4 exception types; `_BaseBrokerTransport._execute_dbrpc_impl` maps every non-zero DBRPC status into `BrokerAttachError`, losing typed database exception classes.
- **DBRPC framing (`dbrpc.py`)** [^broker-dbrpc]:
  - `DBRPCOp` covers only `EXECUTE` through `CLOSE` (`1..9`), omitting `PREPARE`, `PING`, `RELEASE_SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`, `RESET_SESSION`, and `SET_AUTOCOMMIT`.
  - `DBRPCRequest` carries positional `params: tuple[Any, ...] | None` only (no named binds, isolation level, read-only flag, timeout, or trace context); `DBRPCResponse` omits `sqlstate`, vendor error code, column types, and explicit `has_more` or `eof`.
  - Bug: `decode_dbrpc_request` validates `version`, `op`, and `request_id` equality, but does not verify `lease_slot` or `lease_generation`.
- **Engine discovery mismatch (`engines.py` vs `transport.py`)** [^broker-engines] [^broker-transport]:
  - Cross-file discrepancy: `BrokerEngineDiscovery.ENGINE_MODULES` probes only 6 modules (`_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`), whereas `_BaseBrokerTransport._DIALECT_TAGS` defines 9 tags including `bigquery` (`7`), `spanner` (`8`), and `spangres` (`9`). Neither lists `databricks`, `db2`, `mongodb`, `sybase`, `redis`, or `valkey`.
- **Leases and streams (`_lease.py`, `_stream.py`)** [^broker-lease] [^broker-stream]:
  - `_BaseConnectionLease` has no `renew()` or `extend()` to refresh `ttl_ns`; `SyncBrokerLeaseSource` and `AsyncBrokerLeaseSource` expose only `acquire` and `quarantine` (no `release`, `dispose_quarantined`, or `reclaim_worker_leases`).
  - Bug: `_BaseBrokerStream.close` and `aclose` never send `DBRPCOp.CLOSE`.
  - `_mark_exhausted_if_terminal` treats `arrow_shm is not None`, `rows is None`, `chunk_size <= 0`, or `len(rows) < chunk_size` as terminal, blocking multi-batch `arrow_shm` streams.
  - `_cancel_impl` swallows `CANCEL` and `on_cancel` errors, ignores response status, and always quarantines the lease.
  - Dict `params` are flattened via `tuple(params.values())`, discarding parameter names; `str` chunks are wrapped as `arrow_shm` with `status=0`.
- **Broker host (`host.py`)** [^broker-host]:
  - `BrokerHost.start` waits `5.0s` for `_HostExecutor` startup without raising on timeout; `__init__` silently forces `role="owner"` when `transport is None`.
  - `_recover_single_lease` tries `(slot, gen)` then `(slot, gen - 1)` without pruning unrecovered registrations, calls `dispose_fn` only when rollback raises (not after a normal rollback), and increments `_rolled_back_leases` even when no rollback hook or pool is bound.
  - `_send_rollback` omits `error_class` and `error_message` on non-zero status.
  - UDS attach has no TCP or TLS transport option.
- **Plugin (`plugin.py`)** [^broker-plugin]:
  - Bug: `BrokerPlugin.on_app_init` always writes `db_broker` and `db_broker_plugin` regardless of `config.state_key`, causing multiple plugins to overwrite each other.
  - No shutdown, close, or unlink hook is registered.
  - `snapshot_metrics` and `register_zpages` mix global counters (`primary_in_use`, `overflow_in_use`, `waiting_threads`, `total_timeouts`, `total_expired`, `statement_cache_*`) with partition counters, falling back to global values when inactive.
- **Transport (`transport.py`)** [^broker-transport]:
  - Bug: `SyncBrokerTransport.close()` and `AsyncBrokerTransport.close()` are no-ops.
  - `LeaseBroker.from_env()` silently overrides `socket_path`, `shm_name`, and `role`.
  - `_release_impl` returns `False` instead of raising on malformed `lease_id`.
  - Bug: `reclaim_worker` drops `_active_leases` without updating `_pool_counters` or `_pinned_sessions`, diverging from `_reclaim_worker_leases_impl`.
  - Bug: unknown dialects hash under `dialect_tag = 0` in `get_or_compile_statement`, risking cross-dialect cache collisions; eviction supports only `invalidate_all()` (no per-table, per-dialect, or TTL eviction).
  - `_execute_dbrpc_impl` drops dict param keys via `tuple(params.values())`.
  - `begin_transaction`, `commit_transaction`, and `rollback_transaction` silently skip DBRPC when `dialect_tag == 0` or `engine_pool_id is None`, and expose no savepoint, isolation-level, or read-only helpers.
  - Bug: `AsyncBrokerTransport.begin_transaction` omits the rebind performed by `SyncBrokerTransport.begin_transaction`.
  - `_on_slot_freed` wakes a waiter from another partition when the freed partition and unpartitioned queues are empty.
  - SHM channels are poll-only with no subscribe callback, wildcard filter, persistence, ack, or max-size/backpressure API.

## Intentional Design Choices

- **`build/codegen`**:
  - `AsyncAPIGenerator.generate` targets AsyncAPI `3.0.0` with HTTP/WebSocket protocol bindings [^codegen-asyncapi].
  - `render_page_props_ts` always emits `readonly errors: Record<string, string>`, optional `csrf_token?: string`, and `readonly [key: string]: unknown`; `render_inertia_dts` augments `@inertiajs/core` with `sharedPageProps` and `flashDataType` [^codegen-inertia].
  - `OpenAPIGenerator.generate` excludes WebSocket routes (covered by AsyncAPI), and `generate_json` emits compact unindented JSON via `encode_json` [^codegen-openapi].
  - `procedure` registers into a global singleton `ProcedureRegistry` and raises `ValueError` on duplicate names instead of supporting namespaces or scoped registries [^codegen-procedures].
  - `format_typescript` only trims trailing whitespace and appends a final newline rather than bundling a full formatter; `interpolatePath` rejects empty, `.`, `..`, `/`, `\`, and `\0` segments to block path traversal [^codegen-ts].
  - `CodegenWatcher` enforces floors of `20 ms` native debounce and `25 ms` poll timeout, and joins on stop for `max(poll_interval * 2, 0.2)` [^codegen-watch].
- **`extensions/grpc`**:
  - `GrpcError` substitutes `status.name` when `details` is empty [^grpc-status].
  - `GrpcPlugin.__init__` raises `ValueError` when a caller-supplied `registry` is combined with `jwks`, `auth_required`, or non-default `max_message_bytes` to prevent conflicting ownership settings [^grpc-plugin].
  - `GrpcServiceRegistry` restricts codecs to `application/grpc`, `application/grpc+proto`, and `application/grpc+msgpack`, defaults `max_message_bytes` to `4 MiB` (minimum `1`), and rejects request frame counts other than `1` on unary and server-streaming calls with `INVALID_ARGUMENT` [^grpc-registry].
  - `@grpc_method` requires 1 to 2 parameters (excluding `self`), explicit annotations, default `package="vertebra"`, and `msgspec.Struct` or `SerializeToString`/`FromString` types at decoration time [^grpc-registry].
- **`extensions/apex`**:
  - `ApexPolicyEvaluator` denies all targets when `allowed_targets` is empty (deny-by-default) and defaults `confirmation_threshold` to `10000.0` [^apex-gateway].
  - `execute_ords_rest` raises `UnsupportedBackendError` unless callers inject `ords_transport` [^apex-gateway].
- **`extensions/broker`**:
  - `BrokerConfig` defaults to `pool_size=20`, `max_overflow=10`, `lease_ttl_ms=30_000`, `acquire_timeout_ms=5_000`, `statement_cache_capacity=512`, `role="owner"`, `state_key="db_broker"`, and `metrics_state_key="db_broker_metrics"` [^broker-config].
  - `DBRPC_VERSION = 1` fixes a 23-byte little-endian header (`<HBQIQ`: `u16 version`, `u8 op`, `u64 request_id`, `u32 lease_slot`, `u64 lease_generation`) [^broker-dbrpc].
  - Quarantined leases raise `LeaseQuarantinedError` on explicit `release()` and are skipped silently on `__exit__` and `__aexit__` [^broker-lease].
  - `_BaseBrokerStream` defaults `chunk_size` to `1024` [^broker-stream].
  - `_HostExecutor` serializes pool open, rollback, and close calls on one daemon thread (`vtb-broker-host`) with `10.0s` default timeouts for `submit`, `stop`, and `on_worker_exit`; UDS attach requires non-empty `secret` and `shm_fd` [^broker-host].
  - `_watch_broker_wakes` uses a `25 ms` `wait_for_wake_async` timeout and 32-bit unsigned modular wake deltas [^broker-transport].

## External Runtime, Protocol, and Vendor Constraints

- **Browser/SSR WebSocket fallback (`build/codegen`)**: `resolveWsUrl` in `typescript.py` and `channels.ts` in `asyncapi.py` fall back to `"ws://localhost"` when no browser origin is available (for example, under SSR) [^codegen-ts] [^codegen-asyncapi].
- **Optional native file watcher (`build/codegen`)**: Native filesystem watching depends on the optional `vertebra._bundler` extension; when missing or when OS watcher setup raises `OSError` or `RuntimeError`, `CodegenWatcher` falls back silently to `st_mtime_ns` polling [^codegen-watch].
- **gRPC specification bounds (`extensions/grpc`)**: `GrpcStatus` covers canonical codes `0..16`, and the `4 MiB` default message cap matches the standard gRPC message size default [^grpc-status] [^grpc-framing].
- **Asyncio task requirement (`extensions/grpc`)**: `_ensure_task` in `routes.py` raises `RuntimeError` if called outside a running `asyncio.Task` even after one `sleep(0)` yield, because close-watch cancellation requires a task handle [^grpc-routes].
- **Oracle identifier and end-to-end metric limits (`extensions/apex`)**: `_APEX_ITEM_RE` and `_SAFE_IDENT_RE` cap identifiers at 128 characters to match Oracle naming limits, and `OracleSessionManager.acquire_scoped` truncates `module` to `48`, `action` to `64`, `client_identifier` to `64`, and `ecid` to `64` characters to match Oracle session attribute limits [^apex-bridge] [^apex-session].
- **Local DataFusion connector boundary (`extensions/apex`)**: Without external catalog connectors, DataFusion in `ApexFederatedQuery` executes only Arrow inputs and local Parquet files (`file://` or bare paths), leaving `vortex`, `postgres`, `oracle`, and remote Parquet URLs logical-only [^apex-bridge].
- **POSIX UDS and fd-passing transport (`extensions/broker`)**: `BrokerHost` attaches over Unix domain sockets with `shm_fd` file-descriptor passing, limiting attachment to same-host POSIX processes [^broker-host].
- **Sync-to-async native bridge (`extensions/broker`)**: `AsyncBrokerTransport` offloads `reclaim_worker_leases`, `get_pinned_session`, `unpin_session`, `execute_dbrpc`, `publish`, `drain_channel`, `drain_all_channels`, and transaction DBRPC calls to `SyncPool.default()` so synchronous native broker and SHM operations do not block the event loop [^broker-transport].
- **Optional compiled engine extensions (`extensions/broker`)**: `BrokerEngineDiscovery.register_installed` loads compiled database extensions via `import_optional`, skipping any engine not installed in the runtime environment [^broker-engines].

## Scope Notes

This audit covers only Python source modules under `src/py/vertebra/build/codegen/`, `src/py/vertebra/extensions/grpc/`, `src/py/vertebra/extensions/apex/`, and `src/py/vertebra/extensions/broker/`. Rust implementations (`src/rs/**`, including `LeaseBroker`, `BrokerAttachServer`, `BrokerEngineRegistry`, `GrpcResponseStream`, `grpc_timeout_seconds`, and `SourceWatcher`), TypeScript client consumers (`src/ts/**`), and test suites (`tests/**`) were not audited here.

[^codegen-asyncapi]: `src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator.generate`: AsyncAPI 3.0.0 generator, binding normalization, and channels runtime template.
[^codegen-inertia]: `src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages`: Inertia page extraction, inline prop rendering, and shared prop inference.
[^codegen-openapi]: `src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator._apply_constraints`: OpenAPI 3.1.0 generator and Draft-04 exclusive bounds emission.
[^codegen-emitter]: `src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter.generate`: Shared validator emitter, object deduplication, and dependency ordering.
[^codegen-procedures]: `src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry`: Global procedure registry, version hashing, and TS interface generator.
[^codegen-protobuf]: `src/py/vertebra/build/codegen/protobuf.py::ProtobufParser.parse`: Regex proto3 parser, IR conversion, and stub generator.
[^codegen-zod]: `src/py/vertebra/build/codegen/zod.py::ZodGenerator._apply_constraints`: Zod schema emitter, regex escaping, and union rendering.
[^codegen-valibot]: `src/py/vertebra/build/codegen/valibot.py::ValibotGenerator._apply_constraints`: Valibot schema emitter, format table, and regex escaping.
[^codegen-ts]: `src/py/vertebra/build/codegen/typescript.py::_ROUTES_RUNTIME_PREAMBLE`: TypeScript route generator, deduplication, and runtime matcher preamble.
[^codegen-watch]: `src/py/vertebra/build/codegen/watch.py::CodegenWatcher`: Codegen file watcher and `HmrEventRouter` (re-exports `HmrNotifier`).
[^frontend-dev-hmr]: `src/py/vertebra/framework/frontend/dev.py::HmrNotifier`: `HmrNotifier` HTTP signal sender.
[^codegen-extractor]: `src/py/vertebra/build/codegen/_extractor.py::TypeExtractor.from_hint`: Python type hint extractor and IR fallback rules.
[^codegen-json-schema]: `src/py/vertebra/build/codegen/_json_schema.py::json_schema_to_type_node`: JSON Schema to IR converter.
[^codegen-metadata]: `src/py/vertebra/build/codegen/metadata.py::RouteCollector.collect`: Multi-framework route collector and DI parameter exclusion.
[^codegen-manifest]: `src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator.generate`: Codegen manifest generator.
[^codegen-plugin]: `src/py/vertebra/build/codegen/plugin.py::CodegenConfig.load`: `CodegenConfig` loading and defaults.
[^grpc-framing]: `src/py/vertebra/utils/grpc.py::decode_lpm_frames`: Pure gRPC LPM framing and status codec (re-exported by `extensions/grpc/framing.py` and `status.py`).
[^grpc-status]: `src/py/vertebra/extensions/grpc/status.py::GrpcContext`: gRPC status codes, errors, context, and method specs.
[^grpc-plugin]: `src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin.__init__`: `GrpcPlugin` configuration and mutual-exclusion check.
[^grpc-proto]: `src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator._scalar_or_message_type`: Protobuf schema generation from Python structs.
[^grpc-registry]: `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry._send_trailers`: `GrpcServiceRegistry` ASGI dispatch, auth, codecs, and trailers.
[^grpc-routes]: `src/py/vertebra/framework/routing/grpc.py::_CloseWatch`: Native gRPC unary and server-streaming route helpers (re-exported by `extensions/grpc/routes.py`).
[^apex-bridge]: `src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine.sync_batch`: APEX island registry, offline sync engine, and DataFusion federation.
[^apex-gateway]: `src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_plsql_process`: APEX policy evaluator, PL/SQL process runner, and ORDS REST runner.
[^apex-openapi]: `src/py/vertebra/extensions/apex/openapi.py::DualityViewMCPHandler.put_document`: Duality View handler, ORDS MCP synthesizer, and OpenAPI loader.
[^apex-session]: `src/py/vertebra/extensions/apex/session.py::OracleSessionManager.build_detach_plsql`: APEX handoff auth and scoped Oracle session attach/detach.
[^broker-config]: `src/py/vertebra/extensions/broker/_config.py::BrokerConfig`: `BrokerConfig` defaults and missing validation options.
[^broker-errors]: `src/py/vertebra/extensions/broker/errors.py::BrokerAttachError`: Broker exception hierarchy.
[^broker-dbrpc]: `src/py/vertebra/extensions/broker/dbrpc.py::decode_dbrpc_request`: DBRPC v1 header layout, op enum, and request decoder.
[^broker-engines]: `src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery.ENGINE_MODULES`: Native broker engine discovery module list.
[^broker-lease]: `src/py/vertebra/extensions/broker/_lease.py::SyncConnectionLease`: Connection lease lifecycle and quarantine behavior.
[^broker-stream]: `src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream._mark_exhausted_if_terminal`: Broker stream EOF heuristic, cancel handling, and missing CLOSE.
[^broker-host]: `src/py/vertebra/extensions/broker/host.py::BrokerHost._recover_single_lease`: `BrokerHost` single-thread executor, UDS attach, and lease recovery.
[^broker-plugin]: `src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin.on_app_init`: `BrokerPlugin` state keys, metrics, and missing shutdown hook.
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py::SyncBrokerTransport.close`: Broker transport dialect tags, statement cache, close, and wake handling.
