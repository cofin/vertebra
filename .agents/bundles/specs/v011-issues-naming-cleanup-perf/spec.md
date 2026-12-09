---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
title: "Vertebra v0.11 Issues, Naming Sweep, Deslop & Performance"
description: "Deliver open GitHub issues #305-#315, clean-break domain naming across Python, Rust, and TypeScript, native SQLSpecPlugin, dead-code and anti-slop cleanup, workspace hygiene, and 14 benchmarked performance improvements."
status: stable
state: in_progress
has_chapters: true
chapters:
  - ch01-naming-sweep
  - ch02-auth-security-sqlspec
  - ch03-testing-static-live-wasm
  - ch04-build-pipeline-and-webmcp
  - ch05-dead-code-deslop-and-hygiene
  - ch06-performance-optimizations
current_chapter: ch04-build-pipeline-and-webmcp
current_task: ch04-build-pipeline-and-webmcp:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:20:00Z"
tags:
  - roadmap
  - naming
  - security
  - sqlspec
  - frontend
  - performance
  - deslop
  - hygiene
sources:
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier"
  - id: src-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Vertebra Product and Engineering Guidelines"
  - id: src-tech-stack
    resource: .agents/bundles/product/tech-stack.md
    title: "Vertebra Technology Stack"
  - id: src-workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Project Workflow"
  - id: src-validator
    resource: tools/scripts/review_setup/validator.py
    title: "PY-07 naming and bundle structural validator"
  - id: src-passkeys
    resource: src/py/vertebra/framework/auth/passkeys.py
    title: "PasskeyService and PasskeyMemoryStore"
  - id: src-local-auth
    resource: src/py/vertebra/framework/auth/local.py
    title: "LocalAccessTokenIssuer and LocalAuthService"
  - id: src-security-plugin
    resource: src/py/vertebra/framework/security/plugin.py
    title: "SecurityPlugin authentication and cookie hooks"
  - id: src-alchemy-native
    resource: src/py/vertebra/extensions/alchemy/native.py
    title: "Native AlchemyPlugin blueprint"
  - id: src-sqlspec-plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec proxy configs and plugin factory"
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application class, mounts, and offload plan"
  - id: src-live
    resource: src/py/vertebra/framework/live.py
    title: "LiveState and LiveStateRoom"
  - id: src-realtime-auth
    resource: src/py/vertebra/framework/realtime_auth.py
    title: "LiveStateTicketMount and RoomSocket"
  - id: src-wasm
    resource: src/py/vertebra/wasm/__init__.py
    title: "WASMPluginHost and WASMSandboxPolicy"
  - id: src-test-client
    resource: src/py/vertebra/testing/_client.py
    title: "In-process test clients"
  - id: src-build-config
    resource: src/py/vertebra/build/_config.py
    title: "BuildConfig and BuildEntryConfig"
  - id: src-build-spa
    resource: src/py/vertebra/build/spa.py
    title: "Static SPA export pipeline"
  - id: src-webmcp
    resource: src/ts/vertebra-client/src/webmcp.ts
    title: "TypeScript WebMCP registration and tool dispatch"
  - id: src-stores
    resource: src/py/vertebra/framework/stores.py
    title: "Framework key-value stores"
  - id: src-micro-bench
    resource: tools/benchmarks/micro.py
    title: "Python microbenchmark harness"
---

# Vertebra v0.11 Issues, Naming Sweep, Deslop & Performance

<!-- truth: start -->
- This specification delivers all 11 open GitHub issues (`#305` through `#315`) and the owner-approved clean-break domain naming sweep (`PY-07`).
- It also delivers native `SQLSpecPlugin`, 13 verified dead symbols removed across 11 cuts, polyglot anti-slop cleanup, `.agents/` validation fixes, and 14 benchmarked performance improvements (`perf-01` through `perf-14`).
- Clean-break domain naming leaves zero backward-compatibility aliases across Python, Rust, TypeScript, and `.pyi` stubs; `tools/scripts/review_setup/validator.py` enforces the expanded `PY-07` rules.
- `SQLSpecPlugin` ships natively for Vertebra in `src/py/vertebra/extensions/sqlspec/native.py` without requiring `litestar`. Litestar callers continue to use `create_sqlspec_plugin(..., framework="litestar")`.
- `src/py/vertebra/server/_webtransport.py` stays intact as a live HTTP/3 WebTransport handler while the 11 verified unused symbols are removed.
- `ch01-naming-sweep` runs first, followed by `ch02`, `ch03`, and `ch04` in parallel, then `ch05` after `ch01`, `ch02`, and `ch04`, and `ch06-performance-optimizations` last after `ch01` through `ch05`.
- Deferring eager imports in `stores.py` and `_app.py` cuts `from vertebra import Vertebra, get` startup latency from `1,085.5ms` to under `150ms`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Application developers gain passwordless passkey signup (`#305`), rotating JWT refresh tokens with cookie or Bearer authentication (`#306`), and native `SQLSpecPlugin` without installing Litestar (`#307`). They also gain mounted sub-apps and WebSockets in `SyncTestClient` and `AsyncTestClient` (`#315`), `StaticFilesPlugin` and `SPAPlugin` with Rust offload (`#308`), per-viewer `LiveStateRoom` projections (`#309`), and custom `epoch_timeout_ms` in WASM `exports_mode` (`#311`). Frontend teams gain unified `frontend_root` resolution (`#314`), HTML shell templates (`#312`), Web Worker bundles (`#313`), and automatic WebMCP server confirmation handling (`#310`).

Maintainers and SDK users also get uniform domain-role names across Python, Rust, and TypeScript (`PY-07`). The release removes verified dead code, fixes `.agents/` validation, refreshes `0.11.0` bundle metadata, and ships 14 measured performance improvements (`perf-01` through `perf-14`). All seams and metrics come from the research dossier at commit `13bb251` [^src-research], aligned with repository guidelines [^src-guidelines], stack metadata [^src-tech-stack], workflow rules [^src-workflow], and the structural validator [^src-validator].

### Locked Scope Decisions

1. **Clean-break naming sweep**: Execute the full rename register across Python, Rust, TypeScript, `.pyi` stubs, and `PY-07` validation with zero compatibility aliases.
2. **Native `SQLSpecPlugin`**: Mirror `AlchemyPlugin` in `src/py/vertebra/extensions/sqlspec/native.py` and export it from `vertebra.extensions.sqlspec`, while `create_sqlspec_plugin(..., framework="litestar")` keeps Litestar wiring working.
3. **Preserve WebTransport**: Keep `src/py/vertebra/server/_webtransport.py` untouched because HTTP/3 WebTransport handlers depend on it.

## 2. Requirements, Concrete Contracts & Architecture

### Functional & Quality Requirements

- **REQ-01 (Domain Naming Sweep & PY-07 Validator — `ch01-naming-sweep`)**: Rename every symbol in the `PY-14` Clean-Break Rename Register across Python, Rust, TypeScript, `.pyi` stubs, tests, and docs with zero `X = Y` aliases. Extend `tools/scripts/review_setup/validator.py` [^src-validator] to reject `Shm*`/`SHM*` public classes, `ZeroCopy*`, `*_vtb`, `AsyncAdapt_vertebra_*`, and `py_*` on extension stubs.
- **REQ-02 (Issue `#305` — Passwordless First-Time Passkey Signup — `ch02-auth-security-sqlspec`)**: In `src/py/vertebra/framework/auth/passkeys.py` [^src-passkeys], extend `_Operation` to include `"signup"` and add `PasskeySignupResult(msgspec.Struct, frozen=True, gc=False, kw_only=True)` carrying `principal` and `credential`. Add `begin_signup` and `finish_signup` on `PasskeyService`, plus `bind_user_handle` on `PasskeyStore` and `MemoryPasskeyStore`. Consume the challenge once before attestation checks, verify attestation before invoking `create_account`, reject duplicate `credential_id` without orphan accounts, and record `"signup_options"` and `"signup_verify"` telemetry.
- **REQ-03 (Issue `#306` — JWT Refresh-Token Rotation & Dual Cookie/Bearer Auth — `ch02-auth-security-sqlspec`)**: Add `src/py/vertebra/framework/security/refresh_tokens.py` storing SHA-256 digests only. Track `family_id`, `subject`, `tenant_id`, `security_epoch`, `expires_at`, `rotated_at`, `revoked_at`, and `replaced_by_id`. Implement single-use rotation that revokes the full `family_id` (plus optional `SecurityEpochStore` bump) on replay across `MemoryRefreshTokenStore`, `KVRefreshTokenStore`, and `SQLSpecRefreshTokenStore`. Extend `LocalAccessTokenIssuer` [^src-local-auth] to issue tokens from a `Principal` or explicit claims. Add cookie-capable JWT auth in `SecurityPlugin` [^src-security-plugin] with CSRF checks on unsafe browser requests while keeping pure Bearer clients exempt. Validate `__Host-` cookie rules, redact raw tokens in `__repr__`, flush `SET_COOKIES_STATE_KEY`, and show cookie/Bearer metadata in `vtb security routes`.
- **REQ-04 (Issue `#307` — Native `SQLSpecPlugin` Without Litestar — `ch02-auth-security-sqlspec`)**: Implement `SQLSpecPlugin(InitPlugin, CLIPlugin)` in `src/py/vertebra/extensions/sqlspec/native.py` and CLI registration in `src/py/vertebra/extensions/sqlspec/cli.py`, following `AlchemyPlugin` [^src-alchemy-native]. Export native `SQLSpecPlugin` from `vertebra.extensions.sqlspec` with zero `litestar` imports and add `framework: Literal["vertebra", "litestar"] = "litestar"` to `create_sqlspec_plugin` [^src-sqlspec-plugin]. Accept one or more SQLSpec configs or a `SQLSpec` container, and register pools in `app.state` alongside request-scoped DI v3 providers. Finalize transactions across `before_send`, `on_direct_submit`, `after_exception`, and request DI teardown. Close pools on `on_shutdown` and keep `vertebra.db` free of `vertebra.framework` imports.
- **REQ-05 (Issue `#315` — Test Client Mounts & WebSocket Upgrades — `ch03-testing-static-live-wasm`)**: Update `SyncTestClient` and `AsyncTestClient` [^src-test-client] to dispatch `app.mounts` [^src-app] using longest segment-boundary prefix matching and ASGI `root_path` stripping. Resolve nested `Vertebra` and lazy mounts via `resolve_mount_target`, run mount lifespans when `run_lifespan=True`, and forward cookies. Add `websocket_connect(...)` returning `SyncWebSocketTestSession` and `AsyncWebSocketTestSession` with text, bytes, JSON, subprotocol, close-code (`4401`, `4403`, `1013`), and HTTP denial handling.
- **REQ-06 (Issue `#308` — Native `StaticFilesPlugin` & `SPAPlugin` — `ch03-testing-static-live-wasm`)**: Add `src/py/vertebra/framework/static.py` exporting `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin`, lazily re-exported from `vertebra.framework`. Add `static_mounts` to `AppConfig` and emit them from `Vertebra.build_offload_plan()` [^src-app]. Add segment-boundary `exclude_prefixes` across Python handlers, `StaticMountOffloadSpec`, and Rust `StaticMountConfig`, `StaticAssetMount`, and `try_intercept_static_mounts` without registering a Python catch-all that shadows Rust SPA fallback. Block `tauri.conf.json`, `.vertebra/` subpaths, traversal, and symlink escapes in Python and Rust. Serve `.wasm` as `application/wasm`, negotiate `.zst` > `.br` > `.gz` with `Vary: Accept-Encoding`, apply immutable caching to fingerprinted assets, and support `AssetManifest` shells with `EarlyHintsSpec` and CSP nonces.
- **REQ-07 (Issue `#309` — Per-Viewer `LiveStateRoom` Projection & Redaction — `ch03-testing-static-live-wasm`)**: Add optional `project_snapshot`, `project_delta`, and `viewer_key` parameters on `LiveStateRoom` [^src-live] plus `encode_sync_response(principal=None)`, `handle_client_frame(raw_bytes, *, principal=None)`, and viewer attach/detach hooks across `LiveStateTicketMount` [^src-realtime-auth]. Preserve the unchanged single-encode shared-topic path when no projector is configured. When configured, route sockets to per-viewer or visibility-group topics, project snapshots and deltas (`FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, `BATCH_PATCH`), suppress `None` deltas, and keep permission revocation intact.
- **REQ-08 (Issue `#311` — Custom `epoch_timeout_ms` in `WASMPluginHost` `exports_mode` — `ch03-testing-static-live-wasm`)**: Allow positive custom `epoch_timeout_ms` values in `WASMPluginHost` [^src-wasm] when `exports_mode=True`. Keep security-widening fields (`allow_network=True`, `allowed_preopen_dirs`, `env_vars`) fail-closed and keep real `wasmtime` epoch validation unchanged.
- **REQ-09 (Issue `#314` — Unified `frontend_root` in Build Pipeline — `ch04-build-pipeline-and-webmcp`)**: Add `frontend_root: str = "."` to `BuildConfig` [^src-build-config], accepting TOML keys `frontend_root`, `frontend-root`, `js_dir`, `js-dir`, and `[tool.vertebra.js].dir` with shared path-resolution and escape checks. Anchor `package.json`, `node_modules/`, lockfiles, default `public/`, default `tsconfig.json`, and JS test discovery at `frontend_root`, while anchoring `outdir`, `.vertebra/`, and `tauri.*` at `project_dir` across `spa.py` [^src-build-spa], `tauri.py`, `_orchestrator.py`, `_npm.py`, `_typecheck.py`, `_test_runner.py`, `_executor.py`, `cli/js.py`, and `cli/doctor.py`.
- **REQ-10 (Issue `#312` — Customizable HTML Shell Template — `ch04-build-pipeline-and-webmcp`)**: Add `title: str = "Vertebra"`, `root_id: str = "app"`, and `html_template: str | None = None` to `BuildConfig` [^src-build-config]. Render custom templates in `spa.py` [^src-build-spa] by injecting `vertebra-config.js`, SRI asset tags, and optional dev HMR before case-insensitive `</head>` (raising `ValueError` if absent), and render the default shell with escaped `title` and validated `root_id`.
- **REQ-11 (Issue `#313` — Dedicated Web Worker Entry Target — `ch04-build-pipeline-and-webmcp`)**: Extend `EntryTarget` to `Literal["browser", "service-worker", "worker"]` in Python (`src/py/vertebra/build/_config.py`) and Rust (`src/rs/vertebra-bundler/src/config.rs`, `bundler.rs`). Bundle dedicated ESM workers with `.wasm` loader and `new Worker(new URL(..., import.meta.url))` support in `spa.py`, exclude workers from `index.html`, record hashes and SRI in `manifest.json`, include precompression and ownership metadata, and align with `CrossOriginIsolationPolicy.worker_paths`.
- **REQ-12 (Issue `#310` — WebMCP Server Confirmation Loop & Bundle Sync — `ch04-build-pipeline-and-webmcp`)**: Add `meta?: JsonObject` to `MCPCallOptions` (`mcp_protocol.ts`, `mcp.ts`) and add `confirmationEndpoint`, `confirmationMode`, `csrf`, and `approveConfirmation` to `RegisterWebMCPOptions` (`webmcp.ts`) [^src-webmcp]. Handle JSON-RPC `-32003` challenges via `onConfirm`, CSRF-protected `POST` decision, and one retry carrying `_meta["vertebra/confirmationToken"]` without double prompts or infinite loops. Fix cross-realm `AbortSignal` and `Request` checks in `webmcp.ts` and `csrf.ts`, add `./csrf` to `_FALLBACK_CLIENT_SUBPATHS`, and sync `src/py/vertebra/server/_js/bundle/` with `make ts-build`.
- **REQ-13 (Verified Dead Code Removal — `ch05-dead-code-deslop-and-hygiene`)**: Delete 13 verified dead symbols across 11 cuts while preserving `src/py/vertebra/server/_webtransport.py`. Remove Python `ServerSideSessionMiddleware._verify_cookie` and `ONEFILE_TRAILER_STRUCT`. Remove Rust `db_exception_types`, `build_script_exec_args`, `handle_h3_request`, `write_set_begin` and `read_set_begin` on `BinaryWriter` and `BinaryReader`, `with_columns` on `UpstreamRowStream`, `bulk_load_batches`, `raw_bson_ref_to_py`, `bson_to_py`, `open_sybase_shm_writer`, and `packet_stream_mut` on `TokenStreamReader`.
- **REQ-14 (Polyglot Anti-Slop & Test Hygiene — `ch05-dead-code-deslop-and-hygiene`)**: Convert `HostBindingSpec`, `ReturningStatement`, `WriteThenSelectStatements`, and `WriteStatement` from `@dataclass` to frozen `msgspec.Struct`. Keep `AsyncAlchemyConfig` and `SyncAlchemyConfig` as `@dataclass`. Remove internal `getattr`/`hasattr` probing in `QueueService`, `sqlspec/_driver/base.py`, and `_BaseProxyConfig`, and fold single-class `_helper` functions onto owning classes in `agent/a2a/{sdk,service}.py` and touched modules. Replace production `.unwrap()` and `.expect()` in `vertebra-http/src/{main,hmr}.rs` and `vertebra-databricks/src/arrow_rows.rs` with typed errors. Guard 8 `console.log` calls in `src/ts/vertebra-client/src/{hmr,vite}/index.ts` behind a debug option. Replace hollow mocks and private test hooks in `test_watch.py`, `test_autowire.py`, and `test_queues.py`, and convert literal `for`-loop tests to `@pytest.mark.parametrize` in `test_a2a_http_bindings.py`, `test_skills.py`, `test_tasks.py`, and `test_routes.py`.
- **REQ-15 (Workspace `.agents/` Validation & Doc Drift Sync — `ch05-dead-code-deslop-and-hygiene`)**: Fix all 32 workspace validation errors in `.agents/agents/*.md` and `areas.toml` by removing `code_search` and switching `##` headings to `#`. Resolve `GITAI_FP_SEQUENCE` in `false-positive-suppressions.md` while keeping `make review-check` green. Update `.agents/bundles/product/tech-stack.md` [^src-tech-stack] and `.agents/bundles/knowledge/workflow.md` [^src-workflow] to `0.11.0`, 21 Rust crates, and 17 PyO3 extensions.
- **REQ-16 (Python Import Startup Optimization — `perf-02` — `ch06-performance-optimizations`)**: Defer eager `litestar.stores.base` (`953ms`), Redis/Valkey config (`35ms`), and server-adapter (`76ms`) imports in `stores.py` [^src-stores] and `_app.py` [^src-app]. Verify `from vertebra import Vertebra, get` drops from `1,085.5ms` to under `150ms` via `tools/benchmarks/micro.py` [^src-micro-bench].
- **REQ-17 (Python & TypeScript Hot-Path Optimizations — `ch06-performance-optimizations`)**: Implement direct header and positional parameter extraction (`perf-06`), compiled worker middleware caching (`perf-07`), and lock-free serializer cache reads with cached custom encoders (`perf-08`). Add lazy `DIContext` fields, `__slots__` on `LiveState` and `State`, and `gc=False` strictly on verified acyclic scalar or tuple frozen structs (`perf-10`). Switch `_memory.py` to `Lock`, in-place overwrite, and conditional clock skipping (`perf-11`). Pre-parse client URLs, cut per-request allocations, and batch `LiveStateClient` clones in TypeScript (`perf-14`).
- **REQ-18 (Rust HTTP/SHM & PyO3 FFI Optimizations — `ch06-performance-optimizations`)**: Preserve `ShmDispatchScratch.components` capacity (`perf-01`) and return `Option` without `PyKeyError` allocations or extra copies in `Headers` (`perf-03`). Fast-path `msgspec.Struct` before `hasattr` checks in ASGI finalize (`perf-04`) and use single-pass ASGI scope and WSGI environ operations (`perf-05`). Hoist SHM response locking and try lock-free `LeaseBroker` checkout (`perf-09`). Tune `RequestBatcher` yields, static cache `PathBuf` clones, and stack `itoa_buf` in `SseHub` (`perf-12`), and attach async error metadata lazily with cached `_get_running_loop` (`perf-13`).

### Public-Surface Change & Rename Register (PY-14)

#### Clean-Break Renames (`ch01-naming-sweep`, Zero Aliases)

| Group | Current Symbol(s) | Target Symbol(s) | Primary Seam(s) |
| :--- | :--- | :--- | :--- |
| SHM rings & cache (Rust/stub) | `ShmCache`, `ShmCacheStats`, `ShmQueueRing`, `SpanRing` | `SharedCache`, `SharedCacheStats`, `SharedQueue`, `SpanBuffer` | `src/rs/vertebra-py/src/{broker,queue_ring,telemetry}.rs`, `src/py/vertebra/_vertebra.pyi` |
| SHM backends & brokers | `SHMQueueBackend`, `SHMQueueBackendConfig`, `SHMExecutionBackend`, `_SHMQueueBackendImpl`, `_SHMExecutionBackendImpl`, `_BaseShmBackend`, `_SyncShmBackend`, `_AsyncShmBackend`, `SyncSHMSessionBroker`, `AsyncSHMSessionBroker`, `_BaseSHMSessionBroker`, `SyncSHMBrokerTransport`, `AsyncSHMBrokerTransport`, `_BaseSHMBrokerTransport` | `SharedQueueBackend`, `SharedQueueBackendConfig`, `SharedExecutionBackend`, `_SharedQueueBackendImpl`, `_SharedExecutionBackendImpl`, `_BaseSharedBackend`, `_SyncSharedBackend`, `_AsyncSharedBackend`, `SyncSessionBroker`, `AsyncSessionBroker`, `_BaseSessionBroker`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `_BaseBrokerTransport` | `framework/queues/backends.py`, `cache/_backends.py`, `extensions/alchemy/broker.py`, `extensions/broker/transport.py`, `extensions/litestar/queues/shm_backend.py` |
| Dispatch & codec internals | `FastPath` (all 5 frameworks), `AsgiFastPathBase`, `WsgiFastPathBase`, `FastPathProvider`, `_LazyFastPathProvider`, `DirectPlan`, `ZeroCopyServiceMixin`, `ZeroCopyCodecRegistry`, `TypeAdapterPlan`, `PushdownEmbedder`, `JSONRPCFrameAccelerator`, `IsolatedDeclarationsGenerator`, `ArrowStreamCapsuleProxy`, `ArrowArrayCapsuleProxy`, `ThreadOffloadAsyncDatabaseDriver`, `ObjectStoreLitestarStore`, `_ObjectStoreLitestarStoreImpl`, `StaticEmbedderCore`, `BaseModelStub` | `DirectRouteDispatcher`, `AsgiDirectRouteBase`, `WsgiDirectRouteBase`, `RouteDispatchProvider`, `_LazyRouteDispatchProvider`, `CompiledHandlerPlan`, `SchemaServiceMixin`, `TypeCodecRegistry`, `TypeCodecPlan`, `DatabaseEmbedder`, `JSONRPCFrameClassifier`, `TypeDeclarationGenerator`, `ArrowStreamView`, `ArrowArrayView`, `DelegatedAsyncDatabaseDriver`, `ObjectKVStore`, `_ObjectKVStoreImpl`, `StaticTextEmbedder`, `_FallbackBaseModel` | `extensions/{litestar,django,fastapi,flask,starlette,_web}/fastpath*.py`, `server/_fastpath_core.py`, `extensions/alchemy/cache.py`, `utils/serializers/_zero_copy.py`, `embeddings/_pushdown.py`, `extensions/litestar/{mcp/accelerator,store}.py`, `src/rs/vertebra-bundler/src/declarations.rs`, `db/driver/{_gcp,_async}.py`, `src/rs/vertebra-py/src/vector.rs`, `_typing.py` |
| `Msgspec*` codec prefixes | `MsgspecJSONRenderer`, `MsgspecJSONParser`, `NinjaMsgspecRenderer`, `NinjaMsgspecParser`, `MsgspecView`, `MsgspecJSONResponse`, `_MsgspecJSONResponseImpl`, `MsgspecJSONProvider`, `_MsgspecJSONProviderMixin`, `MsgspecJSON` | `JSONRenderer`, `JSONParser`, `NinjaJSONRenderer`, `NinjaJSONParser`, `StructuredView`, `JSONResponse`, `_JSONResponseImpl`, `JSONProvider`, `_JSONProviderMixin`, `StructuredJSON` | `extensions/django/{drf,ninja,fastpath}.py`, `extensions/{fastapi,starlette}/responses.py`, `extensions/flask/json_provider.py`, `extensions/sqlalchemy/types.py` |
| Brand, `Native*`, `Shim`, `Rust*`, `Py*` | `MSExecutionContext_vtb`, `OracleExecutionContext_vtb`, `AsyncAdapt_vertebra_cursor`, `AsyncAdapt_vertebra_ss_cursor`, `AsyncAdapt_vertebra_connection`, `BigQueryConnectionShim`, `SpannerConnectionShim`, `NativeOracleConfig`, `_RustTaskCanceller`, `_RustCustomTaskCanceller`, `_RustCompletionDrainer`, `PySourceWatcher`, 13 `py_*` functions in `_storage` (`py_chunk_r2_uniform_parts`..`py_verify_s3_v4_url`), `_NativeStream`, `_NativeResponse`, `_NativeTransport`, `_NativeSyncCursorContext`, `_NativeAsyncCursorContext`, `_VertebraSyncRowSource`, `_VertebraAsyncRowSource`, `_DatabricksNativeModule`, `_MongoDBNativeModule`, `_OracleNativePoolShape`, `_PySchemaDigestCache`, `_PooledSyncPipelineLease`, `_PooledAsyncPipelineLease`, `_RespTokenDoneCallback`, `PgLoopDetachSignal` | `MSSQLExecutionContext`, `OracleExecutionContext`, `SQLAlchemyAsyncCursor`, `SQLAlchemyAsyncStreamingCursor`, `SQLAlchemyAsyncConnection`, `BigQueryConnection`, `SpannerConnection`, `OracleClientConfig`, `_TaskCanceller`, `_CustomTaskCanceller`, `_CompletionDrainer`, `SourceWatcherHandle`, unprefixed functions (`chunk_r2_uniform_parts`..`verify_s3_v4_url`), `_ResponseByteStream`, `_HttpClientResponse`, `_HttpClientTransport`, `_DriverSyncCursorContext`, `_DriverAsyncCursorContext`, `_DriverSyncRowSource`, `_DriverAsyncRowSource`, `_DatabricksModule`, `_MongoDBModule`, `_OraclePoolShape`, `_FallbackSchemaDigestCache`, `_SyncPipelineLease`, `_AsyncPipelineLease`, `_TokenDoneCallback`, `_PgLoopDetachSignal` | `extensions/sqlalchemy/`, `extensions/sqlspec/`, `extensions/litestar/email/backend.py`, `agent/{mcp/stdio_bridge,core/schema}.py`, `db/adapters/`, `src/py/vertebra/_storage.pyi`, `src/rs/vertebra-{oracle,core,bundler,storage,resp,postgres}/` |
| Sync/Async & sibling symmetry | `TestClient`, `PasskeyMemoryStore`, `StoreRateLimiter`, `CacheSessionStore`, `MCPContinuationStore`, `SkillSource`, `_BaseRESPStreamAdapter`, `_RedisStreamAdapter`, `_ValkeyStreamAdapter`, `AlchemyAsyncConfig`, `AlchemySyncConfig`, `SQLAlchemyAsyncDBAPI`, `PostgresChangeSource`, `ChangeFeedSyncEventBackend`, `ChangeFeedAsyncEventBackend`, `SyncPipelineClientProtocol`, `AsyncPipelineClientProtocol` | `SyncTestClient`, `MemoryPasskeyStore`, `KVRateLimitStore`, `KVSessionStore`, `SyncMCPContinuationStore`, `SyncSkillSource`, `_BaseAsyncRESPStreamAdapter`, `_AsyncRedisStreamAdapter`, `_AsyncValkeyStreamAdapter`, `AsyncAlchemyConfig`, `SyncAlchemyConfig`, `AsyncSQLAlchemyDBAPI`, `AsyncPostgresChangeStreamSource`, `ChangeFeedSyncEventsBackend`, `ChangeFeedAsyncEventsBackend`, `SyncPostgresPipelineClientProtocol`, `AsyncPostgresPipelineClientProtocol` | `testing/_client.py`, `framework/auth/passkeys.py`, `framework/security/rate_limit.py`, `agent/{sessions,mcp/mrtr,mcp/skills}.py`, `framework/queues/{_resp,redis,valkey}.py`, `extensions/alchemy/config.py`, `extensions/sqlalchemy/async_adapter.py`, `db/adapters/postgres/{change_stream,pipeline}.py`, `extensions/sqlspec/events.py` |
| Acronym casing (Python/Rust) | `ProviderHTTPError`, `Db2Config`, `Db2Core`, 10 `_db2.pyi` `SyncDb2*`/`AsyncDb2*` classes, `ParsedPostgresDsn`, `OracleDrcpConfig`, `SqlPostgresCheckpointStore`, `PgJson`, `DbRpcHeader`, `DbRpcOp`, `DbRpcRequest`, `DbRpcResponse`, `BrokerRpcRequest`, `BrokerRpcResponse`, `Resp3Error`, `Resp3Parser`, `AwsRdsDialer`, `AwsAuroraDsqlDialer`, `AwsSigV4`, `AwsCredentials`, `SyncAwsRdsDialer`, `AsyncAwsRdsDialer`, `_BaseAwsRdsDialer`, `SyncAwsAuroraDsqlDialer`, `AsyncAwsAuroraDsqlDialer`, `_BaseAwsAuroraDsqlDialer`, `AwsRdsIamTokenProvider`, `AwsAuroraDsqlIamTokenProvider`, `_BaseAwsSigV4TokenProvider`, `_ResolvedAwsCredentials`, `OrdsEndpointSpec`, `OrdsTransportProtocol`, `OrdsMcpSynthesizer`, `DualityViewMcpHandler` | `ProviderHttpError`, `DB2Config`, `DB2Core`, 10 `SyncDB2*`/`AsyncDB2*` classes, `ParsedPostgresDSN`, `OracleDRCPConfig`, `SQLPostgresCheckpointStore`, `PgJSON`, `DBRPCHeader`, `DBRPCOp`, `DBRPCRequest`, `DBRPCResponse`, `BrokerRPCRequest`, `BrokerRPCResponse`, `RESP3Error`, `RESP3Parser`, `AWSRDSDialer`, `AWSAuroraDSQLDialer`, `AWSSigV4`, `AWSCredentials`, `SyncAWSRDSDialer`, `AsyncAWSRDSDialer`, `_BaseAWSRDSDialer`, `SyncAWSAuroraDSQLDialer`, `AsyncAWSAuroraDSQLDialer`, `_BaseAWSAuroraDSQLDialer`, `AWSRDSIAMTokenProvider`, `AWSAuroraDSQLIAMTokenProvider`, `_BaseAWSSigV4TokenProvider`, `_ResolvedAWSCredentials`, `ORDSEndpointSpec`, `ORDSTransportProtocol`, `ORDSMCPSynthesizer`, `DualityViewMCPHandler` | `src/rs/vertebra-py/src/{errors,http_client,db/dialers}.rs`, `src/py/vertebra/{_vertebra,_db2}.pyi`, `db/adapters/{db2,oracle,postgres,valkey}/`, `db/dialer/aws.py`, `db/driver/{_aws_auth,_resp}.py`, `agent/providers/bedrock.py`, `extensions/{broker/dbrpc,sqlspec/provider/rpc,apex/openapi}.py` |
| TypeScript SDK acronym parity | `McpClient`, `McpClientError`, `McpInputPending`, `McpCallOptions`, `McpClientOptions`, `McpTask`, `McpCallback`, `McpInputHandler`, `McpInputMethod`, `McpMode`, `A2aClient`, `A2aClientOptions`, `A2aMessageInput`, `A2aMethod` | `MCPClient`, `MCPClientError`, `MCPInputPending`, `MCPCallOptions`, `MCPClientOptions`, `MCPTask`, `MCPCallback`, `MCPInputHandler`, `MCPInputMethod`, `MCPMode`, `A2AClient`, `A2AClientOptions`, `A2AMessageInput`, `A2AMethod` | `src/ts/vertebra-client/src/agent/{mcp,mcp_protocol,a2a,index}.ts`, `src/ts/vertebra-client/src/{index,webmcp}.ts` |

#### Public API Additions & Contract Changes (`ch02`–`ch04`, `PY-14`)

| Issue | Chapter | Surface Change | Primary Seam(s) |
| :--- | :--- | :--- | :--- |
| `#305` | `ch02-auth-security-sqlspec` | Add `PasskeySignupResult`, `PasskeyService.begin_signup`, `PasskeyService.finish_signup`, and `bind_user_handle` on `PasskeyStore` and `MemoryPasskeyStore`. | `src/py/vertebra/framework/auth/passkeys.py` |
| `#306` | `ch02-auth-security-sqlspec` | Add `vertebra.framework.security.refresh_tokens` exports, extend `LocalAccessTokenIssuer` for `Principal`/claims, add cookie JWT auth to `SecurityPlugin`, and expose auth modes in `vtb security routes`. | `framework/security/{refresh_tokens,plugin}.py`, `framework/auth/local.py`, `cli/security.py` |
| `#307` | `ch02-auth-security-sqlspec` | Export native `SQLSpecPlugin(InitPlugin, CLIPlugin)` from `vertebra.extensions.sqlspec`, add `extensions/sqlspec/cli.py`, and add `framework` parameter to `create_sqlspec_plugin`. | `extensions/sqlspec/{native,cli,plugin,__init__}.py` |
| `#315` | `ch03-testing-static-live-wasm` | Add mount dispatch, mount lifespans, `websocket_connect`, `SyncWebSocketTestSession`, and `AsyncWebSocketTestSession` to `SyncTestClient` and `AsyncTestClient`. | `src/py/vertebra/testing/_client.py`, `testing/__init__.py` |
| `#308` | `ch03-testing-static-live-wasm` | Add `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, `SPAPlugin`, `AppConfig.static_mounts`, and `exclude_prefixes` across Python and Rust static offload. | `framework/{static,_config,_app,__init__}.py`, `server/_offload.py`, `src/rs/vertebra-http/src/{config,assets}.rs` |
| `#309` | `ch03-testing-static-live-wasm` | Add `project_snapshot`, `project_delta`, `viewer_key`, `principal` parameters, and per-viewer topic routing on `LiveStateRoom` and `LiveStateTicketMount`. | `framework/{live,realtime_auth}.py` |
| `#311` | `ch03-testing-static-live-wasm` | Accept positive custom `epoch_timeout_ms` in `WASMPluginHost` when `exports_mode=True`. | `src/py/vertebra/wasm/__init__.py` |
| `#314` | `ch04-build-pipeline-and-webmcp` | Add `BuildConfig.frontend_root` (TOML keys `frontend_root`, `frontend-root`, `js_dir`, `js-dir`, `[tool.vertebra.js].dir`) across build and CLI modules. | `build/{_config,spa,tauri,_orchestrator,_npm,_typecheck,_test_runner,_executor}.py`, `cli/{js,doctor}.py` |
| `#312` | `ch04-build-pipeline-and-webmcp` | Add `BuildConfig.title`, `BuildConfig.root_id`, and `BuildConfig.html_template` with `</head>` injection validation. | `build/{_config,spa}.py` |
| `#313` | `ch04-build-pipeline-and-webmcp` | Extend `EntryTarget` with `"worker"` in Python and Rust `vertebra-bundler` with ESM worker emission and manifest SRI tracking. | `build/{_config,spa}.py`, `src/rs/vertebra-bundler/src/{config,bundler}.rs` |
| `#310` | `ch04-build-pipeline-and-webmcp` | Add `MCPCallOptions.meta`, WebMCP confirmation options, cross-realm `AbortSignal`/`Request` fixes, `./csrf` fallback subpath, and synced JS bundle. | `src/ts/vertebra-client/src/{webmcp,csrf,agent/mcp,agent/mcp_protocol}.ts`, `build/_import_map.py` |

### Non-Goals / Out-of-Scope

- Do not keep `X = Y` compatibility aliases or deprecation shims for any renamed symbol.
- Do not remove `src/py/vertebra/server/_webtransport.py`.
- Do not convert `AsyncAlchemyConfig` or `SyncAlchemyConfig` away from `@dataclass` because upstream `advanced_alchemy` requires dataclass bases.
- Do not remove Litestar support from `create_sqlspec_plugin(..., framework="litestar")`.
- Do not add new third-party runtime dependencies or expand optimization scope beyond `perf-01` through `perf-14`.
- Do not commit to `main`, push branches, or create, move, or delete Git tags.

### Failure Modes / Invariants

- **Zero-alias clean break**: Renaming across Python, Rust `#[pyclass]`/`#[pyfunction]`, `.pyi` stubs, and TypeScript must finish in `ch01-naming-sweep` before downstream chapters start so `make stubtest` and `make review-check` stay green.
- **Polyglot rebuild discipline**: Any Rust edit requires rebuilding touched PyO3 extensions via `make dev` or `make dev-ext` before running `pytest`, `pyright`, or `mypy.stubtest` [^src-workflow].
- **Security fail-closed checks**: Passkey signup consumes challenges once and verifies attestation before calling `create_account`. Refresh rotation stores SHA-256 digests only and revokes the full family on reuse. Static handlers block `tauri.conf.json`, `.vertebra/`, traversal, and symlink escapes in Python and Rust. `WASMPluginHost` stays fail-closed for `allow_network`, `allowed_preopen_dirs`, and `env_vars`, and cookie JWT auth enforces CSRF on unsafe mutations while leaving Bearer clients exempt.
- **Import boundaries & unprojected fast path**: `vertebra.db` must import nothing from `vertebra.framework`. `vertebra.extensions.sqlspec.native` must import nothing from `litestar`, and unprojected `LiveStateRoom` keeps its single-encode shared-topic path unchanged.
- **SHM & free-threaded safety**: Parallel chapter checks run targeted `cargo test -p <crate>` commands instead of `make rs-test` so `/dev/shm/*vertebra*` files stay intact across workers. Serializer and cache optimizations must remain safe under Python `3.14t` and `3.15t`.
- **Boundary-only validation**: Validate untrusted inputs at public, wire, FFI, and optional-import boundaries only. Redundant internal checks fail `make lint-all` [^src-guidelines].

## 3. Documentation & OKF Knowledge Plan

- **Workspace & Bundle Drift (`ch05-dead-code-deslop-and-hygiene`)**: Update `.agents/bundles/product/tech-stack.md` [^src-tech-stack] and `.agents/bundles/knowledge/workflow.md` [^src-workflow] to `0.11.0`, 21 Rust crates, and 17 PyO3 extensions. Fix `.agents/agents/*.md`, `.agents/skills/review-core/references/areas.toml`, and `false-positive-suppressions.md` so both `bb validate` and `make review-check` exit cleanly.
- **API & Guide Docs (`ch01`–`ch04`, `ch06`)**: Update `docs/` pages, code examples, and matching `.agents/bundles/knowledge/**` chapters as each chapter lands. Cover renamed symbols (`ch01`), passkeys, refresh tokens, and native `SQLSpecPlugin` (`ch02`), static/SPA plugins, `LiveStateRoom` projection, and test client upgrades (`ch03`), build options, workers, and WebMCP confirmation (`ch04`), and benchmarks (`ch06`).
- **Docs Verification**: Run `make docs` at final verification to confirm `.pyi` docstring checks, diagrams, CLI docs, and Zensical site builds.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Chapter | Planned Deliverable Scope | Primary Seam(s) | Verification Strategy |
| :--- | :--- | :--- | :--- | :--- |
| `REQ-01` | `ch01-naming-sweep` | Clean-break renames across Python, Rust, TypeScript, stubs, and `PY-07` validator | `tools/scripts/review_setup/validator.py`, `src/py/vertebra/**`, `src/rs/**`, `src/ts/vertebra-client/**` | `static_validation`, `characterization` |
| `REQ-02` | `ch02-auth-security-sqlspec` | Issue `#305` passwordless passkey signup and user-handle binding | `src/py/vertebra/framework/auth/passkeys.py` | `behavior_tdd` |
| `REQ-03` | `ch02-auth-security-sqlspec` | Issue `#306` refresh-token rotation and dual cookie/Bearer JWT auth | `framework/security/{refresh_tokens,plugin}.py`, `framework/auth/local.py`, `cli/security.py` | `behavior_tdd`, `integration_acceptance` |
| `REQ-04` | `ch02-auth-security-sqlspec` | Issue `#307` native `SQLSpecPlugin` and CLI without `litestar` | `extensions/sqlspec/{native,cli,plugin,__init__}.py` | `behavior_tdd`, `integration_acceptance` |
| `REQ-05` | `ch03-testing-static-live-wasm` | Issue `#315` test client mounts, lifespans, and WebSocket sessions | `src/py/vertebra/testing/_client.py` | `behavior_tdd`, `integration_acceptance` |
| `REQ-06` | `ch03-testing-static-live-wasm` | Issue `#308` `StaticFilesPlugin`, `SPAPlugin`, and Rust offload parity | `framework/{static,_config,_app}.py`, `server/_offload.py`, `src/rs/vertebra-http/src/{config,assets}.rs` | `behavior_tdd`, `integration_acceptance` |
| `REQ-07` | `ch03-testing-static-live-wasm` | Issue `#309` per-viewer `LiveStateRoom` snapshot and delta projection | `framework/{live,realtime_auth}.py` | `behavior_tdd` |
| `REQ-08` | `ch03-testing-static-live-wasm` | Issue `#311` custom `epoch_timeout_ms` in WASM `exports_mode` | `src/py/vertebra/wasm/__init__.py` | `regression_tdd` |
| `REQ-09` | `ch04-build-pipeline-and-webmcp` | Issue `#314` unified `frontend_root` across build pipeline and CLI | `build/{_config,spa,tauri,_orchestrator,_npm,_typecheck,_test_runner,_executor}.py`, `cli/{js,doctor}.py` | `behavior_tdd` |
| `REQ-10` | `ch04-build-pipeline-and-webmcp` | Issue `#312` `title`, `root_id`, and `html_template` rendering | `build/{_config,spa}.py` | `behavior_tdd` |
| `REQ-11` | `ch04-build-pipeline-and-webmcp` | Issue `#313` dedicated `"worker"` target in Python and Rust bundler | `build/{_config,spa}.py`, `src/rs/vertebra-bundler/src/{config,bundler}.rs` | `behavior_tdd`, `integration_acceptance` |
| `REQ-12` | `ch04-build-pipeline-and-webmcp` | Issue `#310` WebMCP `-32003` confirmation loop, cross-realm fixes, and bundle sync | `src/ts/vertebra-client/src/{webmcp,csrf,agent/*}.ts`, `build/_import_map.py` | `behavior_tdd`, `integration_acceptance` |
| `REQ-13` | `ch05-dead-code-deslop-and-hygiene` | Removal of 13 verified dead symbols across 11 cuts while preserving `_webtransport.py` | `framework/sessions.py`, `build/packaging/onefile.py`, `src/rs/vertebra-{py,resp,http,databricks,db2,mssql,mongodb,sybase}/` | `characterization`, `static_validation` |
| `REQ-14` | `ch05-dead-code-deslop-and-hygiene` | Struct conversions, `getattr` removal, helper folding, Rust error handling, TS log guard, test hygiene | `extensions/{_web,sqlspec}/`, `framework/queues/service.py`, `agent/a2a/`, `src/rs/vertebra-{http,databricks}/`, `src/ts/vertebra-client/`, `src/py/tests/` | `characterization`, `static_validation` |
| `REQ-15` | `ch05-dead-code-deslop-and-hygiene` | `.agents/` validator error resolution and `0.11.0` bundle metadata refresh | `.agents/agents/*.md`, `.agents/skills/review-core/references/`, `.agents/bundles/{product/tech-stack,knowledge/workflow}.md` | `documentation_validation`, `static_validation` |
| `REQ-16` | `ch06-performance-optimizations` | `perf-02` lazy imports cutting `from vertebra import Vertebra, get` below `150ms` | `src/py/vertebra/framework/{stores,_app}.py`, `tools/benchmarks/micro.py` | `behavior_tdd`, `characterization` |
| `REQ-17` | `ch06-performance-optimizations` | `perf-06`, `perf-07`, `perf-08`, `perf-10`, `perf-11`, `perf-14` Python and TS hot paths | `framework/{params/_request,_router,di/_context,live,security/_principal,queues/background,inertia/__init__}.py`, `server/{_args,_dispatch}.py`, `utils/serializers/`, `cache/_memory.py`, `src/ts/vertebra-client/src/{client/client,live/index}.ts` | `characterization`, `behavior_tdd` |
| `REQ-18` | `ch06-performance-optimizations` | `perf-01`, `perf-03`, `perf-04`, `perf-05`, `perf-09`, `perf-12`, `perf-13` Rust HTTP/SHM and PyO3 FFI | `src/rs/vertebra-http/src/{dispatcher/shm,batcher,assets,sse}.rs`, `src/rs/vertebra-py/src/{headers,request,transport,broker,asgi/*,wsgi/environ}.rs`, `server/_dispatch.py` | `characterization`, `behavior_tdd` |

## 5. Implementation Plan

### Chapter Dependency DAG & Execution Steps

1. **Step 1 (Foundation)**: `ch01-naming-sweep` runs first so every downstream feature, test, and optimization writes directly against final domain names.
2. **Step 2 (Parallel after `ch01-naming-sweep`)**: `ch02-auth-security-sqlspec`, `ch03-testing-static-live-wasm`, and `ch04-build-pipeline-and-webmcp` own separate module areas and execute concurrently.
3. **Step 3 (After `ch01`, `ch02`, `ch04`)**: `ch05-dead-code-deslop-and-hygiene` runs after `ch02` and `ch04` finish editing `sqlspec/plugin.py`, `test_driver.py`, and `@vertebra/client`, then runs `make ts-build` to sync `_js/bundle/`.
4. **Step 4 (Final after `ch01` through `ch05`)**: `ch06-performance-optimizations` tunes startup, Python/TS hot paths, Rust HTTP/SHM, and PyO3 FFI with before/after `micro.py` and Criterion baselines once all feature and cleanup edits settle.

### Chapter Checklist

- [x] ch01-naming-sweep — Clean-break domain naming sweep across Python, Rust, TypeScript, and PY-07 validator (chapters/ch01-naming-sweep/spec.md)
- [x] ch02-auth-security-sqlspec — Open issues #305 passkey signup, #306 JWT refresh rotation and dual cookie/bearer, and #307 native SQLSpecPlugin (chapters/ch02-auth-security-sqlspec/spec.md)
- [x] ch03-testing-static-live-wasm — Open issues #315 test client mounts and WebSockets, #308 StaticFilesPlugin and SPAPlugin, #309 LiveStateRoom projection, and #311 WASM exports timeout (chapters/ch03-testing-static-live-wasm/spec.md)
- [ ] ch04-build-pipeline-and-webmcp — Open issues #314 frontend_root, #312 HTML shell template, #313 Web Worker target, and #310 WebMCP server confirmation loop (chapters/ch04-build-pipeline-and-webmcp/spec.md)
- [ ] ch05-dead-code-deslop-and-hygiene — Dead code removal, Python/Rust/TS anti-slop cleanup, test hygiene, and .agents/OKF validation sync (chapters/ch05-dead-code-deslop-and-hygiene/spec.md)
- [ ] ch06-performance-optimizations — Benchmarked Python import-time, Python/TS hot-path, Rust HTTP/SHM, and PyO3 FFI performance improvements (chapters/ch06-performance-optimizations/spec.md)

### Verification Commands

Run targeted chapter checks after each chapter and reserve the full suite for final sign-off [^src-workflow].

Rebuild touched PyO3 extensions after Rust edits:

```bash
make dev-ext EXT=core
```

Run static checks, stub verification, and `.agents/` validation:

```bash
make lint-all && make review-check
```

Run focused Python, Rust, and TypeScript test suites:

```bash
uv run --no-sync pytest src/py/tests/unit/<area>/ -q --tb=short
cargo test --manifest-path src/rs/Cargo.toml -p <crate> -q
make ts-build && make ts-test
```

Measure Python startup and hot-path microbenchmarks during `ch06-performance-optimizations`:

```bash
uv run --no-sync python -m tools.benchmarks.micro
```

## 6. Current State & Remaining Plan Snapshot

- **Plan state**: `status: draft`, `state: planned`, `plan_revision: 2`, `plan_commit: 13bb251`.
- **Completed chapters**: `0` of `6`.
- **Remaining chapters**: `ch01-naming-sweep`, `ch02-auth-security-sqlspec`, `ch03-testing-static-live-wasm`, `ch04-build-pipeline-and-webmcp`, `ch05-dead-code-deslop-and-hygiene`, and `ch06-performance-optimizations`.
- **Next step**: Review and approve this specification, stamp `status: stable`, and run `/black_belt_studio:implement v011-issues-naming-cleanup-perf` starting at `ch01-naming-sweep`.

[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier.
[^src-guidelines]: `.agents/bundles/product/product-guidelines.md` — Vertebra Product and Engineering Guidelines.
[^src-tech-stack]: `.agents/bundles/product/tech-stack.md` — Vertebra Technology Stack.
[^src-workflow]: `.agents/bundles/knowledge/workflow.md` — Project Workflow.
[^src-validator]: `tools/scripts/review_setup/validator.py` — PY-07 naming and bundle structural validator.
[^src-passkeys]: `src/py/vertebra/framework/auth/passkeys.py` — PasskeyService and PasskeyMemoryStore.
[^src-local-auth]: `src/py/vertebra/framework/auth/local.py` — LocalAccessTokenIssuer and LocalAuthService.
[^src-security-plugin]: `src/py/vertebra/framework/security/plugin.py` — SecurityPlugin authentication and cookie hooks.
[^src-alchemy-native]: `src/py/vertebra/extensions/alchemy/native.py` — Native AlchemyPlugin blueprint.
[^src-sqlspec-plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec proxy configs and plugin factory.
[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra application class, mounts, and offload plan.
[^src-live]: `src/py/vertebra/framework/live.py` — LiveState and LiveStateRoom.
[^src-realtime-auth]: `src/py/vertebra/framework/realtime_auth.py` — LiveStateTicketMount and RoomSocket.
[^src-wasm]: `src/py/vertebra/wasm/__init__.py` — WASMPluginHost and WASMSandboxPolicy.
[^src-test-client]: `src/py/vertebra/testing/_client.py` — In-process test clients.
[^src-build-config]: `src/py/vertebra/build/_config.py` — BuildConfig and BuildEntryConfig.
[^src-build-spa]: `src/py/vertebra/build/spa.py` — Static SPA export pipeline.
[^src-webmcp]: `src/ts/vertebra-client/src/webmcp.ts` — TypeScript WebMCP registration and tool dispatch.
[^src-stores]: `src/py/vertebra/framework/stores.py` — Framework key-value stores.
[^src-micro-bench]: `tools/benchmarks/micro.py` — Python microbenchmark harness.
