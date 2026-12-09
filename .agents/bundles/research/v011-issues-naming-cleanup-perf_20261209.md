---
type: Research
title: "Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier"
description: "Verified codebase seams for GitHub issues #305-#315, exhaustive class naming audit across Python, Rust, and TypeScript, verified dead-code and anti-slop inventory, and benchmarked hot-path optimization opportunities."
status: stable
tags:
  - research
  - naming
  - performance
  - deslop
  - roadmap
generated:
  by: bb-scout
  at: "2026-12-09T15:15:00Z"
verified:
  - by: agent:coordinator
    at: "2026-12-09T15:15:00Z"
    commit: 13bb251d
sources:
  - id: src-product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Vertebra Product and Engineering Guidelines"
  - id: src-validator
    resource: tools/scripts/review_setup/validator.py
    title: "PY-07 naming and bundle structural validator"
  - id: src-passkeys
    resource: src/py/vertebra/framework/auth/passkeys.py
    title: "PasskeyService and PasskeyStore"
  - id: src-local-auth
    resource: src/py/vertebra/framework/auth/local.py
    title: "LocalAccessTokenIssuer and LocalAuthService"
  - id: src-revocation
    resource: src/py/vertebra/framework/security/revocation.py
    title: "AccessTokenRevocationStore and SecurityEpochStore"
  - id: src-security-plugin
    resource: src/py/vertebra/framework/security/plugin.py
    title: "SecurityPlugin authentication and cookie hooks"
  - id: src-alchemy-native
    resource: src/py/vertebra/extensions/alchemy/native.py
    title: "Native AlchemyPlugin blueprint"
  - id: src-sqlspec-plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec proxy configs and Litestar plugin loader"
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

# Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier

<!-- truth: start -->
- All 11 open GitHub issues (`#305` through `#315`) were verified against `HEAD` (`13bb251d`) with exact file seams, runtime constraints, and test targets.
- All 4,266 classes and types across Python (`2,516`), Rust (`1,566`, including `93` PyO3 classes), and TypeScript (`184`) were audited against clean-break domain naming (`PY-07`): zero `Oxc*`, `QuickJS*`, `Tokio*`, `Hyper*`, `Matchit*`, `Bun*`, `Tiberius*`, or `Rusqlite*` leaks exist; confirmed leaks concentrate in shared-memory (`Shm*`/`SHM*`), `ZeroCopy*`, `Msgspec*`, `FastPath`, `Pushdown*`, `*Shim`, `*_vtb`, `AsyncAdapt_vertebra_*`, `Native*`, `_Rust*`, `Py*`/`py_*`, `Sync*`/`Async*` asymmetry, and acronym casing drift.
- Owner-approved scope locks: maximum clean-break rename sweep (including `TestClient` -> `SyncTestClient`, `FastPath` -> `DirectRouteDispatcher`, `PushdownEmbedder` -> `DatabaseEmbedder`, `MsgspecJSON*` -> `JSON*`/`Structured*`, and TypeScript `MCPClient`/`A2AClient`), native `SQLSpecPlugin` mirroring `AlchemyPlugin` for issue `#307`, and spec-first review prior to code edits.
- 11 dead symbols (10 Rust functions/methods plus `ServerSideSessionMiddleware._verify_cookie` and `ONEFILE_TRAILER_STRUCT`) were verified via untruncated repo-wide search; `src/py/vertebra/server/_webtransport.py` is a live HTTP/3 WebTransport feature and is preserved.
- 14 concrete performance improvements cover Rust HTTP/SHM dispatch, PyO3 FFI allocations, Python request dispatch, serializers, cache, and TypeScript client hot paths. Deferring `953ms` of eager `litestar.stores.base` import cuts `from vertebra import Vertebra, get` startup latency from `1,085.5ms` to under `150ms`.
<!-- truth: end -->

## 1. Open GitHub Issues (`#305` through `#315`)

### Issue `#305` — Passwordless First-Time Passkey Signup

- **Verified state**: `src/py/vertebra/framework/auth/passkeys.py::PasskeyService.begin_registration` (lines 394-420) rejects callers without a truthy `principal.subject`. `PasskeyChallenge` (lines 133-146) already stores `subject: str | None` and `user_handle: bytes | None = None`. `_Operation` (line 658) only allows `"registration"` and `"authentication"`.
- **Target design**:
  - Extend `_Operation` to `Literal["registration", "authentication", "signup"]`.
  - Add `PasskeySignupResult(msgspec.Struct, frozen=True, gc=False, kw_only=True)` carrying `principal: Principal` and `credential: PasskeyCredential`.
  - Add `PasskeyService.begin_signup(self, origin: str, *, binding: str, user_name: str, display_name: str | None = None, tenant_id: str | None = None) -> PasskeyRegistrationStart` and `finish_signup(self, challenge_id: str, credential: PasskeyRegistrationCredential, *, binding: str, create_account: Callable[[bytes, PasskeyCredential], Awaitable[Principal] | Principal], tenant_id: str | None = None) -> PasskeySignupResult`.
  - Add `bind_user_handle(self, rp_id: str, tenant_id: str | None, subject: str, user_handle: bytes) -> None` on `PasskeyStore` and `MemoryPasskeyStore` (renamed from `PasskeyMemoryStore` in `ch01`) so later `begin_registration` calls reuse the signup handle and reject handle conflicts.
  - Consume the signup challenge once before attestation verification, verify attestation before invoking `create_account`, and reject duplicate `credential_id` without leaving orphan users or credentials. Decorate with `_record_ceremony` using `"signup_options"` and `"signup_verify"`.
- **Tests**: `src/py/tests/unit/framework/test_passkeys.py`.

### Issue `#306` — First-Party JWT Refresh-Token Rotation and Dual Cookie/Bearer Issuance

- **Verified state**: `src/py/vertebra/framework/auth/local.py::LocalAccessTokenIssuer` (lines 439-598) issues HS256 JWTs only for `LocalAccountState[Any]`. `src/py/vertebra/framework/security/operations.py:68` already defines `REFRESH_ROTATE = "local.refresh.rotate"` with rate limit policy at line 143. `src/py/vertebra/framework/security/plugin.py` (`_authenticate_bearer_sync`/`_async` lines 1284-1367, `needs_before_send` line 496) only inspects `Authorization: Bearer` headers and skips `before_send` when no headers/CSRF/session mechanism is registered.
- **Target design**:
  - Add `src/py/vertebra/framework/security/refresh_tokens.py` exporting `RefreshTokenRecord`, `RefreshTokenConfig`, `RefreshRotationOutcome`, `RefreshRotationResult`, `RefreshTokenStore` protocol, `MemoryRefreshTokenStore`, `KVRefreshTokenStore`, `SQLSpecRefreshTokenStore`, `RefreshTokenService`, `TokenCookieConfig`, `TokenPair`, and `TokenPairService`.
  - Store SHA-256 digests only (never raw tokens), track `family_id`, `subject`, `tenant_id`, `security_epoch`, `expires_at`, `rotated_at`, `revoked_at`, and `replaced_by_id`.
  - Atomic single-use rotation invalidates the consumed token and revokes the entire `family_id` (plus optional `SecurityEpochStore` bump) immediately if a rotated or revoked token is presented again. Store a per-family revocation marker in `KVRefreshTokenStore` checked on every rotation.
  - Extend `LocalAccessTokenIssuer` to issue tokens from a `Principal` or `(subject, security_epoch, scopes, amr)` alongside `LocalAccountState`.
  - Add cookie-capable JWT authentication in `SecurityPlugin` (enforcing CSRF on unsafe browser mutations while keeping pure Bearer clients exempt) and flush `SET_COOKIES_STATE_KEY` whenever cookie token delivery is configured. Validate `__Host-` cookie invariants and redact raw tokens in `__repr__`.
  - Surface cookie/Bearer auth metadata in `vtb security routes` (`src/py/vertebra/cli/security.py`).
- **Tests**: `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py`, `src/py/tests/unit/framework/security/test_plugin.py`, `src/py/tests/unit/framework/security/test_security_platform_e2e.py`.

### Issue `#307` — Native Vertebra `SQLSpecPlugin` Without Requiring Litestar

- **Verified state**: `src/py/vertebra/extensions/sqlspec/plugin.py:577-618` lazily delegates `SQLSpecPlugin` and `create_sqlspec_plugin` to `sqlspec.extensions.litestar.SQLSpecPlugin`, raising `MissingDependencyError("litestar")` when `litestar` is absent. `src/py/vertebra/extensions/alchemy/native.py::AlchemyPlugin` (lines 60-653) and `src/py/vertebra/extensions/alchemy/cli.py` provide the exact native Vertebra `InitPlugin` + `CLIPlugin` blueprint. `PY-07` forbids `VertebraSQLSpecPlugin` and `NativeSQLSpecPlugin`.
- **Target design (owner-approved)**:
  - Implement native `SQLSpecPlugin(InitPlugin, CLIPlugin)` in `src/py/vertebra/extensions/sqlspec/native.py` and CLI registration in `src/py/vertebra/extensions/sqlspec/cli.py`.
  - Export native `SQLSpecPlugin` from `vertebra.extensions.sqlspec` (zero `litestar` dependency), matching `AlchemyPlugin`.
  - Add `framework: Literal["vertebra", "litestar"] = "litestar"` to `create_sqlspec_plugin(...)` so Litestar callers remain supported via `create_sqlspec_plugin(..., framework="litestar")`.
  - Accept one or more SQLSpec configs (`PostgresAsyncConfig`, `SqliteAsyncConfig`, `ProxySyncConfig`, `ProxyAsyncConfig`, `SyncAdapterConfig`, `AsyncAdapterConfig`, or `SQLSpec`), reading `extension_config.get("vertebra")` and falling back to `extension_config.get("litestar")`.
  - Register app-scoped pools and `SQLSpec` in `app.state`, register request-scoped session and connection DI v3 providers (by `session_key`, `connection_key`, and driver type), finalize transactions in `before_send`, `on_direct_submit`, and `after_exception` (plus DI generator teardown for non-HTTP `DIContext("request")`), and close pools on `on_shutdown`.
  - Keep `vertebra.db` free of `vertebra.framework` imports and never import `sqlspec.extensions.litestar` or private `sqlspec.*` modules in `native.py`.
- **Tests**: `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py` (new, including subprocess test with `sys.modules["litestar"] = None`), plus updates to `test_driver.py`, `test_config_generics.py`, and `test_import_boundaries.py`.

### Issue `#308` — Native `StaticFilesPlugin` and `SPAPlugin`

- **Verified state**: `src/py/vertebra/framework/_config.py::AppConfig` lacks `static_mounts`; `src/py/vertebra/framework/_app.py::Vertebra.build_offload_plan` (line 529) hardcodes `static_mounts=()`. `src/py/vertebra/server/_offload.py::StaticMountOffloadSpec` (lines 59-67) and `src/rs/vertebra-http/src/config.rs::StaticMountConfig` (lines 28-35) lack `exclude_prefixes`. `PROTECTED_METADATA_FILENAMES` (`src/py/vertebra/build/_assets.py:25-35`) and `is_protected_build_metadata` (`src/rs/vertebra-http/src/assets.rs:1476-1521`) omit `tauri.conf.json` and general `.vertebra/` subpaths.
- **Target design**:
  - Add `src/py/vertebra/framework/static.py` exporting `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin` (`InitPlugin`), re-exported lazily via `src/py/vertebra/framework/__init__.py`.
  - Add `static_mounts` to `AppConfig` and emit them from `Vertebra.build_offload_plan()`.
  - Add `exclude_prefixes` (segment-boundary matching so `/api` excludes `/api` and `/api/...` without excluding `/apiv2`) across Python handlers, `StaticMountOffloadSpec`, and Rust `StaticMountConfig` / `StaticAssetMount` / `try_intercept_static_mounts`. Avoid registering a Python catch-all route that suppresses Rust `allow_spa_fallback` when Rust offload is active.
  - Extend both Python and Rust protected metadata checks to block `tauri.conf.json` and any `.vertebra/` subpath, plus path-traversal and symlink escape rejection.
  - Guarantee `Content-Type: application/wasm` for `.wasm` files, precompressed sibling negotiation (`.zst` > `.br` > `.gz` honoring `q=0` with `Vary: Accept-Encoding`), immutable `Cache-Control` for fingerprinted assets, and optional `AssetManifest` HTML shell rendering with `EarlyHintsSpec` / CSP nonce.
- **Tests**: `src/py/tests/unit/framework/test_static_spa.py`, `src/py/tests/unit/framework/test_native_middleware_and_logging.py`, `src/py/tests/unit/build/test_assets.py`, and Rust `vertebra-http` unit tests.

### Issue `#309` — Per-Viewer State Projection and Redaction in `LiveStateRoom`

- **Verified state**: `src/py/vertebra/framework/live.py::LiveStateRoom` (lines 388-441) encodes deltas once and publishes identical bytes to one `channel`. `src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount` (lines 196-655) calls `socket.room.handle_client_frame(payload)` without `principal` and returns a single shared `room_topic` consumed by Rust `src/rs/vertebra-http/src/realtime.rs:785` for raw fan-out.
- **Target design**:
  - Add optional `project_snapshot`, `project_delta`, and `viewer_key` parameters on `LiveStateRoom.__init__` plus `encode_sync_response(principal=None)`, `handle_client_frame(raw_bytes, *, principal=None)`, and viewer attach/detach tracking.
  - When no projector is configured, preserve the unchanged single-encode, single-shared-topic fast path with zero extra allocations.
  - When a projector is configured, route sockets to per-viewer or visibility-group topics (`viewer_key(principal)`), project `SYNC_REQUEST` snapshots, filter or redact `FIELD_SET`/`FIELD_DELETE`/`OBJECT_REPLACE`/`BATCH_PATCH` deltas (suppressing frames when `project_delta` returns `None`), and keep `recheck_socket` / `_same_room` permission revocation intact.
- **Tests**: `src/py/tests/unit/framework/test_live_state.py`, `src/py/tests/unit/framework/security/test_websocket_security.py`, `src/py/tests/unit/server/test_realtime_dispatch.py`.

### Issue `#310` — WebMCP Server `confirmation_required` Challenge-Approval-Retry Loop

- **Verified state**: `src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools` (lines 307-357) only runs client-side `onConfirm` before invoking `MCPClient.callTool`. Server `ConfirmationGate` and `MCPCore._raise_confirmation_required` (`src/py/vertebra/agent/mcp/_core/tools.py:1091-1113`) return JSON-RPC error `-32003` with `data.confirmationToken`; `AgentChatController.decide_confirmation` handles `POST /agent/confirmations/{token}` and retry reads `_meta["vertebra/confirmationToken"]`. `MCPCallOptions` lacks `meta`. Bundle drift verified: `src/ts/vertebra-client/dist/` and `src/py/vertebra/server/_js/bundle/` omit Dec 8 `csrf.js` changes and `src/py/vertebra/build/_import_map.py::_FALLBACK_CLIENT_SUBPATHS` omits `./csrf`.
- **Target design**:
  - Add `meta?: JsonObject` to `MCPCallOptions` (`src/ts/vertebra-client/src/agent/mcp_protocol.ts` and `mcp.ts`).
  - Add `confirmationEndpoint` (default `"/agent/confirmations/{token}"`), `confirmationMode: "auto" | "client" | "server"`, `csrf`, and `approveConfirmation` to `RegisterWebMCPOptions` (`webmcp.ts`).
  - Handle `-32003` challenges by invoking `onConfirm`, posting `{decision: "approve" | "reject"}` with CSRF headers, retrying once with `_meta["vertebra/confirmationToken"]` (guarding against infinite retry loops), and avoiding double prompts when both `requiresConfirmation` and server confirmation are active.
  - Fix cross-realm `AbortSignal` and `instanceof Request` handling in `webmcp.ts` and `csrf.ts` so both `node` and `jsdom` environments pass cleanly.
  - Add `./csrf` to `_FALLBACK_CLIENT_SUBPATHS` and rebuild/sync `src/py/vertebra/server/_js/bundle/` via `make ts-build`.
- **Tests**: `src/ts/vertebra-client/tests/agent/mcp.test.ts`, `src/ts/vertebra-client/tests/csrf.test.ts`, `src/py/tests/unit/build/test_import_map.py`.

### Issue `#311` — Allow Custom `epoch_timeout_ms` in `WASMPluginHost` `exports_mode`

- **Verified state**: `src/py/vertebra/wasm/__init__.py::_validate_policy_support` (lines 376-383) raises `ImproperConfigurationError` when `policy.epoch_timeout_ms != 500` in `exports_mode=True`. `src/py/tests/unit/wasm/test_wasm.py:107-163` explicitly tests that rejection.
- **Target design**:
  - Allow valid positive `epoch_timeout_ms` values in `exports_mode=True` while keeping security-widening options (`allow_network=True`, `allowed_preopen_dirs`, `env_vars`) fail-closed and keeping real `wasmtime` validation intact when `_wasmtime` lacks epoch support.
  - Update `src/py/tests/unit/wasm/test_wasm.py` to assert parity between `wasmtime` and `exports` modes for custom `epoch_timeout_ms=250` while still verifying fail-closed rejection of security-widening policy fields.

### Issues `#312`, `#313`, `#314` — Cohesive Build Pipeline (`frontend_root`, HTML Shell, Web Worker Target)

- **Verified state**: `BuildConfig` (`src/py/vertebra/build/_config.py:119-270`) lacks `frontend_root`, `title`, `root_id`, and `html_template`. `BuildEntryConfig.target` only accepts `"browser"` and `"service-worker"` (mirrored in `src/rs/vertebra-bundler/src/config.rs:8-15` and asserted as invalid in `src/py/tests/unit/build/test_config.py:203`). `spa.py`, `_npm.py`, `_typecheck.py`, `_test_runner.py`, `_executor.py`, `_orchestrator.py`, and `cli/doctor.py` assume project root for `package.json`, `node_modules/`, `public/`, and `tsconfig.json`.
- **Target design**:
  - Centralize `frontend_root: str = "."` (accepting TOML keys `frontend_root`, `frontend-root`, `js_dir`, `js-dir`, and `[tool.vertebra.js].dir` without Python compatibility aliases), `title: str = "Vertebra"`, `root_id: str = "app"`, and `html_template: str | None = None` on `BuildConfig` with shared path-resolution and symlink/escape validation helpers.
  - Anchor `package.json`, `node_modules/`, lockfiles, default `public/`, default `tsconfig.json`, and JS test discovery at `frontend_root`; anchor `outdir`, `.vertebra/`, and `tauri.*` at `project_dir`; resolve `entry`, entry `src`, and `html_template` consistently across `spa.py`, `tauri.py`, `_orchestrator.py`, `_npm.py`, `_typecheck.py`, `_test_runner.py`, `_executor.py`, `cli/js.py`, and `cli/doctor.py`.
  - Render custom `html_template` (injecting `vertebra-config.js`, asset tags with SRI, and optional dev HMR immediately before case-insensitive `</head>`, raising `ValueError` if missing) or the default shell with escaped `title` and validated `root_id`.
  - Extend `EntryTarget` to `Literal["browser", "service-worker", "worker"]` in both Python and Rust (`vertebra-bundler/src/config.rs` and `bundler.rs`), bundle dedicated ESM workers with `.wasm` loader and `new Worker(new URL(..., import.meta.url))` support in `spa.py`, omit workers from `index.html`, record SRI + hashing in `manifest.json`, cover with precompression and ownership manifest, and pair cleanly with `CrossOriginIsolationPolicy.worker_paths`.
- **Tests**: `test_config.py`, `test_spa_export.py`, `test_tauri_target_and_executor.py`, `test_npm_install.py`, `test_typecheck.py`, `test_js_test_runner.py`, `test_cli_js.py`, `test_doctor_cli.py`, and Rust `vertebra-bundler` unit tests.

### Issue `#315` — Mounted Sub-Apps and WebSocket Upgrades in `SyncTestClient` and `AsyncTestClient`

- **Verified state**: `src/py/vertebra/testing/_client.py` ignores `self._app.mounts` (`framework/_app.py:477,1106-1135`) and mount lifespans, and has no `websocket_connect(...)`. `AsgiRunner`, `AsgiLifespan`, `resolve_mount_target`, `detect_interface`, and `LiveStateTicketMount.__call__` are already available in-process.
- **Target design**:
  - Compile and match `app.mounts` via longest segment-boundary prefix match, stripping `root_path` per ASGI spec and handling nested `Vertebra` mounts and lazy string targets via `resolve_mount_target`.
  - Enter and exit mount lifespans when `run_lifespan=True`, passing lifespan state into `scope["state"]` and propagating test-client cookies.
  - Add `websocket_connect(...)` context manager on both `SyncTestClient` (renamed from `TestClient` in `ch01`) and `AsyncTestClient`, returning `SyncWebSocketTestSession` / `AsyncWebSocketTestSession` with `send_text`, `send_bytes`, `send_json`, `receive_text`, `receive_bytes`, `receive_json`, `close`, `accepted_subprotocol`, `close_code`, and `close_reason` (handling accept, `websocket.close` codes `4401`/`4403`/`1013`, and `websocket.http.response.*` denials).
- **Tests**: `src/py/tests/unit/testing/test_client.py` and `src/py/tests/unit/framework/security/test_websocket_security.py`.

## 2. Exhaustive Class Naming Audit (Maximum Clean-Break Sweep)

Every class across Python (`2,516`), Rust (`1,566`), and TypeScript (`184`) was reviewed. The owner-approved maximum sweep removes all remaining tech-detail prefixes/suffixes, fixes `Sync*`/`Async*` and backing-store word-order asymmetry, normalizes acronym casing, and aligns cross-SDK names with zero backward-compatibility aliases:

| Category | Current Name(s) | Target Name(s) | Primary Location(s) |
| :--- | :--- | :--- | :--- |
| Shared-memory & ring leaks | `ShmCache`, `ShmCacheStats`, `ShmQueueRing`, `SpanRing` | `SharedCache`, `SharedCacheStats`, `SharedQueue`, `SpanBuffer` | `src/rs/vertebra-py/src/{broker,queue_ring,logging}.rs`, `src/py/vertebra/_vertebra.pyi` |
| Shared-memory backends & brokers | `SHMQueueBackend`, `SHMQueueBackendConfig`, `SHMExecutionBackend`, `_SHMQueueBackendImpl`, `_SHMExecutionBackendImpl`, `_BaseShmBackend`/`_SyncShmBackend`/`_AsyncShmBackend`, `SyncSHMSessionBroker`/`AsyncSHMSessionBroker`/`_BaseSHMSessionBroker`, `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport`/`_BaseSHMBrokerTransport` | `SharedQueueBackend`, `SharedQueueBackendConfig`, `SharedExecutionBackend`, `_SharedQueueBackendImpl`, `_SharedExecutionBackendImpl`, `_BaseSharedBackend`/`_SyncSharedBackend`/`_AsyncSharedBackend`, `SyncSessionBroker`/`AsyncSessionBroker`/`_BaseSessionBroker`, `SyncBrokerTransport`/`AsyncBrokerTransport`/`_BaseBrokerTransport` | `src/py/vertebra/framework/queues/backends.py`, `src/py/vertebra/cache/_backends.py`, `src/py/vertebra/extensions/alchemy/broker.py`, `src/py/vertebra/extensions/broker/transport.py`, `src/py/vertebra/extensions/litestar/queues/shm_backend.py` |
| Implementation & optimization leaks | `FastPath` (all 5 frameworks), `AsgiFastPathBase`/`WsgiFastPathBase`, `FastPathProvider`/`_LazyFastPathProvider`/`DirectPlan`, `ZeroCopyServiceMixin`, `ZeroCopyCodecRegistry`, `TypeAdapterPlan`, `PushdownEmbedder`, `JSONRPCFrameAccelerator`, `IsolatedDeclarationsGenerator`, `ArrowStreamCapsuleProxy`/`ArrowArrayCapsuleProxy`, `ThreadOffloadAsyncDatabaseDriver`, `ObjectStoreLitestarStore`, `StaticEmbedderCore`, `BaseModelStub` | `DirectRouteDispatcher`, `AsgiDirectRouteBase`/`WsgiDirectRouteBase`, `RouteDispatchProvider`/`_LazyRouteDispatchProvider`/`CompiledHandlerPlan`, `SchemaServiceMixin`, `TypeCodecRegistry`, `TypeCodecPlan`, `DatabaseEmbedder`, `JSONRPCFrameClassifier`, `TypeDeclarationGenerator`, `ArrowStreamView`/`ArrowArrayView`, `DelegatedAsyncDatabaseDriver`, `ObjectKVStore`, `StaticTextEmbedder`, `_FallbackBaseModel` (private) | `src/py/vertebra/extensions/{litestar,django,fastapi,flask,starlette,_web}/fastpath*.py`, `server/_fastpath_core.py`, `extensions/alchemy/cache.py`, `utils/serializers/_zero_copy.py`, `embeddings/_pushdown.py`, `extensions/litestar/mcp/accelerator.py`, `src/rs/vertebra-bundler/src/declarations.rs`, `db/driver/_gcp.py`, `db/driver/_async.py`, `extensions/litestar/store.py`, `src/rs/vertebra-py/src/vector.rs`, `_typing.py` |
| Codec library leaks (`Msgspec*`) | `MsgspecJSONRenderer`, `MsgspecJSONParser`, `NinjaMsgspecRenderer`, `NinjaMsgspecParser`, `MsgspecView`, `MsgspecJSONResponse`, `_MsgspecJSONResponseImpl`, `MsgspecJSONProvider`, `_MsgspecJSONProviderMixin`, `MsgspecJSON` | `JSONRenderer`, `JSONParser`, `NinjaJSONRenderer`, `NinjaJSONParser`, `StructuredView`, `JSONResponse`, `_JSONResponseImpl`, `JSONProvider`, `_JSONProviderMixin`, `StructuredJSON` | `src/py/vertebra/extensions/{django,fastapi,starlette,flask,sqlalchemy}/` |
| Brand, `Native*`, `Shim`, `Rust*`, `Py*` leaks | `MSExecutionContext_vtb`, `OracleExecutionContext_vtb`, `AsyncAdapt_vertebra_cursor`, `AsyncAdapt_vertebra_ss_cursor`, `AsyncAdapt_vertebra_connection`, `BigQueryConnectionShim`, `SpannerConnectionShim`, `NativeOracleConfig`, `_RustTaskCanceller`/`_RustCustomTaskCanceller`/`_RustCompletionDrainer`, `PySourceWatcher`, 13 `py_*` funcs in `_storage`, `_NativeStream`, `_NativeResponse`/`_NativeTransport`, `_NativeSyncCursorContext`/`_NativeAsyncCursorContext`, `_VertebraSyncRowSource`/`_VertebraAsyncRowSource`, `_DatabricksNativeModule`/`_MongoDBNativeModule`/`_OracleNativePoolShape`, `_PySchemaDigestCache`, `_PooledSyncPipelineLease`/`_PooledAsyncPipelineLease`, `_RespTokenDoneCallback`, `PgLoopDetachSignal` | `MSSQLExecutionContext`, `OracleExecutionContext`, `SQLAlchemyAsyncCursor`, `SQLAlchemyAsyncStreamingCursor`, `SQLAlchemyAsyncConnection`, `BigQueryConnection`, `SpannerConnection`, `OracleClientConfig`, `_TaskCanceller`/`_CustomTaskCanceller`/`_CompletionDrainer`, `SourceWatcherHandle`, drop `py_` prefix (`sign_hmac_url`..`sign_aws_sigv4_headers`), `_ResponseByteStream`, `_HttpClientResponse`/`_HttpClientTransport`, `_DriverSyncCursorContext`/`_DriverAsyncCursorContext`, `_DriverSyncRowSource`/`_DriverAsyncRowSource`, `_DatabricksModule`/`_MongoDBModule`/`_OraclePoolShape`, `_FallbackSchemaDigestCache`, `_SyncPipelineLease`/`_AsyncPipelineLease`, `_TokenDoneCallback`, `_PgLoopDetachSignal` | `extensions/sqlalchemy/`, `extensions/sqlspec/`, `extensions/litestar/email/backend.py`, `agent/mcp/stdio_bridge.py`, `agent/core/schema.py`, `db/adapters/`, `src/rs/vertebra-{oracle,core,bundler,storage,resp,postgres}/` |
| Sync/Async & sibling symmetry | `TestClient`, `PasskeyMemoryStore`, `StoreRateLimiter`, `CacheSessionStore`, `MCPContinuationStore`, `SkillSource`, `_BaseRESPStreamAdapter`/`_RedisStreamAdapter`/`_ValkeyStreamAdapter`, `AlchemyAsyncConfig`/`AlchemySyncConfig`, `SQLAlchemyAsyncDBAPI`, `PostgresChangeSource`, `ChangeFeedSyncEventBackend`/`ChangeFeedAsyncEventBackend`, `SyncPipelineClientProtocol`/`AsyncPipelineClientProtocol` | `SyncTestClient`, `MemoryPasskeyStore`, `KVRateLimitStore`, `KVSessionStore`, `SyncMCPContinuationStore`, `SyncSkillSource`, `_BaseAsyncRESPStreamAdapter`/`_AsyncRedisStreamAdapter`/`_AsyncValkeyStreamAdapter`, `AsyncAlchemyConfig`/`SyncAlchemyConfig`, `AsyncSQLAlchemyDBAPI`, `AsyncPostgresChangeStreamSource`, `ChangeFeedSyncEventsBackend`/`ChangeFeedAsyncEventsBackend`, `SyncPostgresPipelineClientProtocol`/`AsyncPostgresPipelineClientProtocol` | `testing/_client.py`, `framework/auth/passkeys.py`, `framework/security/rate_limit.py`, `agent/sessions.py`, `agent/mcp/{mrtr,skills}.py`, `framework/queues/`, `extensions/alchemy/config.py`, `extensions/sqlalchemy/async_adapter.py`, `db/adapters/postgres/`, `extensions/sqlspec/events.py` |
| Acronym casing & TS parity | `ProviderHTTPError`, `Db2*` (all DB2 adapter/stub classes), `ParsedPostgresDsn`, `OracleDrcpConfig`, `SqlPostgresCheckpointStore`, `PgJson`, `DbRpc*`/`BrokerRpc*`, `Resp3Error`/`Resp3Parser`, `*AwsRds*`/`*AwsAuroraDsql*`/`*AwsSigV4*`/`_ResolvedAwsCredentials`, `Ords*`/`*Mcp*` (APEX), TS `McpClient`/`McpClientError`/`McpTask`/`McpCallOptions`/`Mcp*`, TS `A2aClient`/`A2a*` | `ProviderHttpError`, `DB2*`, `ParsedPostgresDSN`, `OracleDRCPConfig`, `SQLPostgresCheckpointStore`, `PgJSON`, `DBRPC*`/`BrokerRPC*`, `RESP3Error`/`RESP3Parser`, `*AWSRDS*`/`*AWSAuroraDSQL*`/`*AWSSigV4*`/`_ResolvedAWSCredentials`, `ORDS*`/`*MCP*` (APEX), TS `MCPClient`/`MCPClientError`/`MCPTask`/`MCPCallOptions`/`MCP*`, TS `A2AClient`/`A2A*` | `src/rs/vertebra-py/`, `src/rs/vertebra-db2/`, `src/py/vertebra/db/`, `src/py/vertebra/extensions/{broker,apex,sqlspec}/`, `src/ts/vertebra-client/src/agent/` |

`tools/scripts/review_setup/validator.py` (`PY-07`) will also be extended to catch `Shm*`/`SHM*` on public classes, `ZeroCopy*`, `*_vtb`, `AsyncAdapt_vertebra_*`, and `py_*` on extension stubs so regressions are blocked automatically.

## 3. Verified Dead Code, Deslop & Workspace Hygiene

- **Dead code (11 verified `equivalent` cuts)**:
  - Python: `ServerSideSessionMiddleware._verify_cookie` (`src/py/vertebra/framework/sessions.py:405-408`), `ONEFILE_TRAILER_STRUCT` alias (`src/py/vertebra/build/packaging/onefile.py:37,91`).
  - Rust: `db_exception_types` (`src/rs/vertebra-py/src/errors.rs:316-318`), `build_script_exec_args` (`src/rs/vertebra-resp/src/py_commands.rs:165-172`), `handle_h3_request` (`src/rs/vertebra-http/src/http3.rs:842-867`), `ThriftCompactProtocol::{write_set_begin,read_set_begin}` (`src/rs/vertebra-databricks/src/thrift_proto.rs:184-186,343-348`), `Db2RowStream::with_columns` (`src/rs/vertebra-db2/src/streaming.rs:94-103`), `bulk_load_batches` (`src/rs/vertebra-mssql/src/transport.rs:459-470`), `raw_bson_ref_to_py`/`bson_to_py` (`src/rs/vertebra-mongodb/src/bson_decode.rs:226-232,370-376`), `open_sybase_shm_writer` (`src/rs/vertebra-sybase/src/arrow_export.rs:419-424`), `TokenStreamReader::packet_stream_mut` (`src/rs/vertebra-sybase/src/tds/tokens.rs:298-300`).
  - Preserved: `src/py/vertebra/server/_webtransport.py` (live HTTP/3 WebTransport handler feature).
- **Deslop**:
  - Convert 4 internal `@dataclass` classes (`HostBindingSpec` in `extensions/_web/host_bind.py:21-22`, `ReturningStatement`/`WriteThenSelectStatements`/`WriteStatement` in `extensions/sqlspec/_adk/_exec.py:60-84`) to `msgspec.Struct(frozen=True)`. Keep `AsyncAlchemyConfig`/`SyncAlchemyConfig` as `@dataclass` because they subclass upstream `advanced_alchemy` dataclasses.
  - Eliminate internal `getattr`/`hasattr` probing in `QueueService` (`framework/queues/service.py:1056-1182`, using `QueueIdentityCapable`/`QueueControlCapable`), `sqlspec/_driver/base.py:249,328,349-350,371`, and `_BaseProxyConfig` (`sqlspec/plugin.py:144-225`).
  - Fold single-class standalone `_helper` functions onto their owning classes below public methods in `agent/a2a/{sdk,service}.py` and all touched modules.
  - Replace production `.unwrap()`/`.expect()` in `src/rs/vertebra-http/src/main.rs` (5 sites), `src/rs/vertebra-http/src/hmr.rs` (7 sites), and `src/rs/vertebra-databricks/src/arrow_rows.rs` (36 sites) with typed error propagation.
  - Gate 8 `console.log` calls in `src/ts/vertebra-client/src/{hmr,vite}/index.ts` behind an explicit debug/logger option.
  - Replace hollow `MagicMock`/`AsyncMock` and private `_broadcast`/`_send_to_clients` coupling in `test_watch.py`, `test_autowire.py`, and `test_queues.py`, and convert literal `for`-loop test cases to `@pytest.mark.parametrize` in `test_a2a_http_bindings.py`, `test_skills.py`, `test_tasks.py`, and `test_routes.py`.
- **Workspace hygiene**:
  - Resolve all 32 `bb validate` errors across `.agents/agents/*.md` (remove `code_search` from `.agents/agents/*.md` and `areas.toml::reviewer_required_tools`, convert `##` section headings to `#`) and resolve `GITAI_FP_SEQUENCE` warning in `false-positive-suppressions.md` while keeping `make review-check` green.
  - Refresh stale `0.10.0` / 17-crate / 13-extension metadata in `.agents/bundles/product/tech-stack.md` and `.agents/bundles/knowledge/workflow.md` to match `0.11.0`, 21 Rust crates, and 17 PyO3 extensions.

## 4. Performance Optimization Opportunities (`perf-01` through `perf-14`)

| ID | Layer | Target Seam | Mechanism & Expected Metric Gain | Benchmark |
| :--- | :--- | :--- | :--- | :--- |
| `perf-01` | Rust | `src/rs/vertebra-http/src/dispatcher/shm.rs::recycle_slice_vec` | Preserve `ShmDispatchScratch.components` heap capacity across SHM batches instead of dropping to capacity 0 via `into_iter().collect()`. | `server_throughput` |
| `perf-02` | Python import | `src/py/vertebra/framework/stores.py:14-15,28`, `_app.py:63`, `tools/benchmarks/micro.py` | Defer `953ms` `litestar.stores.base` + `35ms` redis/valkey config imports in `stores.py` and `76ms` server adapter imports in `_app.py` (`from vertebra import Vertebra, get`: `1,085.5ms` -> `<150ms`). | `micro.py::measure_import_times` |
| `perf-03` | PyO3 | `src/rs/vertebra-py/src/headers.rs`, `request.rs:139-146` | Return `Option<&[u8]>` in `Headers::get` (zero `PyKeyError` alloc on miss), zero-alloc UTF-8 slices, direct `PyList_New`, and borrowed `Bytes` header views. | `micro.py::benchmark_request_headers_materialization` |
| `perf-04` | PyO3 | `src/rs/vertebra-py/src/asgi/finalize.rs:72-97,165-179` | Fast-path `msgspec.Struct` before 4 `hasattr` probes in `try_submit_native_special` and bind `JSONSerializer.default()._encoder.encode` directly. | `micro.py::benchmark_dispatch_compiled_batch` |
| `perf-05` | PyO3 | `src/rs/vertebra-py/src/asgi/scope.rs`, `wsgi/environ.rs` | Single-pass `items()`/`copy()` without `Vec<String>`/re-hashing and `Option`-returning `get()` without `PyKeyError` control flow. | `micro.py::benchmark_asgi_scope_build_and_copy`, `benchmark_wsgi_environ_items` |
| `perf-06` | Python | `framework/params/_request.py:140-202`, `_router.py:1222`, `server/_args.py:857` | Direct `headers.get()` for small header counts and direct positional arg extraction avoiding 2-3 temporary dicts per parameterized request. | `micro.py::benchmark_params_extract_invoke` |
| `perf-07` | Python | `src/py/vertebra/server/_dispatch.py:715-741` | Cache compiled worker middleware pipeline per frozen app instead of recompiling per batch. | `micro.py::benchmark_dispatch_compiled_batch` |
| `perf-08` | Python | `src/py/vertebra/utils/serializers/{_json,_msgpack}.py` | Lock-free snapshot reads on cached typed-decoder hits (eliminating 3.14t/3.15t lock contention) and cached custom `Encoder` instances. | `micro.py::benchmark_serializers_msgpack_json` |
| `perf-09` | PyO3 | `src/rs/vertebra-py/src/{transport,broker}.rs` | Hoist `lock_shm_response` once per SHM batch and try lock-free `try_acquire` before `Arc::clone` + `py.detach` in `LeaseBroker`. | `micro.py::benchmark_broker_lease_checkout` |
| `perf-10` | Python | `framework/di/_context.py`, `live.py`, `_app.py`, `security/_principal.py`, `queues/background.py`, `inertia/__init__.py` | Lazy `_lock`/`_cells`/`_teardown` on `DIContext`, `__slots__` on `LiveState`/`Principal`, and `gc=False` on acyclic frozen response/security structs. | `micro.py::benchmark_di_guard_invoke` |
| `perf-11` | Python | `src/py/vertebra/cache/_memory.py:63,79-110` | Replace `RLock` with `Lock`, mutate `_MemoryEntry` in-place on overwrite, and skip `clock()` when TTL is `None` and under capacity. | `micro.py::benchmark_cache_memory_get_set` |
| `perf-12` | Rust | `src/rs/vertebra-http/src/{batcher,assets,sse}.rs` | Yield in `RequestBatcher::run` only when queue non-empty or delay configured; defer `PathBuf` clone on static cache hits + pre-size `HeaderMap`; stack `itoa_buf` in `SseHub::publish`. | `server_throughput`, `static_serving`, `sse_hub` |
| `perf-13` | PyO3 | `src/py/vertebra/server/_dispatch.py:354-379`, `src/rs/vertebra-py/src/asgi/batch.rs:114-120` | Attach async error metadata lazily on failure instead of eager `_AsyncErrorStub`/wrapper coro per request, and cache `asyncio._get_running_loop` in `PyOnceLock`. | `micro.py::benchmark_dispatch_compiled_async_batch` |
| `perf-14` | TypeScript | `src/ts/vertebra-client/src/{client/client,live/index}.ts` | Pre-parse `baseUrl` origin once, avoid unconditional `Headers`/`URLSearchParams`/`Set` allocation per request, and batch multi-field `LiveStateClient` clones. | Vitest unit benchmarks |

Provenance sources: [^src-product-guidelines], [^src-validator], [^src-passkeys], [^src-local-auth], [^src-revocation], [^src-security-plugin], [^src-alchemy-native], [^src-sqlspec-plugin], [^src-app], [^src-live], [^src-realtime-auth], [^src-wasm], [^src-test-client], [^src-build-config], [^src-build-spa], [^src-webmcp], [^src-stores], [^src-micro-bench].

[^src-product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Vertebra Product and Engineering Guidelines.
[^src-validator]: `tools/scripts/review_setup/validator.py` — PY-07 naming and bundle structural validator.
[^src-passkeys]: `src/py/vertebra/framework/auth/passkeys.py` — PasskeyService and PasskeyStore.
[^src-local-auth]: `src/py/vertebra/framework/auth/local.py` — LocalAccessTokenIssuer and LocalAuthService.
[^src-revocation]: `src/py/vertebra/framework/security/revocation.py` — AccessTokenRevocationStore and SecurityEpochStore.
[^src-security-plugin]: `src/py/vertebra/framework/security/plugin.py` — SecurityPlugin authentication and cookie hooks.
[^src-alchemy-native]: `src/py/vertebra/extensions/alchemy/native.py` — Native AlchemyPlugin blueprint.
[^src-sqlspec-plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec proxy configs and Litestar plugin loader.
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
