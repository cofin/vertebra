# Changelog

All notable changes to Vertebra (`vertebra-core`) are documented in this file.

## Unreleased

### Changed

- Moved `HandlerSpec`, `compile_handler_spec`, and `compile_handler_table` from `vertebra.server._dispatch` to `vertebra.server._handler_spec`, splitting the internal dispatch implementation across `vertebra.server._handler_spec`, `vertebra.server._guards`, `vertebra.server._args`, `vertebra.server._responses`, and `vertebra.server._dispatch` (`BatchDispatchPlan`, `partition_batch`, `dispatch_batch`), with mount runner orchestration (`_AsgiMountRunner`, `_instantiate_mount_runners`, `_build_mount_adapters`) in `vertebra.server._mounts`.
- `vertebra.server._dispatch.partition_batch` now accepts compiled `HandlerSpec` entries only and resolves mounted sub-applications strictly via `MOUNT_HANDLER_BASE | mount_idx` bitmask encoding, removing path-prefix mount matching fallbacks.
- Server dispatch (`vertebra.server._dispatch`, `vertebra.server.worker`, `vertebra.server._exception_policy`) and protocol adapters (`AsgiRunner`, `RsgiAdapter`, `WsgiAdapter`) now accept only the native `Request` (and `_AsyncErrorStub` on async error paths), reading `request_id`, `method`, and `path` directly and removing per-request `principal`, `security_context`, upload-hook, header duck-typing, and stub-scope fallbacks.
- Framework request readers (`vertebra.framework.params`, `vertebra.framework.procedures`, `vertebra.framework._app`, `vertebra.framework._router`, `vertebra.framework._exceptions`, and `vertebra.framework.problem_details`) now accept only `vertebra._vertebra.Request` (and `_AsyncErrorStub` or `None` on exception response builders), removing `query_params`, `request.cookies`, `request.read()`, `request.principal`, and `request.security_context` fallbacks; tests should construct requests with `Request.from_parts`.
- `Worker(error_handler=...)` and `run_worker(error_handler=...)` now seed `ExceptionDispatchContext.error_handler` as the single carrier of the worker error handler. Removed `_resolve_exception_context`, the separate `error_handler` parameter from `dispatch_batch`, `_await_async_item`, and internal dispatch helpers, and the redundant `Worker._error_handler` slot.
- `vertebra._vertebra.submit_raw_response` now returns `None` instead of encoded frame bytes, avoiding redundant frame encoding on the response submission path.
- Rust runtime crates (`vertebra-core`, `vertebra-http`, `vertebra-py`, `vertebra-bundler`, `vertebra-storage`) recover poisoned `Mutex`, `RwLock`, and `Condvar` locks via `PoisonError::into_inner` instead of panicking on subsequent acquisitions.
- Attaching to a pre-v2 `ShmCache` shared-memory header in `vertebra-core` now reports `InvalidMagic` instead of `UnsupportedAbi(1)`, and the internal batch-loop callback class in `vertebra-py` is renamed from `_NativeBatchLoopCallback` to `_BatchLoopCallback`.
- `vertebra.framework.queues._sql.decode_entry_envelope` now raises `msgspec.DecodeError` naming `entry.job_id` and `entry.task_name` (chained from the underlying decode or validation error) when a SQL queue row payload fails to decode instead of returning an empty-args `TaskEnvelope`, and `SESEmailTransport` now propagates native `py_sign_aws_sigv4_headers` signing errors instead of falling back to `_fallback_sigv4`.
- Moved `QueueService` to `vertebra.framework.queues.service` and `MemoryQueueBackend` to `vertebra.framework.queues.memory` (keeping value objects, exceptions, and `QueueBackend` in `vertebra.framework.queues.base`); package-level exports from `vertebra.framework.queues` remain unchanged.
- `vertebra.framework.security` and `vertebra.framework.params` are now packages; every remaining public import path on both packages is unchanged.
- Split internal host-extension helpers into dedicated modules under `vertebra.extensions` (`_web/{host_bind,asgi_headers,wsgi_fastpath,state,offload,vite,docs}.py`, `litestar/{_handlers,_direct_plan,_responses,cli}.py`, and `grpc/{status,framing,registry,proto,plugin}.py`) and removed `_web/asgi_starlette.py`; public import paths on the host-framework and gRPC extensions remain unchanged.

### Removed

- Removed buffered batch dispatch (`async_mode`, `batch_timeout`, and the unused `handlers` parameter) from `vertebra.server._dispatch.dispatch_batch`, along with the internal test-only helpers `_call_handler`, `_handler_meta`, `_resolve_handler_args`, and `build_error_response`. `dispatch_batch` now always submits responses asynchronously through `submit`, `submit_raw`, or native batch submission.
- Removed the `vr_cls` parameter from `create_exception_response`, `create_debug_response`, `create_problem_details_response`, `dispatch_batch`, `handle_exception_sync`, `handle_exception_async`, `apply_before_send_sync`, `apply_before_send_async`, and internal response-coercion and dispatch helpers; these paths now construct native `Response` instances directly, and custom `coerce_response` callbacks take `(raw, request_id, *, status_code=...)`.
- Removed `vertebra.utils.deprecation` (`DeprecatedKind`, `deprecated`, `warn_deprecation`) and unused internal utilities across `vertebra.utils.config_tools` (`parse_pyproject_config`, `normalize_connection_config`, `parse_mysql_dsn`, `resolve_config_sync`, `resolve_config_async`), `vertebra.utils.type_guards` (`DictProtocol`, `has_dict_attribute`, `is_dict_row`, `is_mapping_like`, `is_iterable_parameters`), `vertebra.utils.type_converters` (`should_json_encode_sequence`, `DEFAULT_SPECIAL_CHARS`), and `vertebra.utils.module_loader` (`resolve_optional_attr`).
- Removed `AsgiRunner.last_trailer_frames` and the internal `ResponseSlot` wire codec in `vertebra-core`.
- Removed `SecurityConfig.enable_iap` (configure `SecurityConfig(iap=IapConfig(...))` instead), the `refill_rate_per_sec` parameter and property on `vertebra.framework.security.RateLimitGuard` (use `RateLimitGuard(capacity, refill_rate)` and `RateLimitGuard.refill_rate` instead), and the `NativeJWTGuard` and `NativeRateLimiter` module aliases in `vertebra.framework.security` (use `vertebra._vertebra.JWTGuard` and `vertebra._vertebra.RateLimiter` instead).
- Removed the pure-Python `RateLimiter` class from `vertebra.framework.security` (and its re-exports from `vertebra.extensions.flask`, `vertebra.extensions.flask.security`, `vertebra.extensions.starlette`, and `vertebra.extensions.starlette.security`). `SecurityPlugin.rate_limiter` now returns `RateLimitGuard`, `RateLimitGuard.remaining()` and `RateLimitGuard.reset_after()` delegate directly to native Rust `_vertebra.RateLimiter`, `RateLimitConfig` enforces minimum values in `__post_init__`, and keys beyond `max_keys` follow native Rust eviction (dropping idle full buckets first, then the oldest tracked key) rather than a shared overflow bucket.
- Removed the raw-SQL `executor=` constructor argument and the `PostgreSQLQueueExecutor`, `OracleQueueExecutor`, and `SpannerQueueExecutor` protocols from `vertebra.framework.queues`. `PostgreSQLQueueBackend`, `OracleQueueBackend`, and `SpannerQueueBackend` now configure their native Rust queue stores directly from a DSN, driver config, or native store instance.

## 0.11.0

### Added

- Native dependency injection and parameter modeling aligned with Litestar 3.0 in `vertebra.framework.di` and `vertebra.framework.params` ([#227](https://github.com/cofin/vertebra/issues/227)):
  - Full exception hierarchy (`DIException`, `DIGraphError`, `DIResolutionError`, `ScopeMismatchError`, `MissingSeedError`, `DIContextClosedError`, `DivergenceError`, `DivergenceWarning`), `ProviderKind`, `InjectionParameter`, `InjectionTarget`, `RequestParameter`, `ValueGraphDivergence`, `check_divergence`, and `PreparedDIContext`.
  - `DIContext` gains `allow_lazy_seeds`, atomic `seed()`, auto-inferred scope, auto-freeze, variadic `solve_many(*keys)`, `get()`, `has_solved()`, `inject()`, `solve_arguments()`, `enter_nested()`, `closed`, and shielded LIFO `ExceptionGroup` teardown.
  - `KwargDefinition` (with cached `msgspec.Meta`), `ParameterKwarg`, `QueryParameter`, `HeaderParameter`, `CookieParameter`, `PathParameter`, `LayerParameters`, `RequestBody`, `BodyKwarg`, and `RawBody`.
  - `Vertebra` and `Router` gain `di_check_graph_divergence`, layered `opt` / `parameters` / `type_encoders`, and `head`, `options`, and `route` decorators. `ProcedureRouter` executes compiled guard DI.
- Native identity, gateway, and transport helpers ([#233](https://github.com/cofin/vertebra/issues/233)):
  - `vertebra.utils.validation` adds `contains_control_or_whitespace`, `validate_https_url`, `validate_strict_audiences`, and `FrozenDict`.
  - `vertebra.framework.security` adds multi-provider `IapConfig`, `RequestPathAudience`, `NoCredentials`, `SecurityConfig.iap`, `OidcInvokerGuard`, `MCPSurfaceMiddleware`, and `JWKSUnavailableError` (`503`).
  - `vtb ai mcp` adds `list-tools`, `list-resources`, `list-skills`, and `export-tool-spec` (`--compact`, `--strict-bounds`, `--output`). `vtb workers run` adds `--health-probe-host` and `--health-probe-port`. `HealthProbeServer` serves Prometheus `0.0.4` metrics at `/metrics`.
  - `render_elements_html` and `render_rapidoc_html` support `offline=True`.
- Agent and MCP protocol additions in `vertebra.agent` ([#232](https://github.com/cofin/vertebra/issues/232)):
  - `MCPConfig.allowed_hosts` (exact host, `host:port`, and wildcard port patterns `hostname:*` / `[::1]:*`, returning HTTP `403` on unmatched `Host` headers) and `MCPConfig.max_subscriptions_per_session` (`1024`).
  - `Tool.invoke` / `call(..., resolved_dependencies=...)` separating framework-resolved dependencies from caller arguments and raising `ToolArgumentError` on name collision.
  - `allow_client_dynamic_context = False` opt-in on chat controllers, server-generated `turn_id` on queued turns (`400` on unknown fields), owner-scoped `agent_turn_channel(turn_id, *, owner=None)`, `skills/read_file` with client `read_skill_file` and `set_logging_level`, `validate_tool_descriptions`, and `WorkflowEngine(..., store_ttl_seconds=...)`.
- Framework extension and runtime transport additions:
  - General ASGI 3.0 WebSocket ingress over HTTP/1.1 (`Upgrade: websocket`) and HTTP/2 extended `CONNECT` (RFC 8441 `:protocol: websocket`, enabling `SETTINGS_ENABLE_CONNECT_PROTOCOL`) across embedded (`BatchBridge`) and multi-process (`ShmDispatcher`, worker-pinned per connection) topologies, with pre-upgrade `websocket.http.response` rejections, chunked frame reassembly, and graceful `WsConnectionRegistry` shutdown ([#228](https://github.com/cofin/vertebra/issues/228)).
  - Real peer socket address (`SocketAddr`) propagation from ingress through `TransportNode.peer_addr_len` and the `DataSlab` (keeping the 56-byte `TransportNode` layout) into ASGI `scope["client"]`, WSGI `REMOTE_ADDR` / `REMOTE_PORT`, RSGI `scope.client`, and `Request.client` ([#229](https://github.com/cofin/vertebra/issues/229)).
  - Progressive WSGI streaming via `submit_stream_frame_inner` and interned header keys in `vertebra-py` ([#231](https://github.com/cofin/vertebra/issues/231)).
  - Starlette `MsgspecJSONResponse` (`vertebra.extensions.starlette.responses`) ([#235](https://github.com/cofin/vertebra/issues/235)).
  - Flask `MsgspecJSONProvider` (`vertebra.extensions.flask.json_provider`) and `CacheSession` / `CacheSessionInterface` (`vertebra.extensions.flask.sessions`) ([#237](https://github.com/cofin/vertebra/issues/237)).
  - Django `msgspec` adapters for Django REST Framework (`vertebra.extensions.django.drf`) and `django-ninja` (`vertebra.extensions.django.ninja`), Django system checks (`vertebra.extensions.django.checks`), native `select_to_arrow()`, Django 6.1 `MAILERS` / `EMAIL_*` configuration, `vertebra_vite` CSP nonce support, and CLI auto-detection for Django apps ([#238](https://github.com/cofin/vertebra/issues/238)).

### Changed

- `Provider` accepts `fn=` (replacing `dependency=`) and `scope="handler"` (removing `use_cache`); `Vertebra.di_registry` is renamed to `dependency_registry`, `app_di_context` to `dependency_context`, `Router.prefix` to `path`, `FromBody` to `RequestBody`, `BodyMarker` to `BodyKwarg`, and `Parameter` / `ParameterMarker` are removed in favor of location-specific parameter classes ([#227](https://github.com/cofin/vertebra/issues/227)).
- Route guards execute before full handler parameter and body extraction using lazy DI seeds (`allow_lazy_seeds=True`), and form uploads close inside `try ... finally` blocks when guards fail or handlers raise. Single-exception `ExceptionGroup` wrappers collapse cleanly and `after_exception` hooks are deduplicated ([#227](https://github.com/cofin/vertebra/issues/227)).
- HTTP ingress defaults in `vertebra-http` and `vertebra-core` ([#230](https://github.com/cofin/vertebra/issues/230)):
  - `/__vertebra/{sse,ws}/{topic}` is gated behind `ServerConfig::enable_public_realtime` (`VERTEBRA_PUBLIC_REALTIME`, default `false`); per-message deflate defaults to `false`; static mounts default to `confine_to_root = true` (`follow_symlinks = false`); `validate_origin` rejects unmatched `Origin` headers when `allowed_origins` is empty.
  - Proxy identity headers from untrusted peers are stripped via `normalize_trusted_proxy_headers` (`VERTEBRA_TRUSTED_PROXIES`), with IPv4-mapped IPv6 CIDR normalization, quote-aware multi-hop Envoy XFCC parsing, and strict ASN.1/DER TLV certificate reading in `tls.rs`.
  - `PubSubBroker`, `SseHub`, `RateLimiter`, `MemoryOAuthTransactionStore`, and `RateLimitGuard` enforce bounded table sizes with LRU eviction; outbound HTTP redirects run manually without cross-origin authorization forwarding or `https` to `http` downgrades, and IPv6 address range checks cover reserved/embedded prefixes.
  - Strict finite positive numeric validation rejects `bool`, `NaN`, `inf`, and `<= 0` values across MCP, task, skills, SSE, and workflow configurations; `ToolAnnotations` preserves explicit `False` (`bool | None = None`).
- Flask and Django fast paths default to opt-in (`False`); `SyncDBAPIConnection` pins pooled PostgreSQL sessions via `begin()` instead of downgrading silently to autocommit ([#237](https://github.com/cofin/vertebra/issues/237), [#238](https://github.com/cofin/vertebra/issues/238)).
- Upgraded `litestar>=2.23.0`, `litestar-mcp>=0.21.0`, and `litestar-security>=0.9.5` floors in `pyproject.toml`, plus refreshed Python, Rust, and TypeScript lockfiles (`django-stubs` 6.1.3, `fastapi` 0.165.2, `litestar-mcp` 0.21.0, `litestar-security` 0.9.5, `pymssql` 2.4.7, `zensical` 0.1.5, `ahash` 0.8.16, `signal-hook-registry` 1.4.9, `sync_wrapper` 1.0.3).

### Fixed

- `vertebra-http` and `vertebra-py` protocol conformance: RFC-compliant `Accept-Encoding` negotiation (`q=0`, `Vary: Accept-Encoding`, weakened strong `ETag`, `text/event-stream` exclusion, `HEAD` body stripping), CORS `Vary: Origin` and `Access-Control-Request-Headers` validation, `:authority` synthesis for HTTP/2 and HTTP/3, control-character escaping in access logs and HMR payloads, zstd `window_log_max` bounds, ASGI percent-decoded `scope["path"]` and segment-boundary `root_path`, comment-only SSE keepalives, WSGI underscore-header handling, duplicate `cookie` header joining, PEP 3333 latin-1 header encoding, `wsgi.input_terminated`, and lazy WSGI error streaming ([#230](https://github.com/cofin/vertebra/issues/230), [#231](https://github.com/cofin/vertebra/issues/231)).
- MCP protocol consistency: explicit `has_id` handling on `JSONRPCRequest` (`"id": null` is not treated as a notification), 128-character truncation of unknown method names, canonical base64 pagination cursors, cyclic pagination detection (1,000-page cap), uniform `400` / `-32602` responses for missing or inaccessible `taskIds`, omission of `structuredContent` on errors and explicit content-block dicts, `secrets.token_urlsafe(32)` session IDs, YAML alias and symlink rejection in skills loading, and sanitized wire errors for unexpected exceptions ([#232](https://github.com/cofin/vertebra/issues/232)).
- Framework extension fixes across Litestar ([#234](https://github.com/cofin/vertebra/issues/234)) (`FileSystemAdapter` root check, v3 handler/DI call sites, cached `msgspec.json.Decoder`, `background` task awaiting, `TooManyRequestsException` `429`, `VerificationUnavailable` `503`), Starlette ([#235](https://github.com/cofin/vertebra/issues/235)) (streaming/SSE passthrough in `StarletteOffloadMiddleware`, double-dispatch and lifespan hook guards, `HTTPEndpoint` support), FastAPI ([#236](https://github.com/cofin/vertebra/issues/236)) (`response_model_*` filtering, `422` validation mapping, uncached `use_cache=False` dependency keys, segment-trie `RouterTable`), Flask ([#237](https://github.com/cofin/vertebra/issues/237)) (async view execution, multi-app state isolation, `static_url_path=""` and Blueprint mounts, mail/cache/storage fixes), and Django ([#238](https://github.com/cofin/vertebra/issues/238)) (`Set-Cookie` preservation, typed `RouteCompiler`, `SecurityBridge` JWKS enforcement, cached SQL placeholder converters, batched `CacheBackend`, `ChannelLayer` `ChannelFull` handling, bounded `TaskBackend` result cache).

## 0.10.0

### Added

- `TelemetryConfig.exclude_paths` lists exact request paths that `TelemetryPlugin` gives no HTTP span, request metrics, or `traceparent` response header, so health probes no longer need a `TelemetryPlugin` subclass ([#217](https://github.com/cofin/vertebra/issues/217)).
- `SyncCacheStore.key_prefix` and `AsyncCacheStore.key_prefix` expose the validated prefix a store prepends to every key ([#218](https://github.com/cofin/vertebra/issues/218)).
- `resolve_shutdown_timeout_ms` is exported from `vertebra.supervisor` ([#219](https://github.com/cofin/vertebra/issues/219)).
- `vtb run --worker-only` accepts `--health-host` and `--health-port` for the worker health probe, and `vtb run --concurrency N` sets the limit for every worker lane without a `--lane-concurrency` entry ([#220](https://github.com/cofin/vertebra/issues/220)).
- `CONFIRMATION_CONTEXT_KEY` in `vertebra.agent.mcp`: `MCPCore` sets this `AgentContext.metadata` key to `True` on the context a tool runs with once the call has been confirmed, so a handler that also confirms direct calls can skip a second round ([#214](https://github.com/cofin/vertebra/issues/214)).
- `wasb://` and `wasbs://` are accepted as Azure Blob Storage URIs by `SyncObjectStore`, `AsyncObjectStore`, and the SQLSpec and Advanced Alchemy `ObjectStoreBackend`, and `create_dirs="false"` on a `file://` or `local://` URI (or `LocalConfig(create_dirs=False)`) raises `ImproperConfigurationError` for a missing root directory instead of creating it ([#215](https://github.com/cofin/vertebra/issues/215)).

### Changed

- Rust TLS configuration uses the `rustls` `aws-lc-rs` crypto provider across `vertebra-db`, `vertebra-http`, `vertebra-resp`, `quinn`, `tonic`, and `mysql_async` following the deprecation of `rustls::crypto::ring::default_provider()` in `rustls` 0.23.48.
- `generate_ephemeral_keypair_pem()` in `vertebra-db` generates ECDSA P-384 (`PKCS_ECDSA_P384_SHA384`) keys instead of P-256 ([#224](https://github.com/cofin/vertebra/issues/224)).
- `JWKSConfig.algorithms` includes `ES384`, `ES512`, `RS384`, `RS512`, `PS384`, and `PS512` ahead of `RS256`, `ES256`, and `EdDSA` by default ([#224](https://github.com/cofin/vertebra/issues/224)).
- `OracleConnectionParams` and `OraclePoolParams` declare only keys that `OracleSyncConfig` and `OracleAsyncConfig` accept, and gain `tns_admin`, `auth_mode`, `connection_tag`, `statement_cache_size`, `prefetchrows`, and `arraysize`; the unused `OraclePoolBoundary` alias is removed ([#209](https://github.com/cofin/vertebra/issues/209)).
- `MSSQLPoolParams` no longer declares `pool_recycle`, which `MSSQLSyncConfig` and `MSSQLAsyncConfig` reject ([#210](https://github.com/cofin/vertebra/issues/210)).
- `MCPCore` asks `ConfirmationGate.consume_call_approval` on every tool call that needs confirmation before it starts an elicitation round, so a gate subclass that reads approvals from the tool arguments confirms the call in one round trip ([#214](https://github.com/cofin/vertebra/issues/214)).
- SQLSpec adapter configs track connections that already ran `on_connection_create` by weak reference instead of by `id()`, so entries are dropped when a connection is collected ([#212](https://github.com/cofin/vertebra/issues/212)).
- `SyncOracleCursor.callfunc` and `AsyncOracleCursor.callfunc` check `return_type` while preparing the call: an unknown type name raises `ProgrammingError` and a value that names no type raises `TypeError`, instead of falling back to `VARCHAR2` ([#221](https://github.com/cofin/vertebra/issues/221)).
- `SyncGcpTokenCache` and `AsyncGcpTokenCache` reject impersonation `delegates` that are neither a service account email nor a numeric unique id, and delegates that name the impersonation target ([#216](https://github.com/cofin/vertebra/issues/216)).

### Fixed

- `select_to_arrow` on SQLSpec drivers reports `rows_affected` from the native Arrow table for the `batch`, `batches`, and `reader` return formats, and forwards `batch_size` to native Arrow entry points that declare it ([#211](https://github.com/cofin/vertebra/issues/211)).
- `OracleConfig.auth_mode` reads `"external"` when only `externalauth=True` is passed, matching `to_client_kwargs()` ([#212](https://github.com/cofin/vertebra/issues/212)).

## 0.9.0

### Added

- Shared Arrow C Data Interface ingestion primitives in `vertebra-db` (`ArrowFfiInput`, `record_batch_logical_memory_size`, `resolve_column_indices`, `project_record_batch`, `unpack_dictionary_batch`, `try_extract_arrow_ffi`) and `is_arrow_bulk_input()` in `vertebra.db.arrow`.
- Direct Arrow C Data Interface (`__arrow_c_stream__`, `__arrow_c_array__`, and raw `PyCapsule`) streaming across `load_from_arrow` on PostgreSQL, Oracle, DuckDB, MySQL, MSSQL, SQLite, BigQuery, and Spanner drivers without requiring `pyarrow` IPC serialization.
- PostgreSQL `CopyIn.write_arrow`, `AsyncPostgresCopyIn.write_arrow`, `load_from_arrow`, `SyncPostgreSQLDriver.copy_from_arrow`, and `AsyncPostgreSQLDriver.copy_from_arrow` accept Arrow C Data Interface producers directly alongside IPC buffers, with optional column projection and per-batch streaming ([#186](https://github.com/cofin/vertebra/issues/186)).
- Native Oracle `SyncOracleClient.load_from_arrow` and `AsyncOracleClient.load_from_arrow` streaming via `BindParameters::Arrow`, plus chunked single-round-trip `execute_batch` array binds in `execute_many`.
- Native Spanner `SyncSpannerClient.load_from_arrow` and `AsyncSpannerClient.load_from_arrow` streaming Arrow batches directly into chunked 20,000-cell write-only mutations without Python dict or JSON intermediates.
- BigQuery `SyncBigQueryClient.append_arrow` and `AsyncBigQueryClient.append_arrow` accept Arrow C Data Interface streams directly with optional `columns` projection and automatic splitting of batches larger than 9 MiB.
- SQLite `load_from_arrow` supports optional `columns` projection, temporary tables (`sqlite_temp_master`), and nested `SAVEPOINT` semantics when called inside an active transaction.
- `SyncGcpTokenCache` and `AsyncGcpTokenCache` parse `impersonated_service_account` ADC files (including `delegates`, `quota_project_id`, and conflict/self-impersonation guards) and expose `project_id`, `quota_project_id`, `target_service_account`, and `principal` introspection properties ([#187](https://github.com/cofin/vertebra/issues/187)).
- `SyncObjectStore.delete_many` and `AsyncObjectStore.delete_many` perform chunked native batch/concurrent object deletion across S3/R2/B2, Azure, GCS, OCI, local, memory, and HTTP backends ([#188](https://github.com/cofin/vertebra/issues/188)).
- GCS CMEK support (`kms_key_name`) on `GCSConfig`, `from_gcs`, and per-write `put` / `put_file` / `open_writer` calls mapped strictly to GCS XML object-creation headers and JSON `objects.compose` query parameters (presigned PUT URLs do not attach `x-goog-encryption-kms-key-name`) ([#189](https://github.com/cofin/vertebra/issues/189)).
- `ObjectStoreBackend` (SQLSpec and Advanced Alchemy) supports idempotent `close()`, `aclose()`, and sync/async context managers alongside automatic cloud URI coordinate and prefix parsing (`abfss://`, `adl://`, `az://`, `oci://bucket@namespace`, `r2://bucket@account_id`, `s3a://`, `local://`, and bare local paths) ([#190](https://github.com/cofin/vertebra/issues/190)).
- `SyncBigQueryClient`, `AsyncBigQueryClient`, `SyncSpannerClient`, and `AsyncSpannerClient` (plus `BigQueryConfig`, `SpannerConfig`, and SQLSpec adapters) accept shared `SyncGcpTokenCache` / `AsyncGcpTokenCache` instances across native extension boundaries via `GcpTokenCacheCapsule` ([#191](https://github.com/cofin/vertebra/issues/191)).
- PyO3 `weakref` support enabled across native database, Redis/Valkey pub/sub listener, and storage client, pool, and cursor classes, including `SyncOracleClient` and `AsyncOracleClient` ([#193](https://github.com/cofin/vertebra/issues/193)).
- Pure-Rust Oracle SEPS (`ewallet.p12` PBES2+PBKDF2+AES-CBC with RFC 7292 `MacData` HMAC verification and empty-password 12-byte SSO-prefixed wallets) external wallet authentication (`auth_mode="external"` / `externalauth=True`), native `session_callback` and `on_connection_create` execution on Oracle pools and SQLSpec contexts, and `OracleConfig` forwarding of `wallet_password` and `tns_admin` ([#194](https://github.com/cofin/vertebra/issues/194)).
- `SyncOracleCursor` and `AsyncOracleCursor` expose `callproc`, `callfunc` (with named-bind lowering and `IN OUT` `OracleOutBindVar` support), and deadlock-free `rowfactory` callbacks ([#195](https://github.com/cofin/vertebra/issues/195)).
- Conditional `requires_confirmation` predicates on `@mcp_tool` / `@tool` / `Tool`, `MCPConfig.confirmation_timeout_seconds`, single-round-trip MRTR `elicitation/create` confirmation, and stateful HTTP (`2025-11-25`) and stdio elicitation response routing in `MCPCore` ([#201](https://github.com/cofin/vertebra/issues/201)).
- Pluggable, idempotent, timeout-bounded `on_drain` lifecycle hooks on `WorkerRunner`, `QueueConfig`, and built-in queue backends invoked upon entering lame-duck mode before drain wait and `backend.close()` ([#203](https://github.com/cofin/vertebra/issues/203)).
- Lazy free-threaded-safe `Request.state` dict and `weakref` support on native `Request`, plus monotonic unique `request_id` generation in `Request.from_parts()` ([#204](https://github.com/cofin/vertebra/issues/204)).
- Hybrid inline (`856 B` slots) plus lock-free contiguous FIFO-by-overwrite overflow ring arena in `ShmCache`, raising default `shm://` `SyncCacheStore` / `AsyncCacheStore` `max_value_bytes` to `64 KiB` (`4 MiB` arena) with URL query-parameter and kwarg configuration ([#205](https://github.com/cofin/vertebra/issues/205)).
- `TelemetryPlugin.on_open_span_evicted` hook (`OpenSpanInfo`) invoked outside lock and prior to new span insertion (tagging evicted SDK spans with `vertebra.span.evicted=True`), direct-submit streaming span cleanup, and optional native OpenTelemetry `TracerProvider` and `MeterProvider` integration ([#206](https://github.com/cofin/vertebra/issues/206)).

### Changed

- `ObjectStoreBackend` URI path segments (for example `gs://bucket/prefix` paired with `x.parquet`) are now applied as object key prefixes (`prefix/x.parquet` instead of bucket root `x.parquet`); drop the path segment from the URI to preserve bucket-root placement ([#190](https://github.com/cofin/vertebra/issues/190)).
- PostgreSQL binary `COPY` encoding uses pre-resolved once-per-batch columnar readers, direct stack encoding for `Decimal128`/`Decimal256` into PostgreSQL base-10000 `NUMERIC`, and vectored `CopyData` wire framing (`write_vectored` / `write_all_vectored`) instead of per-row temporary allocations ([#185](https://github.com/cofin/vertebra/issues/185)).
- MySQL, MSSQL, and SQLite bulk Arrow loaders use once-per-batch columnar readers, with single-connection prepared-statement reuse and 65,535-placeholder chunk clamping in MySQL, native TDS binary `Numeric` encoding for `Decimal128` in MSSQL, and streaming `Appender::append_record_batch` outside transactions in DuckDB.
- `ArrowCursor.__arrow_c_stream__` streams inline IPC buffers lazily without upfront `pyarrow` deserialization, `write_arrow_shm` avoids an extra buffer copy, and `ObjectStoreStaging` passes native shared-memory cursors through without copying.

### Fixed

- Arrow batch memory-limit checks in `vertebra-postgres` (`record_batch_logical_memory_size`) measure each batch's own slice footprint rather than summing backing IPC buffer lengths across shared batches, preventing false `max_batch_bytes` rejections on multi-batch Arrow tables ([#184](https://github.com/cofin/vertebra/issues/184)).
- BigQuery `append_arrow` short-circuits 0-row Arrow IPC `RecordBatch` frames without opening a Storage Write RPC ([#191](https://github.com/cofin/vertebra/issues/191)).
- DuckDB emits explicit `TEMPORARY SECRET` when `persistent=False`, permits temporary secret DDL on `read_only=True` connections, broadens HTTP 401/403 credential-rejection detection, exports `DatabaseError` from `vertebra._duckdb`, and lazily refreshes dynamic secrets before queries ([#192](https://github.com/cofin/vertebra/issues/192)).
- Oracle and MSSQL SQLSpec adapters raise `ImproperConfigurationError` on unrecognized or unsupported pool/connection parameters (including explicit `AzureEntraTokenProvider` guidance for unsupported Entra ROPC), coerce boolean `encrypt` flags in MSSQL, and decouple `create_connection()` from `provide_pool()` with `weakref.finalize` shared-pool refcount cleanup ([#194](https://github.com/cofin/vertebra/issues/194), [#196](https://github.com/cofin/vertebra/issues/196)).
- SQLSpec `select_to_arrow(..., return_format="batches")` returns `list[pa.RecordBatch]` instead of a one-shot iterator, unifies `ArrowCursor.close()` / `release()` semantics, and cleans up `/dev/shm` segments on `ArrowCursor` drop and unconsumed `__arrow_c_stream__` capsules ([#197](https://github.com/cofin/vertebra/issues/197)).
- `import_app()` (and the embedded Rust server, loading the app once per process) invokes zero-parameter synchronous app factory functions implicitly and requires explicit `module:factory()` syntax for factories with optional parameters, avoiding false invocations of ASGI/WSGI callables or double-invoking mounted factories ([#198](https://github.com/cofin/vertebra/issues/198)).
- `CacheMCPTaskStore` and sibling cache wrappers deduplicate `key_prefix` against owned or injected `SyncCacheStore` / `AsyncCacheStore` prefixes while preserving shared-store isolation ([#199](https://github.com/cofin/vertebra/issues/199)).
- `vtb run` and `run_supervisor` default `--shutdown-timeout` to `max(30000, drain_timeout + 5000)` when omitted and reject explicit values below `--drain-timeout` ([#200](https://github.com/cofin/vertebra/issues/200)).
- Durable queue stores and backends assign per-instance worker claim IDs (`claim_id`), enforce `worker_id` fencing on `ack` / `nack` / `release()` (including atomic PostgreSQL CTE DLQ moves and `CancelledError` claim release), add schema-qualified `SCHEMA.TABLE` support with configurable companion tables in `OracleQueueStore` and `PostgresQueueStore`, and handle `TaskReleasedError` / `TASK_RELEASED` in `QueueService.process_envelope` ([#202](https://github.com/cofin/vertebra/issues/202)).

## 0.8.0

### Added

- `InitPlugin`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, and `OpenAPISchemaPlugin` protocols in `vertebra.framework`, with `Vertebra(plugins=[...])`, `app.plugins` (`PluginRegistry`), and a mutable `AppConfig` passed to `on_app_init`. Plugins appended during `on_app_init` are initialized in the same pass.
- Built-in plugins: `MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `AutowirePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `PasskeyPlugin`, `OAuthPlugin`, `AppAssociationsPlugin`, `DatabasePlugin` (`vertebra.framework.database`), `StoragePlugin` (`vertebra.framework.storage`), `StoresPlugin` (`vertebra.framework.stores`), `QueuePlugin`, `EmailPlugin`, `LiveStatePlugin` (`vertebra.framework.realtime_auth`), `InertiaPlugin` (`vertebra.framework.inertia`), `SSRPlugin` (`vertebra.framework.ssr`), `HTMXPlugin` (`vertebra.framework.htmx`), `VitePlugin` (`vertebra.framework.vite`), `ZPagesPlugin` (`vertebra.server.platform`), `TelemetryPlugin` (`vertebra.telemetry`), and `GrpcPlugin` (`vertebra.extensions.grpc`), with `TypeDependency` registration across every plugin.
- `SecurityPlugin` wires `JWTAuthGuard` (with `issuer` and `audience` claim checks), asymmetric `JWKSConfig` / `JWKSVerifier`, Cloud Run IAP (`SecurityConfig.enable_iap` with `jwt_audience`), signed double-submit CSRF guards (`CsrfConfig`, with tokens issued by `CsrfMiddleware.generate_token()`), `RateLimitConfig` token-bucket guards returning `TooManyRequestsException` with `Retry-After`, and `Principal.from_jwt`. `CsrfConfig` and `RateLimitConfig` take `exclude_paths`.
- `RateLimitConfig.trusted_proxy_hops` selects the `X-Forwarded-For` hop recorded by the nearest trusted proxy, counted from the right, and `RateLimitConfig.max_keys` bounds the tracked client keys. `key_header=None` applies one shared limit. `Retry-After` is the number of seconds until the next token.
- `JWTAuthGuard.verify_token` and `verify_header`, and `JWKSVerifier.verify_token`, `verify_token_sync`, and `verify_header`, take per-call `issuer=` and `audience=`. `JWTAuthGuard` exposes `issuer` and `audience`. The Litestar, Starlette, FastAPI, and Django security backends accept `issuer=` and `audience=`. Under `SecurityPlugin`, `SecurityConfig.jwt_issuer` and `jwt_audience` supply the expected values where the guard or verifier has none of its own.
- `CsrfMiddleware.verify_tokens(header_token, cookie_token)` checks a submitted token pair.
- `IapIdentitySource(min_refresh_interval_seconds=5.0)` limits key refetches for unknown key ids.
- `ZPagesConfig` and `ZPagesPlugin` configure `ZPagesRegistry`, `LameDuckController`, platform adapter discovery, `/rpcz` tracking keyed by route template (`GET /users/{uid:int}`, with unmatched requests under `unmatched`), order-independent `BrokerPlugin` `/brokerz` metrics, optional `mount_routes` registration, and worker adoption across `vtb run` and `vtb workers run`. `BrokerPlugin.register_zpages` and `BrokerPlugin.partition_id` are public.
- `TelemetryPlugin` records one HTTP span for every matched route, named by route template with `http.route` and `http.target` attributes, continues an inbound `traceparent`, and adds a `traceparent` response header unless the handler set one. `TelemetryConfig.open_span_capacity` bounds the spans awaiting a response. The plugin installs its logging handler when the first application starts and removes it when the last one shuts down; read it from `TelemetryPlugin.log_handler`.
- `Response.set_header_if_absent(name, value)` appends a response header in place.
- Native dispatch serializes `HTMXResponse` and `InertiaHttpResponse` directly through `to_fastpath_tuple()`, runs `before_send` hooks for them, and negotiates `InertiaResponse` returns into HTML / SSR, `X-Inertia` JSON, or `409 Conflict` responses when `InertiaPlugin` is registered. Handlers whose return annotation cannot be an `InertiaResponse` are left as they are, and `InertiaPlugin` uses the `SSRPlugin` client in either registration order.
- `HTMXResponse.to_headers()` writes dict trigger payloads as ASCII JSON, percent-encodes non-ASCII URLs, merges `extra_headers` by case-insensitive name, and raises `ValueError` naming a header whose value cannot be encoded.
- `vtb info`, `vtb routes`, and `vtb schema`. `CLIPlugin.on_cli_init` and `vertebra.cli` entry points add commands to `vtb`.
- `vertebra.framework.di` with `Provider`, `@provide`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry`, and `DIContext` across `app`, `request`, and `handler` scopes. Generator providers tear down in reverse order and receive the handler exception.
- Request parameter markers in `vertebra.framework.params`: `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`, and `SkipValidation`.
- `HTTPException` subclasses (`NotFoundException`, `PermissionDeniedException`, `ValidationException`, and others) and `WebSocketException`. `exception_handlers` on the app, routers, and routes resolve by status code and then by exception class hierarchy.
- `ProblemDetailsPlugin`, `ProblemDetailsConfig`, and `ProblemDetailsException` return RFC 9457 `application/problem+json` responses.
- `after_exception` and `before_send` hooks, and `Vertebra(debug=True)` error responses with the traceback.
- `vtb run` and `vtb dev` take `--log-format`, `--access-log/--no-access-log`, and `--access-log-format`, and read `level`, `format`, `access_log_enabled`, and `access_log_format` from `[tool.vertebra.logging]`.
- `vtb run` prints a startup summary with the app path, URL, mode, topology, workers, routes, and plugins, and exits with code 78 when the app fails to start.

### Changed

- `App` is renamed to `Vertebra` (`from vertebra import Vertebra`). There is no `App` alias.
- Handlers and providers no longer receive dependencies by parameter name or the reserved names `request`, `req`, `body`, `headers`, `query`, `path`, and `method`. Annotate `Request`, `State`, `SecurityContext`, or `Principal`, or use a dependency or parameter marker. `Provide`, `Inject`, and `Container` are removed in favor of `Provider`, `NamedDependency` / `TypeDependency`, and `DIRegistry`.
- `State` is a `dict` subclass.
- `mount_app_associations` is removed. Register `AppAssociationsPlugin(associations)` with `Vertebra(plugins=[...])` or `app.register(...)`.
- `CsrfMiddleware.verify_request` accepts only tokens issued by `generate_token()`, which signs them with `CsrfConfig.secret`. Every worker needs the same secret, and an empty secret raises `ValueError`.
- `RateLimiter` drops idle client keys once per window, and `RateLimitConfig` values below 1 raise `ValueError`.
- `JWKSVerifier` rejects a token that carries an `aud` claim when no audience is expected. Set `JWKSConfig.audience` or pass `audience=` to the verify call.
- The access log writes to `stderr` and is on by default when `stderr` is a terminal, using a concise `INFO  GET /items 200 1.4ms` line. `VERTEBRA_ACCESS_LOG=0` or `--no-access-log` turns it off, and `VERTEBRA_ACCESS_LOG=1` on a terminal selects the terminal format instead of `combined`.
- An exception mapped to a response by an `HTTPException` subclass or an `exception_handlers` entry is answered without a logged traceback. An unmapped exception logs one plain Python traceback and returns 500.
- The `error_handler` callback is called as `error_handler(request, exc)`.
- Worker processes configure logging from `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` and leave root handlers installed by the app in place. Rust tracing follows the same variables when `RUST_LOG` is unset.

### Fixed

- App-scoped generator dependencies are closed by `Vertebra.shutdown()`, and guard-resolved generator dependencies are torn down with the request.
- Errors raised in native dispatch and worker batch handling are logged with the request method and path instead of being dropped.
- App exception logs from ASGI, RSGI, WSGI, and native handlers include the Python traceback.
- `CodegenPlugin` commands registered through `on_cli_init` appear in `vtb --help` once, and plugin command groups keep the `vtb` help formatting.
- Optional and defaulted seed parameters (`Request | None = None`, `Principal | None = None`, `TypeDependency[Principal | None] = None`) and `msgspec.Struct` `default_factory` fields under `MsgspecDIPlugin` resolve to their defaults when absent from an active DI scope while raising `DIScopeError` for required absent seeds.
- `JWTAuthGuard` accepts a token whose `aud` claim matches the expected audience and rejects a token that carries `aud` when no audience is expected. A token with an `nbf` claim in the future is rejected.
- The `TraceContext` and `"trace_context"` dependencies resolve to the span `TelemetryPlugin` records for the request, and the `traceparent` response header carries the same span id.
- `from vertebra import FromHeader` and the other parameter markers import cleanly as the first `vertebra` import.
- A handler with two or more `FromHeader` parameters reads them from the request instead of answering 400.
- `TypeDependency[Client[Session]]` on a generic class resolves the provider registered for `Client`.

## 0.7.0

### Added

- Full Valibot v1 schema codegen (`ValibotGenerator`) on par with Zod 4: `v.pipe(v.number(), v.integer())`, `v.pipe(v.string(), v.uuid())`, `v.pipe(v.string(), v.isoDate())`, aware and naive ISO `date-time`, `time`, and `duration` validators, `v.picklist([...])` for string enums and string literal unions, `v.record(v.string(), ...)`, `v.optional(...)` for optional struct fields and defaulted handler parameters, strict `v.gtValue`/`v.ltValue` constraints, and flattened `v.pipe(...)` composition.
- Unified schema target configuration across `vtb js generate-types`, `BuildOrchestrator`, and `CodegenPlugin.emit_all`: select `zod`, `valibot`, `openapi`, and `protobuf` via `[tool.vertebra]` `codegen_targets` (`codegen-targets`, default `["zod"]`), override per run with repeatable `vtb js generate-types --target` (`-t`), or load from Python with `CodegenConfig.load()`.
- `DevMiddleware` and `TypeBridge` serve generated `schemas.valibot.ts` at `/__vertebra/schemas.valibot.ts` and include it in the asset version hash.

### Fixed

- `ValibotGenerator` preserves regex escape sequences (such as `\d` and `\w`) when emitting `v.regex(...)` literals for `pattern` constraints instead of doubling backslashes.
- Release PyPI publishing splits `upload_pypi` into a per-package matrix so each of the 13 packages mints its own 15-minute PyPI OIDC Trusted Publisher token instead of expiring partway through a serial upload.

## 0.6.0

### Added

- `AsyncHttpClient` and `SyncHttpClient` in `vertebra.utils.http_client` send outbound HTTP on a pooled Rust client with HTTP/2 and rustls. `address_policy` limits the addresses a client connects to: `"any"` (default), `"public"` (globally routable only), or `"private"` (also private and loopback, never link-local). The policy covers IP literals, resolved addresses, and redirect targets, and the restricted policies ignore proxy environment variables.
- `AnthropicProvider`, `OpenAIProvider`, `AzureOpenAIProvider`, `OpenAICompatibleProvider`, `OpenRouterProvider`, `OllamaProvider`, and `BedrockProvider` in `vertebra.agent.providers` stream model responses on `AsyncHttpClient`. `BedrockProvider` streams ConverseStream over REST with SigV4 signing in Rust. Credentials come from `api_key` or `AWS_BEARER_TOKEN_BEDROCK`, a `credentials_provider` returning `AwsCredentials`, constructor keys, the `AWS_*` environment variables, or the botocore chain when `vertebra-core[aws]` is installed. Replayed `redactedContent` stays a base64 string.
- The Rust ingress runs an SSE hub for agent streams. A worker publishes each event once, and the ingress frames, fans out, replays after `Last-Event-ID`, and closes the stream. `HubStreamBroker` publishes to it. With a Redis or Valkey `cache_url`, `HubStreamBroker` runs in shared mode: each event goes to a capped log in the store and is relayed to every ingress, so a reconnect on any process resumes after its `Last-Event-ID`.
- `grpc_unary_route` and `grpc_stream_route` in `vertebra.extensions.grpc.routes` serve unary and server-streaming protobuf methods from native routes; Rust frames each message and writes the trailers. `A2ABindingsConfig(grpc_ingress=True)` serves the A2A gRPC binding as native routes on the Vertebra listener.
- `App.publish_discovery_document` hands a static discovery document to the Rust ingress, which answers it with its ETag, `304`, `HEAD`, and CORS preflight without entering Python.
- Production builds write precompressed asset variants, and the asset server picks one by `Accept-Encoding`. `BuildConfig.precompress` (`precompress` under `[tool.vertebra]`) turns it off.
- `vtb build --tauri-sidecar --entry-kind {auto,server,command}` fixes how the sidecar starts; `auto` classifies the entrypoint by importing it once at build time.
- `WorkflowEngine(max_concurrent_steps=)` caps how many ready steps one round reserves and runs concurrently (default 16).
- `AgentPluginConfig(a2a_v03_only=True)` mounts only the A2A 0.3 slash-method protocol, without the optional A2A SDK.
- `Request.path_params` returns the matched path parameters, and `Request.headers_dict()` returns the request headers as a `dict`.
- `LiveStateTicketMount` on a native `App` serves its ticket POST and room sockets through the Rust ingress: Rust checks the transport, `Origin`, ticket, and session expiry and writes room frames to every socket without the GIL.

### Changed

- Generated Zod schemas use the Zod 4 API and require `zod` 4 or later: integers render as `z.int()`, UUIDs as `z.uuid()`, dates and datetimes as `z.iso.date()` and `z.iso.datetime()`, string enums as `z.enum()`, and records as `z.record(z.string(), value)`. Handler parameters with defaults are optional in generated schemas and types, and OpenAPI output carries `integer` and string formats.
- Processes a standalone script starts share one shared-memory connection broker without `vtb run`: the first process creates a named segment and exports `VERTEBRA_BROKER_SHM_NAME`, and child processes attach to it. `VERTEBRA_BROKER_POOL_SIZE` and `VERTEBRA_BROKER_MAX_OVERFLOW` size it.
- The `MCPTaskStore` and `CacheMCPTaskStore` state methods (`create`, `get`, `list_for_owner`, `require_input`, `submit_input`, `submit_input_responses`, `cancel`, `cancel_if_active`, `complete`, `fail`, `prune_expired`) are coroutines. Await them from tool code. `CacheMCPTaskStore` takes an `AsyncCacheStore`, and `close()` is `async def aclose()`.
- MCP, A2A, and `AgentChatController` turn streams on native routes attach to the ingress SSE hub. `MCPCore.log` reaches every live session, including streams held through another worker. On the hub transport, the counts returned by `MCPCore.log` and `notify_resource_updated` are the streams published to, not the clients that received the frame.
- Renamed the MCP session-revision constants exported from `vertebra.agent.mcp`: `MCP_FALLBACK_SESSION_VERSION` is `MCP_SESSION_PROTOCOL_VERSION`, `LEGACY_PROTOCOL_VERSIONS` is `SESSION_PROTOCOL_VERSIONS`, and `LEGACY_ONLY_METHODS` is `SESSION_ONLY_METHODS`. `NegotiatedProtocol.modern` is `NegotiatedProtocol.stateless`. The old names are removed.
- `GoogleGenAIProvider`, `JWKSVerifier`, `MCPStreamableHttpClient`, `MCPToolBridge`, the MCP stdio bridge, and `SESEmailBackend` send requests on the native pooled `AsyncHttpClient`. `GoogleGenAIProvider(client=...)` takes an `AsyncHttpClient`; `JWKSVerifier` and the A2A bridge take any `AsyncHttpRequester` or `SyncHttpRequester`. An injected MCP client must not follow redirects. `SESEmailConfig.http_transport` defaults to `"native"`.
- `GoogleGenAIProvider` streams the Gemini REST API in both API modes and takes `base_url` and `token_cache`. Replay state written by the SDK-based adapter is ignored.

### Fixed

- A shared-memory broker lease that timed out no longer lets the query run without a lease. The checkout waits up to the driver's `acquire_timeout` (30 seconds by default, previously a fixed 5) and raises `PoolExhaustedError`, closing any connection it opened, so the database never sees more connections than the budget allows.
- Async drivers no longer block the event loop while waiting for a shared-memory broker lease. A wait used to stall the whole loop, including the tasks holding leases, until the 5-second timeout. The four async adapters now share one lease path.
- SSE streams from `SseStreamBroker.open_stream` on native routes keep running past their first frame; the keepalive wait no longer needs a current asyncio task.
- Documentation diagrams display the image for the selected light or dark palette.

### Removed

- Removed the `vtb broker` command (`serve` and `status`). `vtb run` creates the shared-memory broker and hands it to its workers, and pooled drivers work in any Python process without a server. `BrokerHost` remains available as a library class.
- Removed the extras for frameworks and libraries an application installs itself: `litestar`, `starlette`, `fastapi`, `flask`, `django`, `django-spanner`, `sqlspec`, `adk`, `alchemy`, `sqlalchemy-duckdb`, `sqlalchemy-gcp`, `pydantic`, `attrs`, `polars`, `pandas`, and the Litestar plugin extras `queues`, `security`, `autowire`, `email`, `mcp`, `vite`, `asyncapi`, and `htmx`. Install the package itself (for example `uv add litestar-mcp`); using an integration without it raises `MissingDependencyError` naming that package. `pyyaml` is a core dependency, and the `a2a` extra installs `grpcio` without `grpcio-tools`.
- Removed the built-in `vertebra.agent.okf` and `vertebra.agent.knowledge_catalog` modules and their agent package exports. Use the [Open Knowledge Format tooling](https://github.com/open-knowledge-format/open-knowledge-format) for bundles and [Google Cloud Data Agent Kit](https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit) for publishing context sets.
- Removed the `httpx` and `google-genai` extras. `GoogleGenAIProvider(client=<genai.Client>)` no longer accepts an SDK client; pass an `AsyncHttpClient` or nothing. `UrllibBridgeTransport` is removed; the stdio bridge uses `PooledBridgeTransport`. `PushNotificationDispatcher(transport=...)` is removed; deliveries go to the configured URL on one native client that enforces the public address policy at connect time (the private policy, which still refuses link-local addresses, when `allow_insecure_webhooks` is set), and `http_client` must be an `AsyncHttpClient` with `address_policy="public"` unless `allow_insecure_webhooks` is set, which accepts any `AsyncHttpRequester`.

## 0.5.0

### Added

- Added runnable browser examples for server-sent live-state updates and for WebAssembly execution. [PR #165](https://github.com/cofin/vertebra/pull/165)

### Changed

- `vtb init` generates standalone route declarations and assembles them through `App(route_handlers=[...])` in both templates. The routing guide shows controllers, nested routers, and layered guards. [PR #165](https://github.com/cofin/vertebra/pull/165)
- The documentation examples expose importable apps or runnable workflows with commands and expected results. [PR #165](https://github.com/cofin/vertebra/pull/165)

### Fixed

- Native route registration keeps dependency injection and thread offload settings local to each registration, including when apps share a handler or one function declares multiple routes. [PR #165](https://github.com/cofin/vertebra/pull/165)

## 0.4.0

Performance, API-alignment, packaging, and documentation release delivering an adaptive Rust WSGI executor pool, zero-copy embedded bridge and HTTP ingress hot-path optimizations, SQLite SQLAlchemy fastpaths, lock-free per-loop async SHM broker handoff with single-waiter futex wakeups, lazy import-string mounts (`vtb run --mount`), clean-break domain naming and a config-first `vertebra.build.Bundler`, complete PyPI package metadata, and plain-English documentation with themed SVG diagrams.

### Added

- Lazy import-string application mounts (`app.mount("/path", "pkg.mod:app")`) and `vtb run --mount` CLI support ([PR #162](https://github.com/cofin/vertebra/pull/162)).
- Adaptive Rust `WsgiExecutor` thread pool with stall watchdog, batch-shared `Arc<WsgiServerConfig>`, GIL-safe shutdown, and serialized shared-memory response writes (`SHM_RESPONSE_LOCK`) ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Single-waiter SHM futex wakeup (`ShmLeaseTable::wake_one_waiter_seqcst`), `ShmLeaseTable::{wake_seq, partition_count, record_timeout, wait_for_wake}`, PyO3 `LeaseBroker::{wake_seq, partition_count, record_timeout, wait_for_wake_async}` over Tokio `spawn_blocking`, and unified FIFO per-event-loop `AsyncSHMBrokerTransport` local handoff with a single background cross-process watcher ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Lazy public bundler facade in `vertebra.build` (`Bundler`, `BundleConfig`, `BundleDevConfig`, `BundleResult`, `BundleOutput`, `SourceWatcher`, `IsolatedDeclarationsGenerator`, `minify_css`) with config-first `Bundler(config)` / `Bundler.from_config(...)` and context-managed dev-watcher teardown ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- `granian-rsgi-data-stdlib` (`asyncpg`) benchmark target on port `8170`, single-checkout/single-lease and sorted `row_id` update parity across `NativePostgresWorldDriver` and `StdlibPostgresWorldDriver`, and `--loop uvloop` on non-WSGI Granian data targets ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Stdlib SVG architecture diagram generator (`tools/docs/render_diagrams.py`, wired with `--check` into `Makefile`) emitting paired light/dark SVGs (`runtime-architecture`, `circuit-breaker`, `shm-broker`, `cloud-dialers`) under `docs/assets/diagrams/` ([PR #163](https://github.com/cofin/vertebra/pull/163)).

### Changed

- Right-sized non-free-threaded Embedded Tokio runtimes (`worker_threads = 1`) and consumer-aligned `RequestBatcher` sharding, added lock-free `BatchResponseSink`, zero-copy `PathAndQuery` in `InProcessRequest`, batch-locked `BridgeCorrelation::dispatch_bridge_vec`, and owned-buffer `ResponseSubmitter::submit_batch_flushed` across ASGI, RSGI, Native, and WSGI runners ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Optimized HTTP ingress, backpressure, SHM batching, PyO3 scopes, RSGI dispatch, and worker drain paths (`IdleTimeoutStream`, connection-pinned collector shards, single-pass `encode_header_map_compact`, borrowed `AdmissionPermit<'a>`, `CLOCK_MONOTONIC_COARSE`, `ShmDispatchScratch`, bitmask-drop `AsgiScope`, lazy `RsgiHttpProtocol`, eventfd-split `_on_notify_readable`/`_drain_batches`, merged native dispatch, and specialized single-argument extractors) ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Replaced `vertebra-sqlite` naive substring checks with single-pass comment/quote/bind-parameter-aware `analyze_statement_facts` to skip implicit `BEGIN IMMEDIATE` on read-only and non-transactional control `lazy_begin` queries (preserving `SAVEPOINT`), eliminated per-statement `mpsc::channel()` allocations in `SqlitePool` via locked `WorkerSlot::with_conn`, and defaulted SQLAlchemy SQLite `+vtb`/`+vtb_async` dialects to `max_readers=0` (honoring case-insensitive `?max_readers=` URL overrides and `connect_args`) ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Aligned public domain class names: renamed internal PyO3 awaitables to `EmptyAwaitable`, `ValueAwaitable`, and `TaskAwaitable`; replaced `SpecTree`/`SpecNode` with `PlanTree`/`PlanNode` in `vertebra.agent.planning`; moved `Agent`/`AgentGroup`/`AgentMessage` to `vertebra.agent.agents`; renamed `DynamicWorkflow`/`WorkflowNode`/`StepResult` to `Workflow`/`WorkflowStep`/`WorkflowStepResult`; standardized on protocol-neutral `ToolRegistry`, `BaseKeyValueStore`, `JSONRPCException`, normalized MCP/A2A/Email acronym casing, and `Sync*`/`Async*` symmetry (`SyncTenantConnectionScope`, `SyncBrokerStream`, `SyncBrokerPool`, `AsyncPostgresNotificationDriver`, `AsyncRESPStreamClient`); and removed `agent/spec.py`, unused `agent/config.py`, and stream-client aliases ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Published complete PyPI metadata across all 13 packages with `check_package_metadata.py`, hardened release workflows, overhauled `README.md` and `docs/` prose into plain English, and replaced linear Mermaid diagrams with themed SVGs ([PR #159](https://github.com/cofin/vertebra/pull/159), [PR #160](https://github.com/cofin/vertebra/pull/160), [PR #162](https://github.com/cofin/vertebra/pull/162), [PR #163](https://github.com/cofin/vertebra/pull/163)).
- Upgraded Python, Rust, TypeScript, and pre-commit dependencies via `make upgrade` (`advanced-alchemy 1.13.0b4`, `sqlspec 0.74.2`, `sqlalchemy 2.1.9`, `django 6.1.3`, `fastapi 0.165.0`, `granian 2.8.9`, `wasmtime 51.0.0`, `ruff 0.17.6`, `vite 8.4.0`, `vitest 5.1.2`, `@biomejs/biome 2.6.9`) ([PR #163](https://github.com/cofin/vertebra/pull/163)).

### Fixed

- Fixed `AsyncSHMBrokerTransport` lock re-entrancy deadlock under `asyncio.eager_task_factory` by spawning `_watch_broker_wakes` outside `_waiter_lock`, eliminated closed-loop retention in `WeakKeyDictionary`, bounded `local_wakes` credit against `watcher_seq` to prevent missed cross-process wakeups, skipped closed event loops in `_on_slot_freed`, paired `register_partition` `partition_count` increments with `Ordering::Release`, and preserved `total_timeouts` accounting for async timeouts ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Fixed SQLite WAL connection opening order (`busy_timeout` before checking journal mode, skipping redundant `PRAGMA journal_mode = WAL`) and kept `SqlitePool.in_transaction` synchronized strictly under the writer lock across raw SQL and pre-cancelled `commit`/`rollback` operations ([PR #163](https://github.com/cofin/vertebra/pull/163)).
- Fixed `PlanTree` leaf readiness, duplicate `ToolRegistry` exports, async SHM broker release deadlocks, PostgreSQL benchmark advisory seed locking, and optional `aiosqlite` benchmark gating ([PR #163](https://github.com/cofin/vertebra/pull/163)).

## 0.3.0

Release introducing 13 standalone Rust PyO3 database, storage, and bundler wheels, shared-memory connection broker with C-ABI capsules and standalone PEP 249 DB-API, QUIC HTTP/3 and progressive response streaming, shared-memory vector embeddings, active Google Cloud/AWS/Azure database dialers, MCP 2026-07-28 dual-mode sessions, `pyarrow`-free `ArrowCursor` C streams, integrated multi-protocol benchmarks, and cross-platform Windows/macOS release packaging.

### Added

- Standalone optional Rust PyO3 native driver wheels across all major engines: `vertebra-postgres` (including logical replication and PG14–18 conformance), `vertebra-oracle`, `vertebra-mssql`, `vertebra-mysql`, `vertebra-duckdb`, `vertebra-sqlite`, `vertebra-redis`, and `vertebra-valkey`, alongside `vertebra-bigquery` and `vertebra-spanner` ([PR #71](https://github.com/cofin/vertebra/pull/71), [PR #103](https://github.com/cofin/vertebra/pull/103), [PR #104](https://github.com/cofin/vertebra/pull/104), [PR #105](https://github.com/cofin/vertebra/pull/105), [PR #106](https://github.com/cofin/vertebra/pull/106), [PR #107](https://github.com/cofin/vertebra/pull/107), [PR #134](https://github.com/cofin/vertebra/pull/134), [PR #143](https://github.com/cofin/vertebra/pull/143)).
- Cross-process shared-memory connection broker with `BrokerEngineCapsule` C-ABI vtables, `0600` Unix domain socket `SCM_RIGHTS` attach (`BrokerAttachClient`/`BrokerAttachServer`), lease quarantine/reclamation, and standalone PEP 249 DB-API 2.0 wrappers (`vertebra.db.dbapi`) ([PR #141](https://github.com/cofin/vertebra/pull/141)).
- QUIC HTTP/3 listener (`--features http3` fail-loud gates), graceful shutdown drain, progressive HTTP/SSE/WebSocket response streaming, relocatable `vertebra-server` wheel binary, and event-loop diagnostics (`LoopBackend` across `uvloop`/`zuvloop`/`rloop`) ([PR #65](https://github.com/cofin/vertebra/pull/65), [PR #121](https://github.com/cofin/vertebra/pull/121), [PR #138](https://github.com/cofin/vertebra/pull/138), [PR #146](https://github.com/cofin/vertebra/pull/146)).
- Multicloud object storage plane (`vertebra-storage`) with content-integrity receipts, verified reads, streaming Arrow writes, bulk transfers, and wheel isolation ([PR #101](https://github.com/cofin/vertebra/pull/101), [PR #126](https://github.com/cofin/vertebra/pull/126)).
- `pyarrow`-free `ArrowCursor` C-stream exports, AWS SigV4 (RDS/Aurora DSQL) and Azure Entra database dialers with retry logic, OIDC ID token cache (`SyncGcpIdTokenCache`/`AsyncGcpIdTokenCache`), HTTP/2 Vertex transport, and OKF Dataplex Knowledge Catalog sync ([PR #92](https://github.com/cofin/vertebra/pull/92), [PR #132](https://github.com/cofin/vertebra/pull/132), [PR #146](https://github.com/cofin/vertebra/pull/146), [PR #148](https://github.com/cofin/vertebra/pull/148)).
- MCP 2026-07-28 dual-mode sessions, SSE subscriptions, skills/UI metadata, WebMCP bridge, and CLI bridge ([PR #94](https://github.com/cofin/vertebra/pull/94), [PR #133](https://github.com/cofin/vertebra/pull/133)).
- Integrated multi-protocol and standalone adapter benchmark matrix (`tools.benchmarks` with DuckDB store, `oha`/`h2load`/`ghz`/`k6` drivers, RustFS/Floci/Azurite fixtures) and live zero-skip database conformance lanes ([PR #135](https://github.com/cofin/vertebra/pull/135), [PR #147](https://github.com/cofin/vertebra/pull/147)).
- Shared-memory vector storage and SIMD kernels in `vertebra-core` (`VectorSlab` with `VTBVSLAB` header, set-associative seqlock `VectorCache`, `SimilarityMatch`, `StaticEmbedderCore`, Matryoshka Representation Learning `mrl_truncate_and_normalize_f32`, `quantize_f32_to_int8`, `quantize_f32_to_binary`, and SIMD cosine/dot/L2/Hamming `top_k_*` search) ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Zero-copy PEP 3118 buffer protocol types `VectorView` and `VectorBatchView` in `vertebra._vertebra` with `.truncate()`, `.quantize("int8" | "binary")`, `.top_k()`, `.to_pgvector_bytes()`, `.to_oracle_bytes()`, `.to_sqlite_blob()`, and `.to_arrow_shm()` ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Binary database vector codecs for PostgreSQL `pgvector` (`encode_pgvector_f32`, `decode_pgvector_f32`, `encode_pgvector_f16`, `decode_pgvector_f16`, `encode_pgvector_bit`, `decode_pgvector_bit`), Oracle 26ai `VECTOR` (`0xDB` binary wire format via `encode_oracle_vector_f32`, `decode_oracle_vector_f32`, `encode_oracle_vector_int8`, `encode_oracle_vector_binary`), and SQLAlchemy `Vector` type bind/result pushdown ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Native HTTP/2 gRPC 5-byte Length-Prefixed Message (LPM) packed-`f32` protobuf framing (`encode_gemini_embed_grpc_frame`, `decode_gemini_embed_grpc_frame`, `decode_gemini_embed_grpc_frame_to_batch`) in `vertebra-http` and `vertebra._vertebra` ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Google-first, SQL pushdown, and local shared-memory embedding providers in `vertebra.embeddings`: `Embedder`, `VertexEmbedder`, `GeminiEmbedder`, `PushdownEmbedder` (wrapping adapter-owned `BigQueryEmbeddingPushdown`, `SpannerEmbeddingPushdown`, `PostgresEmbeddingPushdown`, and `OracleEmbeddingPushdown`), `RemoteEmbedder`, `create_embedding_grpc_service`, `GemmaEmbedder` (with `fp16` activation overflow guard), `FastEmbedder`, `StaticEmbedder`, `EmbeddingBroker` (single `1x` RAM model hosting across workers, `BackendFactory`, token-budgeted length-sorted dynamic batching, and `3.14t`/`3.15t` subprocess GIL quarantine), `EmbeddingError`, and `ModelSpec` catalog ([PR #64](https://github.com/cofin/vertebra/pull/64), [PR #75](https://github.com/cofin/vertebra/pull/75), [PR #76](https://github.com/cofin/vertebra/pull/76)).
- Active Google Cloud Application Default Credentials (ADC) token cache and refresh provider (`GcpTokenSnapshot`, `GcpAuthSource`, `SyncGcpTokenCache`, `AsyncGcpTokenCache`, `RefreshingGcpCredentialProvider`) in `vertebra-core`, `vertebra-storage`, and `vertebra.storage` with explicit OAuth scopes, proxy environment support, `300s` proactive refresh skew, single-flight refresh deduplication, generation-checked `401` invalidation, and automatic DuckDB `CREATE OR REPLACE SECRET` token rotation in `SyncDuckDBDriver` and `AsyncDuckDBDriver` ([PR #64](https://github.com/cofin/vertebra/pull/64), [PR #77](https://github.com/cofin/vertebra/pull/77)).
- Standalone optional Rust PyO3 Google Cloud database wheels `vertebra-bigquery` (`vertebra._bigquery`, `[bigquery]`) and `vertebra-spanner` (`vertebra._spanner`, `[spanner]`) powered by official `google-cloud-bigquery` and `google-cloud-spanner` crates, zero-copy `ShmCapsule` `VTBARROW` cursors, `SpannerConfig.admin_endpoint` REST DDL, `ca_pem` custom CA support, and multi-base exceptions (`GoogleCloudError`, `GoogleCloudAuthError`, `SpannerError`, `SpannerAbortedError`, `BigQueryError`, `BigQueryRowError`, `TaskPanicError`) ([PR #71](https://github.com/cofin/vertebra/pull/71), [PR #77](https://github.com/cofin/vertebra/pull/77)).
- Per-engine database adapter packages under `vertebra.db.adapters.<engine>`, native statement pipelining (`SyncPipelineCapable`, `AsyncPipelineCapable`, `driver.pipeline()`), adapter-owned `ToolProvider` implementations (`BigQueryToolProvider`, `SpannerToolProvider`) consumed via `vertebra.agent.tools.build_tools`, `SpannerQueueBackend`, and `ChannelBus` ([PR #71](https://github.com/cofin/vertebra/pull/71), [PR #72](https://github.com/cofin/vertebra/pull/72), [PR #73](https://github.com/cofin/vertebra/pull/73), [PR #76](https://github.com/cofin/vertebra/pull/76)).
- Consolidated `vtb ai` CLI group (`vertebra.cli.ai`) providing `vtb ai models list|pull|stage|warm` and `vtb ai mcp serve|bridge` ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Co-located background `WorkerRunner` execution in `vtb run` and `vtb dev` via `--with-workers`, `--queues`, `--lane-concurrency`, and `[tool.vertebra.workers]` in `pyproject.toml`, plus `--oneshot` and `--payload` in `vtb workers run` (`execute_worker_cli`) ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Automatic default `AgentInterface` synthesis (`protocol_binding="JSONRPC"`, `protocol_version="1.0"`) on `AgentCard` and dynamic request-origin URL resolution (`Forwarded`, `X-Forwarded-Proto`, `X-Forwarded-Host`, `Host` with `Vary` response headers) in `A2AHttpHandler` and `A2AService` ([PR #64](https://github.com/cofin/vertebra/pull/64)).

### Changed

- Replaced blocking `runtime().block_on(...)` calls in `vertebra-storage` async PyO3 operations with non-blocking Tokio `spawn_rust_task` execution (`TaskCompletionCallback`) ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Replaced top-level `vtb mcp` CLI command group with `vtb ai mcp` (`serve` and `bridge`) ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Made browser WebMCP exposure opt-in per tool (`mcp_tool(webmcp=True)`, `Tool(webmcp=True)`), disabled `VertebraConfig.swap_memory_channels` and `swap_memory_response_cache` by default, replaced `TenantScopeConfig.guc_name` with `setting_name` plus adapter-owned session SQL, and scoped Redis/Valkey key-value store clearing to `SCAN` + `UNLINK` under `key_prefix` ([PR #75](https://github.com/cofin/vertebra/pull/75), [PR #76](https://github.com/cofin/vertebra/pull/76)).
- Updated brand logo and icon assets (`docs/assets/`) to an isometric axial vertebrae mark (`#EDB641`), pinned persistent `VERTEBRA / <Current Page>` header context in `docs/stylesheets/extra.css`, and split usage documentation into 14 focused topic guides under `docs/usage/` ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Updated `.github/dependabot.yml` to use native `bun` and `uv` package ecosystems with grouped minor/patch updates and `open-pull-requests-limit: 1`, gated CI test matrices on `lint` with `fail-fast: true` in `.github/workflows/ci.yml`, and upgraded workspace dependencies via `make upgrade` (`anyio`, `bump-my-version`, `platformdirs`, `pytest-databases`, `python-dateutil`, `sqlparse`, `crc32fast`) ([PR #64](https://github.com/cofin/vertebra/pull/64)).

### Fixed

- Fixed `dorny/paths-filter@v4` shallow-clone `git fetch` failure on `push` events to `main` by setting `fetch-depth: 2` in `.github/workflows/ci.yml`, and removed failing `git push` commit step from `.github/workflows/benchmark.yml` ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Scoped `[tool.bumpversion.files]` search/replace in `pyproject.toml` to `version = "{current_version}"` so `make release` does not rewrite dependency version floors, and automated `uv.lock` and `Cargo.lock` synchronization in `Makefile` `release`/`pre-release` targets ([PR #64](https://github.com/cofin/vertebra/pull/64)).
- Enforced `ConfirmationGate` caller and argument hash binding across `MCPService`, `AgentRuntime`, and `vertebra.agent.tools.build_tools`, hardened `EventLoopPool.stop` and `VERTEBRA_ASGI_BATCH_TIMEOUT` (`504 Gateway Timeout`), and isolated optional native wheel manifests (`vertebra-bundler`, `vertebra-storage`, `vertebra-bigquery`, `vertebra-spanner`) ([PR #75](https://github.com/cofin/vertebra/pull/75), [PR #76](https://github.com/cofin/vertebra/pull/76), [PR #77](https://github.com/cofin/vertebra/pull/77)).
- Removed silent in-memory database driver fallbacks, consolidated duplicated driver/extension code onto `sqlspec 0.74.1` and `advanced-alchemy 1.13.0b3`, repaired release wheel packaging (`delocate-wheel` `@rpath` on macOS, `delvewheel` namespace packaging and memory queue default on Windows MSVC), and cleared Windows Rust/Python warnings ([PR #102](https://github.com/cofin/vertebra/pull/102), [PR #144](https://github.com/cofin/vertebra/pull/144), [PR #153](https://github.com/cofin/vertebra/pull/153), [PR #155](https://github.com/cofin/vertebra/pull/155), [PR #156](https://github.com/cofin/vertebra/pull/156), [PR #157](https://github.com/cofin/vertebra/pull/157), [PR #158](https://github.com/cofin/vertebra/pull/158)).

## 0.2.0

Comprehensive release introducing zero-copy serialization bridges, real-time database channels, Advanced Alchemy object storage and cache services, bidirectional Protobuf/gRPC tooling, multi-framework extensions, OpenAPI documentation portals, WebMCP auto-registration, and modernized repository security tooling.

### Added

- Zero-copy C-API `msgspec` bridge and vectorized row serialization via `Request.decode_msgspec`, `WsgiInput.decode_msgspec`, `AsgiScope.decode_msgspec`, `hydrate_rows_vectorcall`, and thread-local scratch arenas in `_zero_copy.py` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Direct struct-to-wire response serialization via `encode_msgspec_response` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Real-time database-backed channels via `DatabaseChannelDriver`, `DatabaseChannelConfig`, `DatabaseChannelSubscription`, and `DatabaseChannelPublisher` supporting PostgreSQL `LISTEN`/`NOTIFY`, MySQL advisory locks, SQLite WAL triggers, and message queuing ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Advanced Alchemy object storage and async cache integrations via `ObjectStorageBackend`, `ObjectStorageConfig`, `ObjectStorageFileService`, `AsyncCacheManager`, `AsyncCacheConfig`, and `ZeroCopyServiceMixin` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Bidirectional Protobuf/gRPC tooling and Length-Prefixed Message (LPM) framing via `ProtobufParser`, `ProtobufPythonGenerator`, `ProtobufTypeScriptGenerator`, `ProtobufGenerator.from_routes`, `encode_lpm_frame`, and `decode_lpm_frame` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Multi-framework extensions for Starlette (`vertebra.extensions.starlette.StarletteExtension`), FastAPI (`vertebra.extensions.fastapi.FastAPIExtension`), Flask (`vertebra.extensions.flask.FlaskExtension`), and Django (`vertebra.extensions.django.DjangoExtension`) ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Six native Django database backends with Arrow acceleration via `DatabaseWrapperMixin`, `ArrowQuerySetMixin`, `VertebraPostgresBackend`, `VertebraMysqlBackend`, `VertebraSqliteBackend`, `VertebraOracleBackend`, `VertebraMssqlBackend`, and `VertebraDuckdbBackend` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Unified interactive API documentation portals via `OpenAPIPortal` and `DocsPortal` supporting Scalar, Swagger UI, ReDoc, Stoplight Elements, and RapiDoc with AsyncAPI 3.0 and MCP discovery ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- WebMCP auto-registration and browser discovery via `registerWebMCPTools`, `WebMCPManifest`, and `/.well-known/webmcp.json` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Automated weekly dependency update configuration via Dependabot (`.github/dependabot.yml`) for GitHub Actions, Cargo, npm, and pip ecosystems ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Automated GitHub Actions security workflow (`.github/workflows/security.yml`, `.github/zizmor.yml`) with Zizmor analysis and GitHub Advanced Security SARIF reporting ([PR #58](https://github.com/cofin/vertebra/pull/58)).

### Changed

- Decoupled `vertebra.extensions.litestar` from internal `vertebra.framework.*` modules, routing shared routing primitives through `vertebra.server._routing` (`RouteMatch`, `RouteEntry`, `compile_route_pattern`, `match_path`) ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Removed redundant `framework` optional dependency extra from `pyproject.toml` now that `msgspec>=0.18` is a core runtime dependency ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Modernized all GitHub Actions workflows (`.github/workflows/*.yml`) to latest major versions (`actions/checkout@v7`, `astral-sh/setup-uv@v7`, `dorny/paths-filter@v4`, `actions/upload-artifact@v7`, `actions/download-artifact@v8`, `softprops/action-gh-release@v3`, `pypa/cibuildwheel@v4.3.5`) on Node 24 runners with credential persistence hardening ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Upgraded workspace dependencies via `make upgrade` (including `pytest-databases`) ([PR #58](https://github.com/cofin/vertebra/pull/58)).

### Fixed

- Handled dynamic code object syntax errors in `coverage xml` generation by enabling `ignore_errors = true` in `pyproject.toml` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Restored `@vertebra/client/router` export documentation parity in `docs/reference/typescript-client.md` ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Fixed TypeScript `WebMCPManifest` vs `RegisterWebMCPOptions` options typing union resolution in `src/ts/vertebra-client/src/webmcp.ts` for DTS builds ([PR #58](https://github.com/cofin/vertebra/pull/58)).
- Fixed wheel bundle sync fallback handling when local distribution wheels are present in debug environments ([PR #58](https://github.com/cofin/vertebra/pull/58)).

## 0.1.0

Initial release of Vertebra (`vertebra-core` on PyPI).

### Added

- Native Rust HTTP ingress and IPC runtime (`vertebra-core`, `vertebra-http`) supporting Hyper HTTP/1.1 and HTTP/2, ALPN TLS, optional HTTP/3 over QUIC, and gRPC wire framing.
- Zero-copy shared-memory IPC runtime supporting dual topologies (`Embedded` and `Shm`) with container-aware ring sizing and `/tmp/vtb-*` overflow fallback.
- Python application framework (`vertebra.framework`) supporting native handlers (`RequestBatch`, `Request`, `Response`, `Headers`), ASGI 3.0 (`AsgiRunner`), RSGI 1.6 (`RsgiAdapter`), and PEP 3333 WSGI (`WsgiAdapter`).
- Free-threaded Python 3.14t and 3.15t support across native PyO3 extensions (`vertebra._vertebra`, `vertebra._bundler`, `vertebra._storage`) with `gil_used = false` and PEP 810 lazy module exports.
- Native multicloud object storage (`vertebra.storage`, `_storage`) wrapping `object_store` with AWS S3, Google Cloud Storage, Azure Blob, OCI, and Cloudflare R2 presigning and transfer tracking.
- Shared-memory database and cache data plane (`vertebra.db`, `_vertebra`) across PostgreSQL, MySQL, SQLite, Oracle Thin TNS, SQL Server TDS, DuckDB, Redis, and Valkey RESP3.
- Full-stack TypeScript client SDK (`@vertebra/client`) with HTTP, WebSocket, SSE, HMR, and LiveState synchronization across React, Vue, Svelte, Angular, and HTMX adapters.
- Developer CLI toolchain (`vtb`) providing `run`, `dev`, `init`, `js`, `build`, and `mcp bridge` commands.
