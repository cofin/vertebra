---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
parent_flow: v011-issues-naming-cleanup-perf
chapter_id: ch03-testing-static-live-wasm
title: "Testing Mounts and WebSockets, Static and SPA Plugins, LiveState Projection, and WASM Timeout"
description: "Deliver open GitHub issues #315, #308, #309, and #311 across test clients, native static and SPA serving, per-viewer LiveState projection, and WASM exports policy validation."
status: stable
state: completed
has_chapters: false
chapters: []
current_chapter: ch03-testing-static-live-wasm
current_task: null
planning_status: complete
depends_on_chapters:
  - ch01-naming-sweep
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:27:00Z"
tags:
  - testing
  - static-files
  - spa
  - live-state
  - wasm
sources:
  - id: src-root-spec
    resource: .agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md
    title: "Root v0.11 Specification"
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier"
  - id: src-test-client
    resource: src/py/vertebra/testing/_client.py
    title: "In-process SyncTestClient and AsyncTestClient"
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application mounts and offload plan"
  - id: src-config
    resource: src/py/vertebra/framework/_config.py
    title: "Mutable pre-freeze AppConfig"
  - id: src-offload
    resource: src/py/vertebra/server/_offload.py
    title: "Framework-neutral static mount offload schema"
  - id: src-build-assets
    resource: src/py/vertebra/build/_assets.py
    title: "AssetManifest, EarlyHintsSpec, and protected metadata checks"
  - id: src-http-assets
    resource: src/rs/vertebra-http/src/assets.rs
    title: "Rust static asset serving and protected metadata checks"
  - id: src-http-server
    resource: src/rs/vertebra-http/src/server.rs
    title: "Rust StaticAssetMount prefix matching"
  - id: src-http-response
    resource: src/rs/vertebra-http/src/response.rs
    title: "Rust try_intercept_static_mounts and SPA fallback routing"
  - id: src-live
    resource: src/py/vertebra/framework/live.py
    title: "LiveState and LiveStateRoom wire protocol"
  - id: src-realtime-auth
    resource: src/py/vertebra/framework/realtime_auth.py
    title: "LiveStateTicketMount and RoomSocket authorization"
  - id: src-realtime-worker
    resource: src/py/vertebra/server/_realtime.py
    title: "Worker realtime connection registry"
  - id: src-wasm
    resource: src/py/vertebra/wasm/__init__.py
    title: "WASMPluginHost and WASMSandboxPolicy validation"
---

# Chapter 03 — Testing Mounts & WebSockets, Static & SPA Plugins, LiveState Projection, and WASM Timeout

<!-- truth: start -->
- Delivers `REQ-05` (`#315`), `REQ-06` (`#308`), `REQ-07` (`#309`), and `REQ-08` (`#311`) against the post-`ch01-naming-sweep` public surface (`SyncTestClient`, `AsyncTestClient`, `TypeCodecRegistry`).
- Adds longest segment-boundary mount dispatch (with and without app middleware), mount lifespans, cookie forwarding, and `websocket_connect` (`SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, `WebSocketDenialError`) to `vertebra.testing`.
- Ships `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin` in `src/py/vertebra/framework/static.py` with `AppConfig.static_mounts`, `Vertebra.build_offload_plan()`, Rust `exclude_prefixes` and cache/compression offload parity, and `tauri.conf.json` / `.vertebra/` metadata blocking.
- Disk `index.html` SPAs (`html_mode=True`) register zero Python routes and match Rust unmatched-route fallback; dynamic `AssetManifest` and custom `index_file` SPAs (`html_mode=False`) exclude `index_file` from Rust offload and register internal `GET`/`HEAD` fallback routes via `on_app_ready`.
- Adds per-viewer snapshot and delta projection (`FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, `BATCH_PATCH`), canonical unprojected `_history`, attached `viewer_channel` detach under `threading.Lock`, and channel-aware 2-arg `subscribe(room, viewer_channel)` on `LiveStateRoom`, `LiveStateTicketMount`, and `RealtimeConnections`, keeping the unprojected fast path untouched.
- Permits positive custom `epoch_timeout_ms` in `WASMPluginHost` when `exports_mode=True` while keeping `allow_network`, `allowed_preopen_dirs`, `env_vars`, and `wasmtime` epoch checks fail-closed.
- Runs in Step 2 of the cross-chapter DAG in parallel with `ch02-auth-security-sqlspec` and `ch04-build-pipeline-and-webmcp` after `ch01-naming-sweep`, before `ch06-performance-optimizations`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Application developers gain in-process testing of mounted sub-apps and WebSockets (`#315`) plus native static and SPA plugins (`#308`). They also gain per-viewer `LiveStateRoom` projection (`#309`) and custom `epoch_timeout_ms` in WASM `exports_mode` (`#311`). This chapter implements `REQ-05` through `REQ-08` from the root specification [^src-root-spec] and verified seams in the research dossier [^src-research].

Execution begins in Step 2 after `ch01-naming-sweep` finishes, running in parallel with `ch02-auth-security-sqlspec` and `ch04-build-pipeline-and-webmcp` on separate files before `ch06-performance-optimizations`. Every worksheet targets final domain names, including `SyncTestClient` in `src/py/vertebra/testing/_client.py` [^src-test-client] and `TypeCodecRegistry` in `src/py/vertebra/wasm/__init__.py` [^src-wasm].

## 2. Requirements, Concrete Contracts & Architecture

### `REQ-05` — Test Client Mounts & WebSocket Upgrades (`#315`)

- **Mount resolution (`t01`)**: Add `src/py/vertebra/testing/_mounts.py` compiling `app.mounts` [^src-app] into longest-prefix-first `CompiledTestMount` entries with recursive `children` compiled once. Resolve lazy `module:attr` and `module:factory()` strings once via `resolve_mount_target`. Match prefixes at segment boundaries so `/api` matches `/api` and `/api/items` without matching `/apiv2`.
- **Protocol, middleware & lifespan parity (`t01`)**: Dispatch matched mounts inside `_dispatch_middleware_endpoint` as well as no-middleware `_dispatch_async` and `_dispatch_sync`, preserving per-request `(scheme, netloc)` from `_prepare_request`. Dispatch nested `Vertebra` mounts through cached nested clients threading accumulated `root_path`, ASGI mounts via `AsgiReceive`/`AsgiSend` with `scope["state"]`, WSGI mounts via `WsgiAdapter`, and RSGI mounts directly via `request.rsgi_scope`/`request.rsgi_protocol` so `raise_server_exceptions=True` propagates errors and forwards client addresses. Enter and exit mount lifespans in LIFO order when `run_lifespan=True`, updating `mount.lifespan_state.update(await lifespan.startup())`. Update client cookies from mount `Set-Cookie` headers and refresh mounts whenever `len(app.mounts)` changes.
- **WebSocket sessions (`t02`)**: Add `src/py/vertebra/testing/_websocket.py` exporting `WebSocketDenialError`, `SyncWebSocketTestSession`, and `AsyncWebSocketTestSession`, re-exported from `vertebra.testing`. Walk precompiled `mount.children` in `resolve_websocket_mount` so nested mounts preserve accumulated `root_path` and started `lifespan_state`. Add `websocket_connect(url, *, subprotocols=(), params=None, headers=None, cookies=None, client=None, extensions=None)` on `SyncTestClient` and `AsyncTestClient` [^src-test-client]. Support `send_text`, `send_bytes`, `send_json`, `receive_text`, `receive_bytes`, `receive_json`, `close`, `accepted_subprotocol`, `accepted_headers`, `close_code`, and `close_reason`. Preserve pre-upgrade `websocket.http.response.*` denials in `WebSocketDenialError` (subclassing `WebSocketDisconnect` with `status_code` and `response`) and preserve close codes `4401`, `4403`, and `1013` on both pre-accept and post-accept `websocket.close`.

### `REQ-06` — Native `StaticFilesPlugin` & `SPAPlugin` (`#308`)

- **Rust offload & metadata parity (`t03`)**: Add `exclude_prefixes`, `precompressed`, `immutable_max_age_secs`, and `default_max_age_secs` with explicit defaults to `StaticMountConfig` in `src/rs/vertebra-http/src/config.rs`, and wire them onto `StaticAssetMount` and `StaticAssetServeConfig` in `src/rs/vertebra-http/src/server.rs` [^src-http-server]. Enforce segment-boundary `is_excluded(req_path)` inside `StaticAssetMount.match_relative_path`. Update `try_intercept_static_mounts` in `src/rs/vertebra-http/src/response.rs` [^src-http-response] to check `resolve_route` and `accepts_spa_fallback` for every `html_mode` mount. Update `src/rs/vertebra-http/src/assets.rs` [^src-http-assets] so non-`html_mode` mounts never serve disk `index.html` on root, trailing slashes trim cleanly like Python, and `is_protected_build_metadata` blocks `tauri.conf.json` and any `.vertebra` segment. Update `src/rs/vertebra-http/tests/it/server.rs` for the new `StaticMountConfig` fields.
- **Python offload & metadata parity (`t04`)**: Add `"tauri.conf.json"` to `PROTECTED_METADATA_FILENAMES` and update `is_protected_build_metadata_path` in `src/py/vertebra/build/_assets.py` [^src-build-assets] to match Rust normalization, compression-suffix stripping, traversal checks, and `.vertebra` segment blocking. Add `exclude_prefixes: tuple[str, ...] = ()`, `precompressed: bool = True`, `immutable_max_age: int = 31_536_000`, and `default_max_age: int = 0` to `StaticMountOffloadSpec` in `src/py/vertebra/server/_offload.py` [^src-offload] and serialize them in `OffloadPlan.to_server_config()`. Add `static_mounts: list[StaticMountOffloadSpec]` to `AppConfig` in `src/py/vertebra/framework/_config.py` [^src-config].
- **StaticFilesPlugin (`t05`)**: Add `StaticFilesConfig` and `StaticFilesPlugin(InitPlugin)` in `src/py/vertebra/framework/static.py`, lazily re-exported from `vertebra.framework`. Store `self._static_mounts` on `Vertebra`, emit `static_mounts` from `Vertebra.build_offload_plan()` [^src-app], and skip the dev welcome route when a static mount covers `"/"`. Serve Python fallback requests via middleware (zero routes registered) that bypasses immediately when `is_rust_offload_active()` is `True`. Validate both raw undecoded paths and `urllib.parse.unquote` output before filesystem resolution, and enforce symlink confinement (`follow_symlinks=False`) and metadata blocking. Serve `.wasm` as `application/wasm`, negotiate `.zst` > `.br` > `.gz` honoring `q=0` with `Vary: Accept-Encoding`, emit weak `ETag` / `304`, and apply immutable `Cache-Control` for fingerprinted assets.
- **SPAPlugin & manifest shells (`t06`)**: Add `SPAConfig` and `SPAPlugin(InitPlugin)` to `src/py/vertebra/framework/static.py` and lazy exports in `vertebra.framework`. For disk `index.html` SPAs (`html_mode=True`), register zero Python routes and serve fallback only on unmatched routes (`request.handler_id == 0`, not mount-matched). Match Rust `accepts_spa_fallback` (`Sec-Fetch-Dest` or `Accept: text/html`), rejecting `Accept: application/json`, `Accept: */*`, and missing extensioned assets. For dynamic `AssetManifest` shells and custom `index_file` SPAs (`html_mode=False`), exclude `index_file` from Rust offload when `manifest` is active. Register explicit internal `GET`/`HEAD` fallback routes (`include_in_schema=False`) via `on_app_ready` so Rust ingress forwards `/`, `/index.html`, and unmatched SPA navigations to Python for CSP nonces and `EarlyHintsSpec` `Link` headers.

### `REQ-07` — Per-Viewer `LiveStateRoom` Projection & Redaction (`#309`)

- **Room projection engine (`t07`)**: Add `LiveState.field_name(field_id)` and `StateOpcode.BATCH_PATCH` support in `LiveState.apply_delta` in `src/py/vertebra/framework/live.py` [^src-live]. Extend `LiveStateRoom.__init__` with optional `project_snapshot`, `project_delta`, and `viewer_key` callbacks. Add `is_projected`, `resolve_viewer_key(principal)`, `viewer_channel(principal=None)`, `attach_viewer(principal)`, `detach_viewer(viewer_channel)`, `project_frame(frame, principal=None)`, `encode_sync_response(principal=None)`, and `handle_client_frame(raw_bytes, *, principal=None, publish_fn=None)`. Keep the unprojected path identical with zero viewer-map or lock allocations. When projected, guard `_viewers` with a `threading.Lock`, snapshot `list(self._viewers.items())` before awaiting `publish_fn`, and record canonical unprojected deltas once in `_history`. Fan projected deltas (`FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, `BATCH_PATCH`) across active viewer channels (`f"{channel}#{viewer_key}"`) and suppress frames when `project_delta` returns `None`.
- **Mount & worker integration (`t08`)**: Update `LiveStateTicketMount` [^src-realtime-auth] and `RealtimeConnections` [^src-realtime-worker] to attach viewers on socket open and detach by recorded `viewer_channel` on close, prune, or ASGI exit. Pass `principal` into `handle_client_frame` and return per-viewer private topics from `room_topic(socket)`. Extend `LiveStateTicketMount.__init__` `subscribe` to accept channel-aware 2-arg `subscribe(room, viewer_channel)` (forwarding pre-projected bytes once without double-projecting) alongside legacy 1-arg `subscribe(room)` for unprojected or raw streams. Raise `ImproperConfigurationError` if 1-arg `subscribe` is paired with a projected `has_publisher` room. Keep `recheck_socket` and `_same_room` revoking access when the channel or visibility group changes.

### `REQ-08` — Custom `epoch_timeout_ms` in `WASMPluginHost` `exports_mode` (`#311`)

- **Policy validation fix (`t09`)**: Update `_validate_policy_support` in `src/py/vertebra/wasm/__init__.py` [^src-wasm] so custom positive `epoch_timeout_ms` values succeed when `exports_mode=True`. Keep `WASMSandboxPolicy.__post_init__` rejecting `epoch_timeout_ms <= 0`, keep `allow_network=True`, `allowed_preopen_dirs`, and `env_vars` fail-closed in `exports_mode=True`, and keep `wasmtime` epoch capability checks unchanged when `exports_mode=False`.

### Non-Goals / Out-of-Scope

- Do not add `TestClient = SyncTestClient` compatibility aliases or alter `ch01-naming-sweep` renames.
- Do not change Rust `src/rs/vertebra-http/src/realtime.rs` protocol framing; private `#`-delimited viewer topics already satisfy `is_private_topic`.
- Do not register Python routes for `StaticFilesPlugin` or disk `index.html` `SPAPlugin` (`html_mode=True`), where Rust serves SPA fallback directly.
- Do not add `ch06-performance-optimizations` changes (`__slots__` on `LiveState`, lazy imports in `_app.py`, or `PathBuf` cache tuning in `assets.rs`).
- Do not touch sibling chapters, build pipeline modules (`ch04`), or auth/SQLSpec modules (`ch02`).

### Failure Modes / Invariants

- **Mount prefix & SPA isolation**: Both mount matching and `exclude_prefixes` match at `/` segment boundaries only (`/api` excludes `/api` and `/api/x`, never `/apiv2`), and matched API route `404` responses are never overwritten with SPA HTML.
- **Fail-closed static security**: Protected metadata (`manifest.json`, `.vite/manifest.json`, `ssr-manifest.json`, `.vite/ssr-manifest.json`, `hot`, `.litestar.json`, `tauri.conf.json`, and any `.vertebra` segment) returns `404` and never falls back to `index.html`. Raw and percent-encoded traversal (`%2e%2e`, `%2f`, `%5c`, `%00`, `%2evertebra`) and symlink escapes also return `404`.
- **Unprojected LiveState fast path**: When `project_snapshot is None` and `project_delta is None`, `LiveStateRoom` encodes once, allocates no viewer map or lock, and emits the unchanged shared room topic.
- **No viewer leaks or double projection**: Every `attach_viewer` call pairs with `detach_viewer(attached_viewer_channel)` on close, expiry prune, downgrade revocation, or open failure. `_history` records canonical unprojected deltas once, and 2-arg `subscribe(room, viewer_channel)` delivers each projected frame once without cross-viewer overwrites.
- **Fail-closed WASM security**: `exports_mode=True` still raises `ImproperConfigurationError` for `allow_network=True`, non-empty `allowed_preopen_dirs`, and non-empty `env_vars`.
- **Python style & boundary validation**: No inline `#` comments in Python files; validate untrusted inputs at public and wire boundaries only.

## 3. Documentation & OKF Knowledge Plan

- **User docs (`t10`)**: Update `docs/usage/testing.md` for mounted sub-apps, mount lifespans, and `websocket_connect`, update `docs/usage/queues-and-realtime.md` for per-viewer `LiveStateRoom` projection and 2-arg `subscribe(room, viewer_channel)`, and update `docs/reference/framework.md` for `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, `SPAPlugin`, and `LiveStateRoom`.
- **OKF knowledge (`t11`)**: Refresh `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`, `.agents/bundles/knowledge/domains/framework/live-state.md`, `.agents/bundles/knowledge/domains/frontend/wasm.md`, and `.agents/bundles/knowledge/domains/framework/routing-and-app.md` to record test client mounts and `websocket_connect`, `StaticFilesPlugin`/`SPAPlugin`, `AppConfig.static_mounts`, per-viewer `LiveStateRoom` topics, and `WASMPluginHost` `exports_mode` timeout parity.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Task(s) | Deliverable Scope | Primary Seam(s) | Verification Strategy |
| :--- | :--- | :--- | :--- | :--- |
| `REQ-05` | `t01`, `t02`, `t10`, `t11` | Mount dispatch, mount lifespans, cookies, `websocket_connect`, WebSocket test sessions, testing guide, and OKF sync | `testing/_mounts.py`, `testing/_websocket.py`, `testing/_client.py`, `testing/__init__.py`, `docs/usage/testing.md`, `knowledge/testing/polyglot-test-matrix.md` | `behavior_tdd`, `integration_acceptance`, `documentation_validation` |
| `REQ-06` | `t03`, `t04`, `t05`, `t06`, `t10`, `t11` | Rust and Python `exclude_prefixes`, cache/compression offload parity, metadata blocking, `AppConfig.static_mounts`, `StaticFilesPlugin`, `SPAPlugin`, manifest shells, docs and OKF sync | `src/rs/vertebra-http/src/{config,server,assets,response}.rs`, `src/rs/vertebra-http/tests/it/server.rs`, `build/_assets.py`, `server/_offload.py`, `framework/{_config,_app,static,__init__}.py` | `behavior_tdd`, `integration_acceptance`, `documentation_validation` |
| `REQ-07` | `t07`, `t08`, `t10`, `t11` | Per-viewer `LiveStateRoom` projection, `BATCH_PATCH`, canonical `_history`, attached-channel detach, channel-aware `subscribe`, per-viewer topic routing, docs and OKF sync | `framework/live.py`, `framework/realtime_auth.py`, `server/_realtime.py` | `behavior_tdd`, `documentation_validation` |
| `REQ-08` | `t09`, `t11` | Allow custom positive `epoch_timeout_ms` in `WASMPluginHost` `exports_mode`, OKF sync | `src/py/vertebra/wasm/__init__.py`, `.agents/bundles/knowledge/domains/frontend/wasm.md` | `regression_tdd`, `documentation_validation` |

## 5. Implementation Plan

### Execution Steps & Parallel Lanes

1. **Step 1 (5 parallel tasks on separate files)**: `t01` (`#315` HTTP mounts), `t03` (`#308` Rust static mounts), `t04` (`#308` Python metadata and offload config), `t07` (`#309` `LiveStateRoom` projection), and `t09` (`#311` WASM `exports_mode` timeout).
2. **Step 2 (3 parallel tasks after dependencies)**: `t02` (after `t01`), `t05` (after `t04`), and `t08` (after `t07`).
3. **Step 3**: `t06` (after `t05`) adds `SPAConfig`, `SPAPlugin`, SPA fallback, and `AssetManifest` shells.
4. **Step 4 (2 parallel docs tasks)**: `t10` (after `t02`, `t06`, `t08`) updates user docs and `t11` (after `t02`, `t03`, `t06`, `t08`, `t09`) syncs OKF knowledge chapters.

### Task Checklist

- [x] t01 — Mounted sub-app compilation, prefix dispatch, cookies, and lifespans in test clients (tasks/t01-test-client-mounts-and-lifespans.md)
- [x] t02 — Sync and async WebSocket test sessions and denial handling in test clients (tasks/t02-test-client-websocket-sessions.md)
- [x] t03 — Rust static mount exclude_prefixes, cache/compression options, SPA fallback parity, and protected metadata blocking in vertebra-http (tasks/t03-rust-static-mounts-exclude-and-metadata.md)
- [x] t04 — Python protected metadata parity, StaticMountOffloadSpec exclude_prefixes, and AppConfig static_mounts (tasks/t04-python-static-offload-metadata-and-config.md)
- [x] t05 — Native StaticFilesPlugin, Vertebra build_offload_plan static mounts, and lazy exports (tasks/t05-native-static-files-plugin-and-offload.md)
- [x] t06 — Native SPAPlugin, SPA fallback routing, and AssetManifest HTML shells with Early Hints and CSP nonces (tasks/t06-native-spa-plugin-and-manifest-shells.md)
- [x] t07 — Per-viewer LiveStateRoom snapshot and delta projection engine with BATCH_PATCH support (tasks/t07-live-state-room-projection-engine.md)
- [x] t08 — Per-viewer topic routing, viewer attach and detach lifecycle, and revocation parity across realtime mounts (tasks/t08-live-state-mount-viewer-topic-routing.md)
- [x] t09 — Allow custom positive epoch_timeout_ms in WASMPluginHost exports_mode (tasks/t09-wasm-exports-custom-epoch-timeout.md)
- [x] t10 — Update user guides and API reference for testing, LiveState projection, and static or SPA plugins (tasks/t10-ch03-user-docs-update.md)
- [x] t11 — Sync OKF knowledge chapters for testing clients, static and SPA plugins, LiveState projection, and WASM exports timeout (tasks/t11-ch03-okf-knowledge-sync.md)

### Chapter Verification Commands

Run targeted Rust tests for `vertebra-http` without deleting `/dev/shm/*vertebra*`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
```

Run focused Python unit suites for all four deliverables:

```bash
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py src/py/tests/unit/build/test_assets.py src/py/tests/unit/framework/test_static_spa.py src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/framework/test_live_state.py src/py/tests/unit/framework/security/test_websocket_security.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/wasm/test_wasm.py -q --tb=short
```

Run Python static checks and docs validation:

```bash
uv run --no-sync ruff check src/py/vertebra/testing src/py/vertebra/framework/static.py src/py/vertebra/framework/_config.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/__init__.py src/py/vertebra/framework/live.py src/py/vertebra/framework/realtime_auth.py src/py/vertebra/server/_offload.py src/py/vertebra/server/_realtime.py src/py/vertebra/build/_assets.py src/py/vertebra/wasm/__init__.py
uv run --no-sync mypy src/py/vertebra/testing src/py/vertebra/framework/static.py src/py/vertebra/framework/live.py src/py/vertebra/framework/realtime_auth.py src/py/vertebra/server/_offload.py src/py/vertebra/server/_realtime.py src/py/vertebra/build/_assets.py src/py/vertebra/wasm/__init__.py
uv run --no-sync pyright
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state**: `status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: 13bb251`.
- **Completed tasks**: `0` of `11`.
- **Remaining tasks**: `t01` through `t11`.
- **Next step**: Execute Step 1 tasks (`t01`, `t03`, `t04`, `t07`, `t09`) in parallel once `ch01-naming-sweep` completes.

[^src-root-spec]: `.agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md` — Root v0.11 Specification.
[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier.
[^src-test-client]: `src/py/vertebra/testing/_client.py` — In-process SyncTestClient and AsyncTestClient.
[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra application mounts and offload plan.
[^src-config]: `src/py/vertebra/framework/_config.py` — Mutable pre-freeze AppConfig.
[^src-offload]: `src/py/vertebra/server/_offload.py` — Framework-neutral static mount offload schema.
[^src-build-assets]: `src/py/vertebra/build/_assets.py` — AssetManifest, EarlyHintsSpec, and protected metadata checks.
[^src-http-assets]: `src/rs/vertebra-http/src/assets.rs` — Rust static asset serving and protected metadata checks.
[^src-http-server]: `src/rs/vertebra-http/src/server.rs` — Rust StaticAssetMount prefix matching.
[^src-http-response]: `src/rs/vertebra-http/src/response.rs` — Rust try_intercept_static_mounts and SPA fallback routing.
[^src-live]: `src/py/vertebra/framework/live.py` — LiveState and LiveStateRoom wire protocol.
[^src-realtime-auth]: `src/py/vertebra/framework/realtime_auth.py` — LiveStateTicketMount and RoomSocket authorization.
[^src-realtime-worker]: `src/py/vertebra/server/_realtime.py` — Worker realtime connection registry.
[^src-wasm]: `src/py/vertebra/wasm/__init__.py` — WASMPluginHost and WASMSandboxPolicy validation.
