---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch06-monolith-rewrites
title: "Chapter 06: Python Package Monolith Splits, Rust Module Splits & tests.rs Extraction"
description: "Decompose 15 monolithic Python files into cohesive packages under strict layout rules with zero inline comments, hoist the nested import in framework/email/ses.py, and split 10 Rust monoliths while extracting inline #[cfg(test)] suites into tests.rs submodules."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch05-dead-code-and-dedup
  - ch07-frontend-hmr-and-ts-sdk
replan_trigger: null
current_task: ch06:t01
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T17:24:11Z"
tags:
  - refactoring
  - python
  - rust
  - architecture
  - modularity
  - code-style
sources:
  - id: framework-app
    resource: "repo:src/py/vertebra/framework/_app.py::Vertebra"
    title: "Core Vertebra application monolith"
  - id: server-worker
    resource: "repo:src/py/vertebra/server/worker.py::Worker"
    title: "Worker loop and mount orchestration monolith"
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::ResponseContentType"
    title: "Response coercion, media, streaming, and background dispatch monolith"
  - id: testing-client
    resource: "repo:src/py/vertebra/testing/_client.py::_BaseTestClient"
    title: "In-process sync and async test client monolith"
  - id: security-plugin
    resource: "repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin"
    title: "Security plugin monolith"
  - id: auth-accounts
    resource: "repo:src/py/vertebra/framework/auth/accounts.py::RegistrationService"
    title: "Local account lifecycle monolith"
  - id: auth-oauth-accounts
    resource: "repo:src/py/vertebra/framework/auth/oauth_accounts.py::OAuthAccountService"
    title: "OAuth account linking and provider token vault monolith"
  - id: auth-oauth
    resource: "repo:src/py/vertebra/framework/auth/oauth.py::OAuthClient"
    title: "Existing OAuth client and plugin module"
  - id: mcp-oauth-proxy
    resource: "repo:src/py/vertebra/agent/mcp/oauth_proxy.py::OAuthProxy"
    title: "MCP OAuth 2.1 and OIDC proxy monolith"
  - id: mcp-client
    resource: "repo:src/py/vertebra/agent/mcp/client.py::MCPStreamableHttpClient"
    title: "MCP streamable HTTP client monolith"
  - id: mcp-registry
    resource: "repo:src/py/vertebra/agent/mcp/registry.py::ToolRegistry"
    title: "MCP tool, resource, and prompt registry monolith"
  - id: a2a-service
    resource: "repo:src/py/vertebra/agent/a2a/service.py::A2AService"
    title: "A2A 1.0 and 0.3 task service monolith"
  - id: storage-store
    resource: "repo:src/py/vertebra/storage/_store.py::_BaseObjectStore"
    title: "Sync and async object storage wrapper monolith"
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy.py::ProxySyncDriver"
    title: "SQLSpec broker proxy driver monolith"
  - id: queues-service
    resource: "repo:src/py/vertebra/framework/queues/service.py::QueueService"
    title: "Distributed queue service monolith"
  - id: cli-convert
    resource: "repo:src/py/vertebra/cli/_convert_litestar.py::_LitestarConverter"
    title: "Litestar-to-Vertebra AST converter monolith"
  - id: email-ses
    resource: "repo:src/py/vertebra/framework/email/ses.py::SESEmailTransport"
    title: "AWS SES v2 email transport with deferred storage import"
  - id: module-loader
    resource: "repo:src/py/vertebra/utils/module_loader.py::import_optional_attr"
    title: "Optional attribute loader helper"
  - id: docs-application
    resource: "repo:docs/reference/vertebra/application.md"
    title: "API reference page for Vertebra and HandlerInfo"
  - id: http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs::build_route_table_from_app"
    title: "Rust HTTP server entry point importing Python app and worker modules"
  - id: py-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_error_response_logged"
    title: "PyO3 native response finalizer importing server responses module"
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::build_response"
    title: "HTTP request dispatch and response builder monolith"
  - id: http-assets
    resource: "repo:src/rs/vertebra-http/src/assets.rs::AssetManager"
    title: "Static asset serving, isolation policy, and streaming monolith"
  - id: http-config
    resource: "repo:src/rs/vertebra-http/src/config.rs::ServerConfig"
    title: "HTTP server config, mounts, and allowed-hosts monolith"
  - id: core-channel
    resource: "repo:src/rs/vertebra-core/src/channel.rs::SpscRing"
    title: "Lock-free SPSC and MPMC ring channel monolith"
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot"
    title: "Transport backend, node, snapshot, and header codec monolith"
  - id: core-broker-cache
    resource: "repo:src/rs/vertebra-core/src/broker/cache.rs::SharedCache"
    title: "Shared-memory broker cache monolith"
  - id: core-broker-lease
    resource: "repo:src/rs/vertebra-core/src/broker/lease.rs::ShmLeaseTable"
    title: "Shared-memory broker lease table monolith"
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "In-process batch bridge monolith"
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter"
    title: "PyO3 transport submission and streaming monolith"
  - id: pg-replication
    resource: "repo:src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection"
    title: "PostgreSQL logical replication connection, preflight, and PyO3 bridge monolith"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py::COMPANION_SPECS"
    title: "Wheel payload isolation verifier with storage core sentinel"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Python Ruff per-file-ignores and project configuration"
---

# Chapter 06: Python Package Monolith Splits, Rust Module Splits & `tests.rs` Extraction

<!-- truth: start -->
- Chapter 06 delivers root requirement `R-11` after `ch05-dead-code-and-dedup` and `ch07-frontend-hmr-and-ts-sdk`, decomposing 15 Python monoliths (~29,000 LOC) and hoisting `framework/email/ses.py` onto `import_optional_attr`. It also splits 10 Rust monoliths (~27,500 LOC) with extracted `tests.rs` submodules across 49 active tasks (`6` redundant Rust tasks deferred).
- Every split Python module enforces Vertebra's module and class layout: module docstring, grouped top-level imports (`stdlib`, third-party, first-party), `if TYPE_CHECKING:`, sorted `__all__` tuple, public classes and functions before private helpers, `__slots__` on stateful classes, and zero inline `#` comments.
- Clean-break internal path moves delete the old monolith files without compatibility alias shims (`PY-07`): `framework/_app.py` -> `framework/app/`, `server/_responses.py` -> `server/responses/`, `testing/_client.py` -> `testing/{_base,_sync,_async,_capture}.py`, `framework/security/plugin.py` + `_token_endpoints.py` -> `framework/security/_plugin/`, and `cli/_convert_litestar.py` -> `cli/_convert/`.
- Rust runtime imports and reference docs update alongside the solo atomic switchovers: `vertebra-http/src/main.rs` and `docs/reference/vertebra/application.md` update `vertebra.framework._app` to `vertebra.framework.app`[^http-main][^docs-application], and `vertebra-py/src/asgi/finalize.rs` updates `vertebra.server._responses` to `vertebra.server.responses`[^py-finalize].
- Same-name Python package conversions preserve production import paths (`server/worker/`, `framework/auth/accounts/`, `framework/auth/oauth_accounts/` coexisting beside `framework/auth/oauth.py`[^auth-oauth], `agent/mcp/{oauth_proxy,client,registry}/` with `client/__init__.py` also re-exporting its 11 sibling-imported names, `agent/a2a/service/`, `storage/_store/`, `extensions/sqlspec/proxy/`, and `framework/queues/service/`), while owning tasks retarget unit-test `monkeypatch.setattr` hooks and private-global reads to the defining submodules.
- Build and lint sentinels update cleanly: `pyproject.toml` updates `BLE001` ignore from `server/_responses.py` to `server/responses/*.py`[^pyproject], and `tools/scripts/verify_wheels.py` updates `core_sentinel` from `vertebra/storage/_store.py` to `vertebra/storage/_store/__init__.py`[^verify-wheels].
- Every Rust monolith adopts the workspace `mod.rs` + focused submodules + `#[cfg(test)] mod tests;` (`tests.rs`) convention (`bridge/` stays `mod.rs` + `tests.rs` at ~700 LOC runtime code). Splits serialize per crate along the Cargo dependency chain (`vertebra-core` -> `vertebra-py` -> `vertebra-http` and `vertebra-postgres`) using file-scoped `rustfmt --edition 2024 --check` and preserving all exports (including `#[cfg(test)] pub(crate) use tests::{TestBridgeGuard, lock_test_bridge}` in `vertebra-py/src/transport/mod.rs`[^py-transport]).
- Every task preserves all upstream behavior landed by `ch01` through `ch05` (Wire Protocol v2, `MountAncestor`/`FlattenedMountRoute`, `submit_response`/`submit_response_raw`, `_classify_return_type`/`_RETURN_KIND_*`, DuckDB/SQLite/storage fast paths, `BatchWriter` removal, and deduplicated auth `_common.py` and SSRF helpers).
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapters `ch01` through `ch05` and `ch07` finalize wire protocols, serializers, direct SQLSpec data-plane paths, measured runtime optimizations, dead-code removals, and dev HMR/frontend build tests. After those changes land, 25 source files across Python and Rust remain between 1,554 and 3,792 lines long, mixing unrelated responsibilities and large inline Rust test modules. Two smaller files accompany them: `framework/email/ses.py` (242 LOC) hoists a bottom-of-file import, and `framework/security/_token_endpoints.py` (214 LOC) folds into `framework/security/_plugin/token_routes.py`.

Live codebase inspection at commit `ac9f8e6` surfaced six concrete structural facts that shape this chapter:

1. **Cross-language Rust-to-Python string imports and API reference directives**: `src/rs/vertebra-http/src/main.rs` calls `py.import("vertebra.framework._app")` when wrapping raw ASGI callables[^http-main], `docs/reference/vertebra/application.md` uses `::: vertebra.framework._app.Vertebra` and `::: vertebra.framework._app.HandlerInfo`[^docs-application], and `src/rs/vertebra-py/src/asgi/finalize.rs` calls `py.import("vertebra.server._responses")` for stream submission and default native error formatting[^py-finalize]. All update atomically when `_app.py` and `_responses.py` become `framework/app/` and `server/responses/`.
2. **Existing `framework/auth/oauth.py` collision**: `src/py/vertebra/framework/auth/oauth.py` (1,420 LOC) already owns OAuth2/OIDC client flows (`OAuthClient`, `OAuthPlugin`, `OAuthProvider`, `OAuthTransaction`)[^auth-oauth], while `framework/auth/oauth_accounts.py` (1,706 LOC) owns OAuth account linking and encrypted provider token vaults[^auth-oauth-accounts]. Creating a `framework/auth/oauth/` package for `oauth_accounts.py` would shadow `oauth.py`. Converting `oauth_accounts.py` into `framework/auth/oauth_accounts/{__init__,models,tokens,stores,memory,services}.py` prevents shadowing while keeping all callers intact.
3. **Lazy-import isolation in `SecurityPlugin`**: `src/py/tests/unit/framework/security/test_plugin.py` spawns a subprocess asserting that importing `SecurityPlugin` does not eagerly import `refresh_tokens`, `_refresh_stores`, `stores`, or token-endpoint registration. Folding `framework/security/_token_endpoints.py` into `framework/security/_plugin/token_routes.py` and loading it via `ensure_module` preserves lazy startup.
4. **Tooling and lint path sentinels**: `pyproject.toml` attaches `"BLE001"` ignore to `src/py/vertebra/server/_responses.py`[^pyproject], and `tools/scripts/verify_wheels.py` checks `core_sentinel="vertebra/storage/_store.py"` during `make storage-wheel-check`[^verify-wheels]. Both track the new package paths.
5. **Deferred bottom-of-file import in `framework/email/ses.py`**: `ses.py` imports `sign_aws_sigv4_headers` from `vertebra._storage` inside `with contextlib.suppress(ImportError, AttributeError):` at lines 240–242 instead of resolving it at top level through `vertebra.utils.module_loader.import_optional_attr`[^email-ses][^module-loader].
6. **Submodule global isolation for test monkeypatches and sibling imports**: Splitting a Python monolith into a package isolates `__init__.py` globals from submodule globals. Unit tests patching module globals or reading private dicts across `server/worker/`, `server/responses/`, `agent/mcp/oauth_proxy/`, `agent/mcp/client/`, `agent/a2a/service/`, `framework/queues/service/`, and `framework/app/` must retarget to the defining submodules, and `agent/mcp/client/__init__.py` must re-export 11 sibling-imported route/transport names (`MCP_NAME_FIELDS`, `MCPMode`, `RootsSpec`, `_InputHandler`, `_Observer`, `_build_handlers_and_capabilities`, `_build_listen_notifications`, `_dispatch_client_notification`, `_events`, `_invoke_server_request_handler`, `_response_envelope`) alongside its 11 public `__all__` symbols[^mcp-client].

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

| ID | Scope | Requirement |
| --- | --- | --- |
| `R-06.01` | Email SES Import Hoist | Hoist the bottom-of-file `vertebra._storage` import in `src/py/vertebra/framework/email/ses.py` to top-level `import_optional_attr("vertebra._storage", "sign_aws_sigv4_headers")`, remove unused `contextlib`, and verify layout compliance[^email-ses][^module-loader]. |
| `R-06.02` | `framework/_app.py` -> `framework/app/` | Split `framework/_app.py` into `framework/app/{__init__,core,routing,plugins,discovery,offload}.py` (exporting `MountAncestor` and `FlattenedMountRoute`), delete `_app.py`, and update all Python, stub, benchmark, `docs/reference/vertebra/application.md`, `ensure_module`, Rust `main.rs`, and 70 test callers[^framework-app][^http-main][^docs-application]. |
| `R-06.03` | `server/_responses.py` -> `server/responses/` | Split `server/_responses.py` into `server/responses/{__init__,media,background,streaming,coercion}.py` (preserving `submit_response`, `submit_response_raw`, `_classify_return_type`, and `_RETURN_KIND_*`), delete `_responses.py`, update `pyproject.toml` `BLE001` ignore, update `vertebra-py/src/asgi/finalize.rs`, rebuild `_vertebra`, update all 17 production callers (including `_asgi/_runner.py`, `_mounts.py`, `_guards.py`) and 24 test files (including `test_responses_fastpaths.py`), and retarget response monkeypatches to defining submodules[^server-responses][^py-finalize][^pyproject]. |
| `R-06.04` | `server/worker.py` -> `server/worker/` | Convert `server/worker.py` into `server/worker/{__init__,runner,runtime,mounts,lifespan}.py`, preserving `vertebra.server.worker` exports and internal test-client hooks while retargeting all 13 worker-patching test files to `worker.runner`, `worker.runtime`, and `worker.lifespan`[^server-worker]. |
| `R-06.05` | `testing/_client.py` -> `testing/` | Split `testing/_client.py` into `testing/{_base,_sync,_async,_capture}.py`, update `testing/__init__.py`, and delete `testing/_client.py`[^testing-client]. |
| `R-06.06` | `framework/security/plugin.py` -> `framework/security/_plugin/` | Split `plugin.py` and `_token_endpoints.py` into `framework/security/_plugin/{__init__,core,token_routes,mechanisms,cli}.py`, keeping `token_routes.py` lazily loaded via `ensure_module`, update `security/__init__.py` and callers, and delete both legacy files[^security-plugin]. |
| `R-06.07` | `framework/auth/{accounts,oauth_accounts}.py` | Convert `accounts.py` into `framework/auth/accounts/{__init__,models,tokens,stores,memory,services}.py` (moving `_BASE64URL_CHARS`, `_encode_b64url`, and `_decode_b64url` directly into `tokens.py` while submodules import shared timestamp, strict-text, and security-epoch helpers from `framework/auth/_common.py`) and `oauth_accounts.py` into `framework/auth/oauth_accounts/{__init__,models,tokens,stores,memory,services}.py` without shadowing `framework/auth/oauth.py`[^auth-accounts][^auth-oauth-accounts][^auth-oauth]. |
| `R-06.08` | Agent MCP & A2A Packages | Convert `agent/mcp/oauth_proxy.py` -> `oauth_proxy/{__init__,models,proxy,oidc,verifiers}.py`, `agent/mcp/client.py` -> `client/{__init__,models,http,facade}.py` (re-exporting 11 public `__all__` symbols plus 11 sibling-imported route/transport names), `agent/mcp/registry.py` -> `registry/{__init__,helpers,discovery,catalog,core}.py`, and `agent/a2a/service.py` -> `service/{__init__,streaming,v03,execution,core}.py`, retargeting unit-test monkeypatches to defining submodules[^mcp-oauth-proxy][^mcp-client][^mcp-registry][^a2a-service]. |
| `R-06.09` | Storage, SQLSpec Proxy, Queues & CLI Convert | Convert `storage/_store.py` -> `storage/_store/{__init__,base,sync,async_store}.py` (updating `tools/scripts/verify_wheels.py` sentinel), `extensions/sqlspec/proxy.py` -> `proxy/{__init__,base,streaming,sync,async_driver}.py`, `framework/queues/service.py` -> `service/{__init__,identity,enqueue,execution,queries,core}.py` (retargeting `test_queue_plugin.py` `import_string` patches to `enqueue.py`), and `cli/_convert_litestar.py` -> `cli/_convert/{__init__,models,rules,visitors,rewriter,io}.py`[^storage-store][^sqlspec-proxy][^queues-service][^cli-convert][^verify-wheels]. |
| `R-06.10` | `vertebra-http` Rust Splits | Split `response.rs`, `assets.rs`, and `config.rs` into `response/{mod,intercepts,ws_upgrade,zpages,encode,tests}.rs`, `assets/{mod,isolation,streaming,index,tests}.rs`, and `config/{mod,allowed_hosts,mounts,tests}.rs` under `--features tls,http3,compression`, preserving all public exports and `#[cfg(test)]` hooks[^http-response][^http-assets][^http-config]. |
| `R-06.11` | `vertebra-core` Rust Splits | Split `channel.rs` (keeping `fn validate_region_for_layout` private in `channel/mod.rs`), `transport/mod.rs`, `broker/cache.rs`, `broker/lease.rs`, and `bridge.rs` (`bridge/{mod,tests}.rs` without extra `types.rs` indirection) into cohesive submodules plus extracted `tests.rs` files while preserving all `pub` / `pub(crate)` exports and post-`ch05` cleanups[^core-channel][^core-transport][^core-broker-cache][^core-broker-lease][^core-bridge]. |
| `R-06.12` | `vertebra-py` & `vertebra-postgres` Rust Splits | Split `vertebra-py/src/transport.rs` into `transport/{mod,stream,submit,tests}.rs` (re-exporting `TestBridgeGuard` and `lock_test_bridge` under `#[cfg(test)]`) and `vertebra-postgres/src/replication/mod.rs` into `replication/{mod,py_bridge,preflight,tests}.rs` (keeping `preflight` helpers `pub(super)` in `preflight.rs` with plain private `use preflight::{...};` in `replication/mod.rs`), rebuilding `_vertebra` and `_postgres` and passing stubtest[^py-transport][^pg-replication]. |

### Concrete Module & Package Contracts

1. **Universal Python Layout Contract**:
   - File section order: module docstring, top-level imports (stdlib, third-party, first-party), `if TYPE_CHECKING:`, sorted `__all__` tuple (`RUF022`), public classes and functions, then private `_...` helpers. Helpers used by only one class move onto that class as private methods.
   - Class member order: `__slots__` and class attributes, `__init__`, `@property` accessors, public methods, private `_...` methods.
   - Zero inline `#` comments across every touched Python implementation or test file; document invariants in Google-style docstrings.
   - Preserve every public symbol in `vertebra.*`, `vertebra.framework.*`, `vertebra.server.*`, `vertebra.testing.*`, `vertebra.storage.*`, `vertebra.framework.security.*`, `vertebra.framework.auth.*`, `vertebra.agent.mcp.*`, `vertebra.agent.a2a.*`, `vertebra.extensions.sqlspec.*`, `vertebra.framework.queues.*`, and `vertebra.cli.*` without introducing compatibility alias shims for deleted private modules (`PY-07`).
   - Do not revert or drop upstream changes landed by `ch01`–`ch05` (removed `_INSTANCES`/`building_mount_target`, added `MountAncestor`/`FlattenedMountRoute`/`withdraw_discovery_document`, `submit_response`/`submit_response_raw`, `RawJsonResponse`/`RawMsgPackResponse` in `_DIRECT_SUBMIT_TYPES`, `_classify_return_type`/`_RETURN_KIND_*`/`_RETURN_KIND_CACHE`, local storage cached root `realpath`, deduplicated `framework/auth/_common.py` and SSRF helpers, or deleted `_guard_native_coro` and `BatchWriter`).

2. **Python Package Target Map**:

| Legacy File | New Package / Files | Legacy Deleted? | Caller / Tooling / Test Updates |
| --- | --- | --- | --- |
| `framework/email/ses.py` | `framework/email/ses.py` (in-place hoist onto `import_optional_attr`) | No | None |
| `framework/_app.py` | `framework/app/{__init__,core,routing,plugins,discovery,offload}.py` | Yes | `vertebra/__init__.py`, `framework/__init__.py`, `_vertebra.pyi`, `vertebra-http/src/main.rs`, `docs/reference/vertebra/application.md`, `procedures.py`, `_mounts.py`, 41 prod/tool callers, 70 test files (including `test_cli_inspect.py` qualname and `test_discovery_documents.py` `discovery_publish` patch) |
| `server/_responses.py` | `server/responses/{__init__,media,background,streaming,coercion}.py` | Yes | `pyproject.toml`, `vertebra-py/src/asgi/finalize.rs`, 17 prod callers (including `_asgi/_runner.py`, `_mounts.py`, `_guards.py`), 24 test files (including `test_responses_fastpaths.py` and retargeted monkeypatches/loggers) |
| `server/worker.py` | `server/worker/{__init__,runner,runtime,mounts,lifespan}.py` | Yes | Zero prod caller edits; retarget monkeypatches and lifespan globals across 13 unit test files to `worker.{runner,runtime,lifespan}` |
| `testing/_client.py` | `testing/{_base,_sync,_async,_capture}.py` | Yes | `testing/__init__.py` only |
| `framework/security/plugin.py`, `_token_endpoints.py` | `framework/security/_plugin/{__init__,core,token_routes,mechanisms,cli}.py` | Yes | `security/__init__.py`, `framework/app/routing.py`, `server/_websocket_routes.py`, 4 test files |
| `framework/auth/accounts.py` | `framework/auth/accounts/{__init__,models,tokens,stores,memory,services}.py` | Yes | None (same module path `vertebra.framework.auth.accounts`; `tokens.py` owns `_BASE64URL_CHARS`, `_encode_b64url`, and `_decode_b64url` locally while submodules import shared helpers from `_common.py`) |
| `framework/auth/oauth_accounts.py` | `framework/auth/oauth_accounts/{__init__,models,tokens,stores,memory,services}.py` | Yes | None (same module path `vertebra.framework.auth.oauth_accounts`; avoids shadowing `oauth.py`) |
| `agent/mcp/oauth_proxy.py` | `agent/mcp/oauth_proxy/{__init__,models,proxy,oidc,verifiers}.py` | Yes | Zero prod caller edits; convert `__all__` list to tuple; retarget `ensure_module` patch in `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` to `oauth_proxy.models` |
| `agent/mcp/client.py` | `agent/mcp/client/{__init__,models,http,facade}.py` | Yes | Zero prod caller edits (`__init__.py` re-exports 11 public `__all__` names plus 11 sibling-imported names); retarget `decode_json` patch in `src/py/tests/unit/cli/test_mcp_cli.py` to `client.models` |
| `agent/mcp/registry.py` | `agent/mcp/registry/{__init__,helpers,discovery,catalog,core}.py` | Yes | None (same module path) |
| `agent/a2a/service.py` | `agent/a2a/service/{__init__,streaming,v03,execution,core}.py` | Yes | Zero prod caller edits (re-export `HUB_WIRE`, `HubWireRequest`, `serialize_struct`); retarget `test_routes.py` and `test_service.py` patches to `service.{v03,streaming}` |
| `storage/_store.py` | `storage/_store/{__init__,base,sync,async_store}.py` | Yes | `tools/scripts/verify_wheels.py:117` (`core_sentinel`) |
| `extensions/sqlspec/proxy.py` | `extensions/sqlspec/proxy/{__init__,base,streaming,sync,async_driver}.py` | Yes | None (same module path) |
| `framework/queues/service.py` | `framework/queues/service/{__init__,identity,enqueue,execution,queries,core}.py` | Yes | Zero prod caller edits; retarget `import_string` patches in `src/py/tests/unit/framework/test_queue_plugin.py` to `queues.service.enqueue` |
| `cli/_convert_litestar.py` | `cli/_convert/{__init__,models,rules,visitors,rewriter,io}.py` | Yes | `cli/convert.py`, `src/py/tests/unit/cli/test_convert_engine.py` |

3. **Rust Module Target Map** (every module keeps identical `pub` and `pub(crate)` item paths via `pub use` in `mod.rs`):

| Legacy Rust File | New Module Tree | Extracted Test Module |
| --- | --- | --- |
| `vertebra-http/src/response.rs` | `response/{mod,intercepts,ws_upgrade,zpages,encode,tests}.rs` | `response/tests.rs` |
| `vertebra-http/src/assets.rs` | `assets/{mod,isolation,streaming,index,tests}.rs` | `assets/tests.rs` |
| `vertebra-http/src/config.rs` | `config/{mod,allowed_hosts,mounts,tests}.rs` | `config/tests.rs` |
| `vertebra-core/src/channel.rs` | `channel/{mod,spsc,mpmc,tests}.rs` | `channel/tests.rs` |
| `vertebra-core/src/transport/mod.rs` | `transport/{mod,ring_pair,node,snapshot,headers,tests}.rs` | `transport/tests.rs` |
| `vertebra-core/src/broker/cache.rs` | `broker/cache/{mod,layout,ops,tests}.rs` | `broker/cache/tests.rs` |
| `vertebra-core/src/broker/lease.rs` | `broker/lease/{mod,channels,reclaim,tests}.rs` | `broker/lease/tests.rs` |
| `vertebra-core/src/bridge.rs` | `bridge/{mod,tests}.rs` (~700 LOC runtime + 1,308 LOC tests) | `bridge/tests.rs` |
| `vertebra-py/src/transport.rs` | `transport/{mod,stream,submit,tests}.rs` | `transport/tests.rs` |
| `vertebra-postgres/src/replication/mod.rs` | `replication/{mod,feedback,pgoutput,stream,supervisor,py_bridge,preflight,tests}.rs` | `replication/tests.rs` |

### Alternatives Considered

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Cohesive Python subpackages with typed domain helper modules (preserving single `__slots__` facade classes) + Rust `mod.rs` + `tests.rs` directories** (`repo:src/py/vertebra/framework/_app.py::Vertebra`, `repo:src/rs/vertebra-http/src/response.rs::build_response`, `repo:src/py/vertebra/framework/auth/oauth_accounts.py::OAuthAccountService`) | High: keeps every public class (`Vertebra`, `Worker`, `SecurityPlugin`, `ToolRegistry`, `A2AService`, `QueueService`) intact with `__slots__` while isolating cohesive submodules under 500 LOC; matches Rust `dispatcher/mod.rs` + `tests.rs` | High: domain edits touch one focused file; zero mixin MRO fragility; same-name package conversions need zero production caller churn (only targeted test monkeypatch retargets) | 0 (direct re-exports in `__init__.py` and `mod.rs`, zero compat shims) | **Selected** |
| **B. Multiple-inheritance Python mixin hierarchies across submodules + Rust 2018 sibling files (`foo.rs` + `foo/*.rs`)** (`repo:src/py/vertebra/framework/_app.py::Vertebra`, `repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin`, `repo:src/rs/vertebra-core/src/channel.rs::SpscRing`) | Medium: splits large classes across mixin bases, but duplicates private attribute annotations under `mypy --strict` and bare `pyright` and requires `__slots__ = ()` boilerplate on every mixin | Medium: Rust `foo.rs` + `foo/*.rs` diverges from the workspace's established `mod.rs` convention (`dispatcher/`, `asgi/`, `transport/`, `replication/`) | 1 per split class (Protocol or stub base per mixin) | Rejected: weakens strict static typing and breaks workspace Rust layout uniformity |
| **C. Package splits paired with compatibility shim files (`_app.py`, `_responses.py`, `_client.py`, `plugin.py`) and merging `oauth_accounts.py` into `framework/auth/oauth/`** (`repo:src/py/vertebra/framework/auth/oauth.py::OAuthClient`, `repo:src/py/vertebra/server/_responses.py::ResponseContentType`) | Low: leaves duplicate alias files that violate `PY-07` and forces absorbing 1,420 LOC of unrelated `oauth.py` to avoid shadowing | Low: doubles import surfaces and creates dual-class `isinstance` hazards during refactoring | 2x (compat shims plus new packages) | Rejected: violates `PY-07` clean-break naming rules and causes `oauth.py` shadowing |

### Non-Goals

- Do not remove `from __future__ import annotations` repo-wide (owned by `ch08-annotations-docs-verification`; newly created submodule files may omit it when annotations are natively valid on Python 3.12+, while `ch08` sweeps the repository uniformly).
- Do not change runtime semantics, wire layouts, serializer pools, SQLSpec data-plane contracts, or performance fast paths delivered by `ch01`–`ch05`.
- Do not edit `@vertebra/client` TypeScript files or dev HMR modules (owned by `ch07-frontend-hmr-and-ts-sdk`, which completes before `ch06` begins).
- Do not create compatibility shim files re-exporting deleted private modules (`_app.py`, `_responses.py`, `_client.py`, `plugin.py`, `_token_endpoints.py`, `_convert_litestar.py`).
- Do not refactor `framework/auth/oauth.py` in this chapter; keep `oauth_accounts/` separate to avoid shadowing.

### Failure Modes

- **Dual class identity and test races during atomic switchovers (`t04`, `t07`)**: Deleting `framework/_app.py` or `server/_responses.py` while another worker runs `pytest` or compiles Rust causes transient import failures or `isinstance` mismatches. Mitigation: `t04` runs solo in Step 7 after all Phase 1 Python splits and all `vertebra-core` splits finish; `t07` runs solo in Step 8 directly after `t04`; both declare their full production and test write sets.
- **Broken Rust runtime `py.import` calls or invalid Cargo features**: Deleting `framework/_app.py` or `server/_responses.py` without updating `vertebra-http/src/main.rs` and `vertebra-py/src/asgi/finalize.rs` fails at runtime, and passing `gcp` to `-p vertebra-http` fails Cargo feature resolution. Mitigation: `t04` updates `main.rs` and checks `vertebra-http` under `--features tls,http3,compression`; `t07` updates `finalize.rs` and rebuilds `_vertebra` via `make dev-ext EXT=core`.
- **Shared-object rebuild and Cargo crate races**: Running `make dev-ext EXT=core` or `EXT=postgres` concurrently with Python `pytest` tasks or editing multiple files in the same Cargo crate concurrently breaks builds. Mitigation: Rust splits are serialized per crate along the Cargo dependency chain (`vertebra-core` Steps 1–6 -> `t04`/`t07` -> `vertebra-py` solo Step 14 -> `vertebra-http` Steps 15–21 and `vertebra-postgres` Steps 15 & 22) using file-scoped `rustfmt --edition 2024 --check` inside individual tasks; `t53` and `t55` run solo after all Python `pytest` tasks finish.
- **Broken test monkeypatches and sibling imports after same-name splits**: Package conversion isolates `__init__.py` globals from submodule globals. Mitigation: owning tasks (`t04`, `t07`, `t08`, `t09`, `t18`, `t20`, `t24`, `t30`) explicitly retarget all affected `monkeypatch.setattr` hooks and private-global reads to the defining submodules and verify every patched test suite; `t20` re-exports all 11 sibling-imported names from `agent/mcp/client/__init__.py`.
- **Lazy-import regression in `SecurityPlugin`**: Importing `token_routes.py` at top level of `framework/security/_plugin/__init__.py` or `core.py` breaks the subprocess lazy-import test in `test_plugin.py`. Mitigation: `t12` and `t13` isolate token-endpoint wiring inside `token_routes.py` loaded through `ensure_module` and verify the subprocess probe.
- **Broken wheel check, docs reference directives, or Ruff `BLE001` error**: Leaving stale `_store.py` in `verify_wheels.py`, `_app` in `docs/reference/vertebra/application.md`, or `_responses.py` in `pyproject.toml` breaks CI checks. Mitigation: `t26`, `t04`, and `t07` update all three atomically.
- **Broken Rust visibility (`E0365` or missing `#[cfg(test)]` helper)**: Re-exporting `pub(super)` child items with `pub(super) use` in `replication/mod.rs` triggers `E0365`, and omitting `#[cfg(test)] pub(crate) use tests::{TestBridgeGuard, lock_test_bridge}` in `vertebra-py/src/transport/mod.rs` breaks sibling crate tests. Mitigation: `t55` uses plain private `use preflight::{...};` in `replication/mod.rs`, `t42` keeps `fn validate_region_for_layout` private in `channel/mod.rs`, and `t53` re-exports `TestBridgeGuard` and `lock_test_bridge` under `#[cfg(test)]`.

## 3. Documentation & OKF Knowledge Plan

`ch06:t04` updates `docs/reference/vertebra/application.md` so `make docs` resolves `vertebra.framework.app.Vertebra` and `vertebra.framework.app.HandlerInfo` immediately after `framework/_app.py` is deleted. Every created or modified Python module and Rust file carries complete Google-style or rustdoc docstrings with zero inline Python `#` comments. Full OKF v0.3 knowledge updates (`product/product-guidelines.md`, `knowledge/patterns/python/module-and-class-layout.md`, `knowledge/domains/framework/routing-and-app.md`, `knowledge/domains/server/worker-and-protocols.md`, `knowledge/domains/storage/object-storage.md`, and `docs/changelog/index.md`) execute in `ch08-annotations-docs-verification` once the final module paths stabilize.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Deliverable Summary | Implementing Tasks | Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- | --- |
| `R-06.01` | Hoist `framework/email/ses.py` `vertebra._storage` import onto `import_optional_attr` | `ch06:t01` | `characterization` | `src/py/tests/unit/framework/test_email_providers.py` |
| `R-06.02` | Split `framework/_app.py` -> `framework/app/` and update all Python, Rust `main.rs`, docs, and test callers | `ch06:t02`, `ch06:t03`, `ch06:t04` | `characterization` | `src/py/tests/unit/framework/test_app.py`, `test_cli_inspect.py`, `test_discovery_documents.py`, `cargo check -p vertebra-http --features tls,http3,compression` |
| `R-06.03` | Split `server/_responses.py` -> `server/responses/`, update `pyproject.toml`, `finalize.rs`, callers, and monkeypatches | `ch06:t05`, `ch06:t06`, `ch06:t07` | `characterization` | `src/py/tests/unit/server/test_dispatch.py`, `test_responses_fastpaths.py`, `cargo test -p vertebra-py finalize` |
| `R-06.04` | Convert `server/worker.py` -> `server/worker/{__init__,runner,runtime,mounts,lifespan}.py` and retarget worker tests | `ch06:t08`, `ch06:t09` | `characterization` | `src/py/tests/unit/server/test_worker.py`, `test_platform.py`, `test_run_with_workers.py`, `test_hotpath_dispatch_and_freethreaded.py` |
| `R-06.05` | Split `testing/_client.py` -> `testing/{_base,_sync,_async,_capture}.py` | `ch06:t10`, `ch06:t11` | `characterization` | `src/py/tests/unit/testing/test_client.py`, `src/py/tests/unit/testing/test_client_websocket_routes.py` |
| `R-06.06` | Split `framework/security/plugin.py` + `_token_endpoints.py` -> `framework/security/_plugin/` | `ch06:t12`, `ch06:t13` | `characterization` | `src/py/tests/unit/framework/security/test_plugin.py`, `src/py/tests/unit/framework/security/test_token_endpoints.py` |
| `R-06.07` | Split `framework/auth/{accounts,oauth_accounts}.py` into 5-submodule packages reusing `_common.py` | `ch06:t14`, `ch06:t15`, `ch06:t16`, `ch06:t17` | `characterization` | `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py`, `src/py/tests/unit/framework/auth/test_oauth_accounts.py` |
| `R-06.08` | Split `agent/mcp/{oauth_proxy,client,registry}.py` and `agent/a2a/service.py` with sibling exports and test retargets | `ch06:t18`, `ch06:t19`, `ch06:t20`, `ch06:t21`, `ch06:t22`, `ch06:t23`, `ch06:t24`, `ch06:t25` | `characterization` | `test_oauth_proxy.py`, `test_client.py`, `test_routes.py`, `test_lifecycle.py`, `test_mcp_cli.py`, `test_registry.py`, `a2a/test_service.py`, `a2a/test_routes.py` |
| `R-06.09` | Split `storage/_store.py` (with wheel sentinel), `sqlspec/proxy.py`, `queues/service.py`, `cli/_convert_litestar.py` | `ch06:t26`, `ch06:t27`, `ch06:t28`, `ch06:t29`, `ch06:t30`, `ch06:t31`, `ch06:t32`, `ch06:t33` | `characterization` | `src/py/tests/unit/storage/`, `test_proxy.py`, `test_queue_plugin.py`, `test_queue_*.py`, `test_convert_engine.py`, `test_convert_cli.py` |
| `R-06.10` | Split `vertebra-http/src/{response,assets,config}.rs` and extract `tests.rs` | `ch06:t34`, `ch06:t35`, `ch06:t36`, `ch06:t37`, `ch06:t38`, `ch06:t39`, `ch06:t40` (`ch06:t41` deferred) | `characterization` | `cargo test -p vertebra-http --features tls,http3,compression` |
| `R-06.11` | Split `vertebra-core/src/{channel,transport/mod,broker/cache,broker/lease,bridge}.rs` and extract `tests.rs` | `ch06:t42`, `ch06:t44`, `ch06:t45`, `ch06:t46`, `ch06:t48`, `ch06:t50` (`ch06:t43`, `ch06:t47`, `ch06:t49`, `ch06:t51` deferred) | `characterization` | `cargo test -p vertebra-core` |
| `R-06.12` | Split `vertebra-py/src/transport.rs` and `vertebra-postgres/src/replication/mod.rs` and extract `tests.rs` | `ch06:t53`, `ch06:t54`, `ch06:t55` (`ch06:t52` deferred) | `characterization` | `cargo test -p vertebra-py`, `make postgres-test`, `mypy.stubtest vertebra._vertebra` |

## 5. Implementation Plan

The chapter executes 49 active tasks (`6` redundant Rust split worksheets `ch06:t41`, `ch06:t43`, `ch06:t47`, `ch06:t49`, `ch06:t51`, and `ch06:t52` are `state: deferred` and schedule zero worker jobs). Every concurrent task in the same step owns completely separate `files:` and `tests:` sets. Rust splits serialize per crate along the Cargo dependency chain (`vertebra-core` -> `vertebra-py` -> `vertebra-http` and `vertebra-postgres`) using file-scoped `rustfmt --edition 2024 --check`. Atomic clean-break switchovers (`ch06:t04`, `ch06:t07`) and native extension rebuilds (`ch06:t07`, `ch06:t53`, `ch06:t55`) run solo so no concurrent `pytest` or Cargo process can race on deleted modules or shared-object extensions. Chapter dependency on `ch07-frontend-hmr-and-ts-sdk` guarantees `test_orchestrator.py` and `vertebra-http` are settled before `ch06` begins.

### Execution Steps

- **Step 1 (10 parallel roots — 9 Python + 1 `vertebra-core`)**: `ch06:t02`, `ch06:t05`, `ch06:t16`, `ch06:t20`, `ch06:t24`, `ch06:t26`, `ch06:t28`, `ch06:t30`, `ch06:t32`, `ch06:t42` (independent roots with separate files and tests; `ch06:t42` starts the serialized `vertebra-core` chain)
- **Step 2 (10 parallel — 9 Python + 1 `vertebra-core`)**: `ch06:t03`, `ch06:t06`, `ch06:t17`, `ch06:t21`, `ch06:t25`, `ch06:t27`, `ch06:t29`, `ch06:t31`, `ch06:t33`, `ch06:t44`
- **Step 3 (3 parallel — 2 Python + 1 `vertebra-core`)**: `ch06:t01` (waits on `ch06:t31`, transitively after `ch06:t30`, because `test_email_providers.py` imports `EmailPlugin` -> `queues.service`), `ch06:t22` (waits on `ch06:t21` because `agent/mcp/__init__.py` eagerly imports `MCPClient` from `agent/mcp/client`), `ch06:t45`
- **Step 4 (3 parallel — 2 Python + 1 `vertebra-core`)**: `ch06:t14` (waits on `ch06:t01` because `accounts.py` imports `framework.email.base`, loading `email/__init__.py` -> `email.ses` and `queues.service`), `ch06:t23`, `ch06:t46`
- **Step 5 (2 parallel — 1 Python + 1 `vertebra-core`)**: `ch06:t15`, `ch06:t48`
- **Step 6 (1 `vertebra-core`, finishes `vertebra-core`)**: `ch06:t50`
- **Step 7 (solo atomic switchover #1)**: `ch06:t04` (`framework/_app.py` switchover + `main.rs` + `docs/reference/vertebra/application.md` + all 70 test files)
- **Step 8 (solo atomic switchover #2 + `_vertebra` rebuild #1)**: `ch06:t07` (`server/_responses.py` switchover + `pyproject.toml` + `finalize.rs` + `make dev-ext EXT=core` + all 24 test files)
- **Step 9 (solo `server/worker` package conversion)**: `ch06:t08`
- **Step 10 (solo `server/worker/runtime.py` extraction)**: `ch06:t09`
- **Step 11 (3 parallel post-switchover Python splits)**: `ch06:t10`, `ch06:t12`, `ch06:t18`
- **Step 12 (2 parallel)**: `ch06:t11` (waits on `ch06:t10` and `ch06:t12` so `test_token_endpoints.py` finishes importing `vertebra.testing` before `testing/_client.py` is deleted), `ch06:t19`
- **Step 13 (1 final Python switchover)**: `ch06:t13` (waits on `ch06:t11` — transitively after `ch06:t12` — and `ch06:t19` so `test_plugin.py` imports settled `vertebra.testing` and `test_oauth_proxy.py` completes before `framework/security/plugin.py` is deleted)
- **Step 14 (solo `vertebra-py` split + final `_vertebra` rebuild and stubtest)**: `ch06:t53` (waits on `ch06:t13`, after all Python `pytest` tasks `t01`–`t33` and all `vertebra-core` tasks `t42`–`t50`)
- **Step 15 (2 parallel across separate downstream crates)**: `ch06:t34` (`vertebra-http` chain start), `ch06:t54` (`vertebra-postgres` chain start)
- **Step 16 (1 `vertebra-http`)**: `ch06:t35`
- **Step 17 (1 `vertebra-http`)**: `ch06:t36`
- **Step 18 (1 `vertebra-http`)**: `ch06:t37`
- **Step 19 (1 `vertebra-http`)**: `ch06:t38`
- **Step 20 (1 `vertebra-http`)**: `ch06:t39`
- **Step 21 (1 `vertebra-http`, finishes `vertebra-http`)**: `ch06:t40`
- **Step 22 (solo final `vertebra-postgres` split + `_postgres` rebuild and `make postgres-test`)**: `ch06:t55`

### Task Checklist

- [ ] `ch06:t01` — Hoist `vertebra._storage` import in `framework/email/ses.py` onto `import_optional_attr` (tasks/t01-email-ses-hoist-import.md)
- [ ] `ch06:t02` — Extract `framework/app/{offload,discovery,plugins}.py` from `framework/_app.py` (tasks/t02-framework-app-offload-discovery-plugins.md)
- [ ] `ch06:t03` — Extract `framework/app/{routing,core,__init__}.py` from `framework/_app.py` (tasks/t03-framework-app-routing-core-package.md)
- [ ] `ch06:t04` — Switch all Python, Rust `main.rs`, docs, stub, tool, and test imports to `framework/app` and delete `framework/_app.py` (tasks/t04-framework-app-switchover-delete-legacy.md)
- [ ] `ch06:t05` — Extract `server/responses/{media,background,streaming}.py` from `server/_responses.py` (tasks/t05-server-responses-media-background-streaming.md)
- [ ] `ch06:t06` — Extract `server/responses/{coercion,__init__}.py` from `server/_responses.py` (tasks/t06-server-responses-coercion-and-package.md)
- [ ] `ch06:t07` — Switch all callers, `pyproject.toml`, and `finalize.rs` to `server/responses`, retarget test monkeypatches, delete `_responses.py`, and rebuild `_vertebra` (tasks/t07-server-responses-switchover-and-finalize-rs.md)
- [ ] `ch06:t08` — Convert `server/worker.py` into `server/worker/{__init__,lifespan,mounts,runner}.py` and retarget worker tests (tasks/t08-server-worker-package-lifespan-mounts.md)
- [ ] `ch06:t09` — Extract `server/worker/runtime.py` from `server/worker/runner.py` and retarget runtime tests (tasks/t09-server-worker-extract-runtime.md)
- [ ] `ch06:t10` — Extract `testing/{_capture,_base}.py` from `testing/_client.py` (tasks/t10-testing-client-capture-and-base.md)
- [ ] `ch06:t11` — Extract `testing/{_sync,_async}.py`, update `testing/__init__.py`, and delete `testing/_client.py` (tasks/t11-testing-client-sync-async-switchover.md)
- [ ] `ch06:t12` — Extract `framework/security/_plugin/{token_routes,mechanisms,cli}.py` (tasks/t12-security-plugin-token-routes-mechanisms-cli.md)
- [ ] `ch06:t13` — Extract `framework/security/_plugin/{core,__init__}.py`, update callers, and delete `plugin.py` + `_token_endpoints.py` (tasks/t13-security-plugin-core-and-switchover.md)
- [ ] `ch06:t14` — Convert `framework/auth/accounts.py` into `accounts/{__init__,models,tokens,services}.py` reusing `_common.py` (tasks/t14-auth-accounts-models-tokens-package.md)
- [ ] `ch06:t15` — Extract `framework/auth/accounts/{stores,memory}.py` from `accounts/services.py` (tasks/t15-auth-accounts-extract-stores-memory.md)
- [ ] `ch06:t16` — Convert `framework/auth/oauth_accounts.py` into `oauth_accounts/{__init__,models,tokens,services}.py` (tasks/t16-auth-oauth-accounts-models-tokens-package.md)
- [ ] `ch06:t17` — Extract `framework/auth/oauth_accounts/{stores,memory}.py` from `oauth_accounts/services.py` (tasks/t17-auth-oauth-accounts-extract-stores-memory.md)
- [ ] `ch06:t18` — Convert `agent/mcp/oauth_proxy.py` into `oauth_proxy/{__init__,models,proxy}.py` and retarget `test_oauth_proxy.py` (tasks/t18-mcp-oauth-proxy-models-and-proxy.md)
- [ ] `ch06:t19` — Extract `agent/mcp/oauth_proxy/{oidc,verifiers}.py` from `oauth_proxy/proxy.py` (tasks/t19-mcp-oauth-proxy-extract-oidc-verifiers.md)
- [ ] `ch06:t20` — Convert `agent/mcp/client.py` into `client/{__init__,models,http}.py` with sibling exports and `test_mcp_cli.py` retarget (tasks/t20-mcp-client-models-and-http-package.md)
- [ ] `ch06:t21` — Extract `agent/mcp/client/facade.py` from `client/http.py` (tasks/t21-mcp-client-extract-facade.md)
- [ ] `ch06:t22` — Convert `agent/mcp/registry.py` into `registry/{__init__,helpers,discovery,core}.py` (tasks/t22-mcp-registry-helpers-discovery-package.md)
- [ ] `ch06:t23` — Extract `agent/mcp/registry/catalog.py` from `registry/core.py` (tasks/t23-mcp-registry-extract-catalog.md)
- [ ] `ch06:t24` — Convert `agent/a2a/service.py` into `service/{__init__,streaming,v03,core}.py` and retarget A2A tests (tasks/t24-a2a-service-streaming-v03-package.md)
- [ ] `ch06:t25` — Extract `agent/a2a/service/execution.py` from `service/core.py` (tasks/t25-a2a-service-extract-execution.md)
- [ ] `ch06:t26` — Convert `storage/_store.py` into `_store/{__init__,base,sync}.py` and update `verify_wheels.py` sentinel (tasks/t26-storage-store-base-sync-and-wheel-sentinel.md)
- [ ] `ch06:t27` — Extract `storage/_store/async_store.py` from `_store/sync.py` (tasks/t27-storage-store-extract-async.md)
- [ ] `ch06:t28` — Convert `extensions/sqlspec/proxy.py` into `proxy/{__init__,base,streaming,sync}.py` (tasks/t28-sqlspec-proxy-base-streaming-sync-package.md)
- [ ] `ch06:t29` — Extract `extensions/sqlspec/proxy/async_driver.py` from `proxy/sync.py` (tasks/t29-sqlspec-proxy-extract-async-driver.md)
- [ ] `ch06:t30` — Convert `framework/queues/service.py` into `service/{__init__,identity,enqueue,core}.py` and retarget `test_queue_plugin.py` (tasks/t30-queues-service-identity-enqueue-package.md)
- [ ] `ch06:t31` — Extract `framework/queues/service/{execution,queries}.py` from `service/core.py` (tasks/t31-queues-service-extract-execution-queries.md)
- [ ] `ch06:t32` — Extract `cli/_convert/{models,rules,visitors}.py` from `cli/_convert_litestar.py` (tasks/t32-cli-convert-models-rules-visitors.md)
- [ ] `ch06:t33` — Extract `cli/_convert/{rewriter,io,__init__}.py`, update callers, and delete `_convert_litestar.py` (tasks/t33-cli-convert-rewriter-io-switchover.md)
- [ ] `ch06:t34` — Move `vertebra-http/src/response.rs` to `response/mod.rs` and extract `response/tests.rs` (tasks/t34-http-response-mod-and-tests.md)
- [ ] `ch06:t35` — Extract `vertebra-http/src/response/{intercepts,ws_upgrade}.rs` (tasks/t35-http-response-intercepts-ws-upgrade.md)
- [ ] `ch06:t36` — Extract `vertebra-http/src/response/{zpages,encode}.rs` (tasks/t36-http-response-zpages-encode.md)
- [ ] `ch06:t37` — Move `vertebra-http/src/assets.rs` to `assets/mod.rs` and extract `assets/tests.rs` (tasks/t37-http-assets-mod-and-tests.md)
- [ ] `ch06:t38` — Extract `vertebra-http/src/assets/{isolation,streaming}.rs` (tasks/t38-http-assets-isolation-streaming.md)
- [ ] `ch06:t39` — Extract `vertebra-http/src/assets/index.rs` (tasks/t39-http-assets-index.md)
- [ ] `ch06:t40` — Split `vertebra-http/src/config.rs` into `config/{mod,allowed_hosts,mounts,tests}.rs` (tasks/t40-http-config-mod-and-tests.md)
- [-] `ch06:t41` — Deferred: merged into `ch06:t40` (`config/{allowed_hosts,mounts}.rs`) (tasks/t41-http-config-allowed-hosts-mounts.md)
- [ ] `ch06:t42` — Split `vertebra-core/src/channel.rs` into `channel/{mod,spsc,mpmc,tests}.rs` (tasks/t42-core-channel-mod-and-tests.md)
- [-] `ch06:t43` — Deferred: merged into `ch06:t42` (`channel/{spsc,mpmc}.rs`) (tasks/t43-core-channel-spsc-mpmc.md)
- [ ] `ch06:t44` — Extract `vertebra-core/src/transport/{tests,headers}.rs` from `transport/mod.rs` (tasks/t44-core-transport-tests-and-headers.md)
- [ ] `ch06:t45` — Extract `vertebra-core/src/transport/{node,snapshot}.rs` from `transport/mod.rs` (tasks/t45-core-transport-node-and-snapshot.md)
- [ ] `ch06:t46` — Split `vertebra-core/src/broker/cache.rs` into `broker/cache/{mod,layout,ops,tests}.rs` (tasks/t46-core-broker-cache-mod-and-tests.md)
- [-] `ch06:t47` — Deferred: merged into `ch06:t46` (`broker/cache/{layout,ops}.rs`) (tasks/t47-core-broker-cache-layout-ops.md)
- [ ] `ch06:t48` — Split `vertebra-core/src/broker/lease.rs` into `broker/lease/{mod,channels,reclaim,tests}.rs` (tasks/t48-core-broker-lease-mod-and-tests.md)
- [-] `ch06:t49` — Deferred: merged into `ch06:t48` (`broker/lease/{channels,reclaim}.rs`) (tasks/t49-core-broker-lease-channels-reclaim.md)
- [ ] `ch06:t50` — Move `vertebra-core/src/bridge.rs` to `bridge/mod.rs` and extract `bridge/tests.rs` (tasks/t50-core-bridge-mod-and-tests.md)
- [-] `ch06:t51` — Deferred: dropped unneeded `bridge/types.rs` split (`bridge/` stays `mod.rs` + `tests.rs`) (tasks/t51-core-bridge-types.md)
- [-] `ch06:t52` — Deferred: merged into `ch06:t53` (`vertebra-py/src/transport/{mod,stream,submit,tests}.rs`) (tasks/t52-py-transport-mod-and-tests.md)
- [ ] `ch06:t53` — Split `vertebra-py/src/transport.rs` into `transport/{mod,stream,submit,tests}.rs`, rebuild `_vertebra`, and run stubtest (tasks/t53-py-transport-stream-submit.md)
- [ ] `ch06:t54` — Extract `vertebra-postgres/src/replication/{tests,py_bridge}.rs` from `replication/mod.rs` (tasks/t54-postgres-replication-tests-py-bridge.md)
- [ ] `ch06:t55` — Extract `vertebra-postgres/src/replication/preflight.rs`, rebuild `_postgres`, and run `make postgres-test` (tasks/t55-postgres-replication-preflight.md)

### Chapter Verification Commands

Run these quiet checks after `ch06:t55` completes:

```bash
make dev-ext EXT=core && make dev-ext EXT=postgres
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py -p vertebra-postgres --all-targets --features vertebra-http/tls,vertebra-http/http3,vertebra-http/compression,vertebra-py/gcp -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py -p vertebra-postgres --features vertebra-http/tls,vertebra-http/http3,vertebra-http/compression,vertebra-py/gcp -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra vertebra._postgres
uv run --no-sync ruff check src/py/vertebra/ tools/scripts/verify_wheels.py
uv run --no-sync mypy src/py/vertebra/framework/ src/py/vertebra/server/ src/py/vertebra/testing/ src/py/vertebra/storage/ src/py/vertebra/agent/ src/py/vertebra/extensions/sqlspec/proxy/ src/py/vertebra/cli/
uv run --no-sync pyright
uv run --no-sync pytest src/py/tests/unit/framework/ src/py/tests/unit/server/ src/py/tests/unit/testing/ src/py/tests/unit/storage/ src/py/tests/unit/agent/ src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/cli/test_convert_engine.py src/py/tests/unit/cli/test_convert_cli.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/cli/test_cli_inspect.py src/py/tests/unit/cli/test_run_with_workers.py src/py/tests/unit/cli/test_mcp_cli.py src/py/tests/unit/ffi/test_request_url_for.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/test_typing.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `status: stable`, `state: planned` (`planning_status: complete`, `planning_quality: standard`, `plan_revision: 2`, `plan_commit: ac9f8e6`).
- **Completed Tasks**: `0 / 49` active (`6` deferred: `ch06:t41`, `ch06:t43`, `ch06:t47`, `ch06:t49`, `ch06:t51`, `ch06:t52`).
- **Next Ready Tasks (Step 1)**: `ch06:t02`, `ch06:t05`, `ch06:t16`, `ch06:t20`, `ch06:t24`, `ch06:t26`, `ch06:t28`, `ch06:t30`, `ch06:t32`, `ch06:t42`.
- **Remaining Tasks**: 49 active tasks (`ch06:t01`–`ch06:t40`, `ch06:t42`, `ch06:t44`–`ch06:t46`, `ch06:t48`, `ch06:t50`, `ch06:t53`–`ch06:t55`).
- **Resolved Decision**: `src/py/vertebra/framework/auth/oauth_accounts.py` splits into `src/py/vertebra/framework/auth/oauth_accounts/{__init__,models,tokens,stores,memory,services}.py` so it coexists beside existing `framework/auth/oauth.py` with zero module shadowing.
