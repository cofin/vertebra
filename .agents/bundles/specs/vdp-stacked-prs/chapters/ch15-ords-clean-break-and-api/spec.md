---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch15-ords-clean-break-and-api
title: "Clean-Break ORDS Extension, Session Fixes & Full ORDS API (#729, #730)"
description: "Clean-break rename of extensions.apex and @vertebra/client/apex to extensions.ords and @vertebra/client/ords, live AsyncOraclePool session fixes, JWKS auth, persistent offline sync, ORDS server QBE/Arrow API, and full ORDS/Duality View client CRUD."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch09-oracle-ecid-describe-wallet
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "ae546338e"
last_reviewed_commit: ae546338e
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:16:00Z"
    commit: "ae546338e"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: apex-session
    resource: repo:python/vertebra/extensions/apex/session.py::OracleSessionManager
    title: "Current APEX/Oracle session manager replaced by extensions.ords"
  - id: apex-bridge
    resource: repo:python/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine
    title: "Current APEX island registry, offline HLC sync engine, and federated query bridge"
  - id: apex-gateway
    resource: repo:python/vertebra/extensions/apex/gateway.py::ApexGateway
    title: "Current APEX/ORDS MCP and A2A gateway"
  - id: apex-openapi
    resource: repo:python/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer
    title: "Current ORDS OpenAPI synthesizer and DualityViewMCPHandler"
  - id: oracle-pool
    resource: repo:python/vertebra/db/adapters/oracle/driver.py::AsyncOraclePool
    title: "Real AsyncOraclePool lease, acquire, release, and set_session_attrs contract"
  - id: jwks-verifier
    resource: repo:python/vertebra/framework/security/jwt.py::JWKSVerifier
    title: "Shared asymmetric JWKS verifier with RS256/ES256 and clock-skew leeway"
  - id: router-negotiation
    resource: repo:python/vertebra/framework/routing/negotiation.py::negotiate_media_type
    title: "RFC 9110 Accept header media-type negotiation helper"
  - id: cache-store
    resource: repo:python/vertebra/cache/_async.py::AsyncCacheStore
    title: "Shared asynchronous cache store for persistent offline sync state"
  - id: sqlspec-store
    resource: repo:python/vertebra/extensions/sqlspec/store.py::SQLSpecStore
    title: "SQL-backed key-value store for persistent offline sync state"
  - id: ts-apex
    resource: repo:js/vertebra-client/src/apex/index.ts::ApexRegion
    title: "Current TypeScript APEX region bridge replaced by @vertebra/client/ords"
  - id: wheel-verify
    resource: repo:tools/scripts/_wheel_verify.py
    title: "Core and server wheel prefix split verifier"
tags:
  - ords
  - apex
  - oracle
  - session
  - jwks
  - qbe
  - typescript
  - clean-break
---

# Clean-Break ORDS Extension, Session Fixes & Full ORDS API (`#729`, `#730`)

<!-- truth: start -->
- Clean-break replaces `python/vertebra/extensions/apex/` with `python/vertebra/extensions/ords/` (`session.py`, `client.py`, `duality.py`, `server.py`, and `apex/{__init__,session,bridge,gateway}.py`) with zero deprecated `extensions.apex` aliases (`#729`).
- Fixes all live `OracleSessionManager` crashes against real `AsyncOraclePool` (`lease()` or `await acquire()` + `await pool.release(client, discard=...)`, `set_session_attrs(...)` instead of `setattr` on frozen PyO3 handles, and opt-in `ApexSessionManager` subclass for `APEX_SESSION.ATTACH`/`DETACH`).
- Adds asymmetric JWKS (`RS256`/`ES256` + clock-skew leeway via `JWKSVerifier`) to session auth and backs `ApexOfflineSyncEngine` with pluggable `AsyncCacheStore` and `SQLSpecStore` persistence.
- Adds `vertebra.extensions.ords.server` (`#730`): typed ORDS QBE parser (`?q={...}`), `limit`/`offset`/`orderBy` pagination, canonical ORDS JSON envelope, and `Accept: application/vnd.apache.arrow.stream` Arrow IPC negotiation.
- Completes `vertebra.extensions.ords.{client,duality,apex/gateway}` (`#730`): pluggable OAuth2 client-credentials, Bearer, and custom-header auth, canonical `/ords/<schema>/<view>/` full CRUD + ETag `If-Match`, all HTTP verbs on `ApexGateway.execute_ords_rest`, and structured `ORDSError`.
- Clean-break renames `@vertebra/client/apex` to `@vertebra/client/ords` and `@vertebra/client/ords/apex`, rebuilds `python/vertebra/server/_js/bundle/`, updates wheel manifests, migrates tests, and syncs docs and OKF (`oracle-ords.md`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

`vertebra.extensions.apex` mixes general Oracle ORDS and 26ai Duality View features under an APEX-only namespace and breaks against real `AsyncOraclePool` connections. `OracleSessionManager` calls `async with pool.acquire()` even though `AsyncOraclePool.acquire()` returns a coroutine rather than an async context manager [^oracle-pool]. It also assigns `.module`, `.action`, `.client_identifier`, and `.ecid` via `setattr` on frozen PyO3 clients and emits `APEX_SESSION.ATTACH`/`DETACH` on non-APEX databases [^apex-session]. Session auth only verifies HMAC-SHA256 tokens with zero clock leeway, and `ApexOfflineSyncEngine` stores HLC watermarks and ETags in an in-process `OrderedDict` [^apex-bridge].

On the ORDS API surface (`#730`), Vertebra lacks a server-side ORDS REST Data Source handler with QBE filtering, canonical pagination envelopes, and Arrow IPC negotiation. Client classes (`ORDSMCPSynthesizer`, `DualityViewMCPHandler`, `ApexGateway`) send no auth headers, use a non-standard `/duality/` path with `GET`/`PUT` only, hardcode `POST` in `ApexGateway.execute_ords_rest`, and raise bare `RuntimeError` on HTTP failures [^apex-openapi] [^apex-gateway].

This chapter executes a clean-break migration (`#729`) to `python/vertebra/extensions/ords/` and `@vertebra/client/ords` (with `ords.apex` and `@vertebra/client/ords/apex`), fixes every live Oracle pool bug, adds JWKS auth and durable offline sync storage, and completes both server and client ORDS APIs (`#730`).

### 1.2 Upstream Dependencies & Entry State

- **Depends On**: `ch09-oracle-ecid-describe-wallet` (Oracle worker `ecid` forwarding and reset on pool return so `set_session_attrs(ecid=...)` propagates end-to-end).
- **Existing Files Examined**: `python/vertebra/extensions/apex/{__init__,session,bridge,gateway,openapi}.py`, `python/vertebra/db/adapters/oracle/driver.py`, `python/vertebra/framework/security/jwt.py`, `python/vertebra/framework/routing/negotiation.py`, `python/vertebra/cache/_async.py`, `python/vertebra/extensions/sqlspec/store.py`, `js/vertebra-client/src/apex/index.ts`, `tools/scripts/_wheel_verify.py`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **R15.1 (Clean-Break Package Structure)**: Remove `python/vertebra/extensions/apex/` with zero deprecated aliases and create `python/vertebra/extensions/ords/` containing `__init__.py`, `session.py`, `client.py`, `duality.py`, `server.py`, and `apex/{__init__,session,bridge,gateway}.py`.
- **R15.2 (Live `AsyncOraclePool` & Opt-In APEX Session Fixes)**: `OracleSessionManager.acquire_scoped` works against real `AsyncOraclePool` (via `pool.lease()` or `await pool.acquire()` + `await pool.release(client, discard=...)`), uses `set_session_attrs(...)` exclusively when present instead of `setattr`, and emits only standard Oracle `DBMS_SESSION`/`DBMS_APPLICATION_INFO` PL/SQL; `ApexSessionManager` subclasses it in `ords/apex/session.py` keeping `context: OracleSessionContext` override signatures (validating `ApexSessionContext` for `APEX_SESSION.ATTACH`/`DETACH` or delegating plain `OracleSessionContext` to `super()`) so `mypy --strict` and `pyright` pass with zero LSP errors.
- **R15.3 (Asymmetric JWKS Session Auth)**: `ORDSSessionAuth` and `ApexSessionAuth` support both HMAC-SHA256 handoff tokens with configurable `leeway_seconds` and asymmetric JWKS verification (`RS256`, `ES256`, and other asymmetric algorithms via `JWKSVerifier` [^jwks-verifier]).
- **R15.4 (Persistent Offline Sync Store)**: `ApexOfflineSyncEngine` accepts a pluggable `ApexOfflineSyncStore` with built-in `MemoryApexOfflineSyncStore`, `CacheApexOfflineSyncStore` (`AsyncCacheStore` [^cache-store]), and `SQLSpecApexOfflineSyncStore` (`SQLSpecStore` [^sqlspec-store]) backends guarded by bounded lease-key locking (`set_if_absent` with retry/timeout and owner-checked `finally` release) so multi-worker deployments execute atomic `compare_and_set_etag`, monotonic `set_watermark`, and `advance_hlc` without lost updates.
- **R15.5 (ORDS Server API)**: `vertebra.extensions.ords.server` parses typed ORDS QBE `?q={...}` filters (`$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`, `$like`, `$instr`, `$between`, `$and`, `$or`, `$orderby` supporting `'ASC'`/`'DESC'` and numeric `1`/`-1`, plus null checks) into allowlisted parameterized SQL, rejects non-scalar operands (`dict`/`list`) on comparison/`$like`/`$instr` and `$between` bounds with `ORDSQueryError` (HTTP `400`), enforces `limit`/`offset`/`orderBy` pagination (with explicit `orderBy=` precedence over `?q={"$orderby": ...}` after validating both), emits canonical ORDS JSON envelopes (`items`, `hasMore`, `limit`, `offset`, `count`, `links`), and negotiates `Accept: application/vnd.apache.arrow.stream` via `negotiate_media_type` [^router-negotiation].
- **R15.6 (ORDS Client, Duality View CRUD & Gateway Verbs)**: Add structured `ORDSError`, pluggable auth providers (OAuth2 client-credentials, Bearer, custom headers), canonical `/ords/<schema>/<view>/` URL paths with full CRUD (`list`, `get`, `create`, `put` with `If-Match`, `delete`) on `DualityViewMCPHandler`, and full HTTP verb support (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`) on `ApexGateway.execute_ords_rest`.
- **R15.7 (TypeScript, Wheels, Tests & Docs)**: Clean-break rename `@vertebra/client/apex` to `@vertebra/client/ords` and `@vertebra/client/ords/apex` [^ts-apex], update `FALLBACK_CLIENT_SUBPATHS` in `python/vertebra/framework/frontend/assets.py`, sync `python/vertebra/server/_js/bundle/`, update wheel manifests and `_wheel_verify.py` [^wheel-verify], migrate unit tests (including `tests/unit/build/test_import_map.py`), and replace APEX docs/OKF references with ORDS.

### 2.2 Concrete Module & Symbol Contracts

#### Package Layout (`python/vertebra/extensions/ords/`)

| Module | Public Symbols | Responsibility |
| --- | --- | --- |
| `ords/session.py` | `OracleConnectionLike`, `OraclePoolLike`, `OracleSessionContext`, `ORDSHandoffClaims`, `ORDSSessionAuth`, `OracleSessionManager`, `validate_oracle_ident` | General Oracle/ORDS session scoping (`DBMS_SESSION`, `DBMS_APPLICATION_INFO`, `set_session_attrs`), real `AsyncOraclePool` checkout/release/discard, HMAC + JWKS verification. |
| `ords/server.py` | `ORDSQueryError`, `ORDSQBEQuery`, `CompiledQBEQuery`, `ORDSPagination`, `ORDSLink`, `ORDSResponseEnvelope`, `ORDSCollectionConfig`, `ORDSCollectionHandler`, `parse_ords_qbe`, `parse_ords_pagination`, `build_ords_envelope`, `build_ords_router` | Server-side ORDS REST Data Source QBE parser, parameterized SQL compiler, `limit`/`offset`/`orderBy` pagination, canonical JSON envelope, and Arrow IPC content negotiation. |
| `ords/client.py` | `ORDSError`, `ORDSAuthProvider`, `ORDSBearerAuth`, `ORDSCustomHeaderAuth`, `ORDSOAuth2ClientCredentialsAuth`, `ORDSTransportProtocol`, `ORDSEndpointSpec`, `ORDSOpenAPIGenerator`, `ORDSMCPSynthesizer` | Typed ORDS HTTP error, pluggable OAuth2/Bearer/header auth, OpenAPI `$ref`/`allOf` loader, and MCP/A2A tool synthesis. |
| `ords/duality.py` | `DualityViewSpec`, `DualityViewMCPHandler` | Canonical `/ords/<schema>/<view>/` URL builder and full CRUD (`list_documents`, `get_document`, `create_document`, `put_document`, `delete_document`) with ETag `If-Match` enforcement and auth headers. |
| `ords/apex/session.py` | `ApexSessionContext`, `ApexHandoffClaims`, `ApexSessionAuth`, `ApexSessionManager` | Opt-in APEX subclass adding `APEX_UTIL.SET_SECURITY_GROUP_ID`, `APEX_SESSION.ATTACH`/`DETACH`, `APEX_UTIL.SET_SESSION_STATE`, and APEX handoff claims over `ORDSSessionAuth`. |
| `ords/apex/bridge.py` | `ApexIslandSpec`, `ApexIslandRegistry`, `ApexOfflineMutation`, `ApexOfflineSyncResult`, `ApexOfflineSyncStore`, `MemoryApexOfflineSyncStore`, `CacheApexOfflineSyncStore`, `SQLSpecApexOfflineSyncStore`, `ApexOfflineSyncEngine`, `ApexFederatedSource`, `ApexFederatedQuery` | Reactive `<vertebra-island>` renderer, persistent HLC offline sync engine, and DataFusion federated query bridge. |
| `ords/apex/gateway.py` | `ApexPageToolSpec`, `ApexAccessPolicy`, `ApexPolicyDecision`, `ApexPolicyEvaluator`, `ApexGateway`, `ORDSRestTransport`, `AsyncConfirmationGate`, `SyncConfirmationGate` | Policy-gated PL/SQL process and multi-verb ORDS REST (`GET`/`POST`/`PUT`/`PATCH`/`DELETE`) MCP/A2A gateway using `ApexSessionManager` and `ORDSError`. |

#### TypeScript Subpath Layout (`js/vertebra-client/src/ords/`)

| Subpath | Source File | Exports |
| --- | --- | --- |
| `@vertebra/client/ords` | `src/ords/index.ts` | `ORDSClient`, `ORDSClientOptions`, `ORDSQueryOptions`, `ORDSLink`, `ORDSCollectionResponse`, `ORDSError`, `encodeOrdsQbe`. |
| `@vertebra/client/ords/apex` | `src/ords/apex.ts` | `ApexRegion`, `ApexRegionBridgeOptions`, `ApexOfflineOutbox`, `ApexConflictError`, `ApexOfflineMutationEntry`, `ApexOfflineOperation`, `ApexGlobalNamespace`, `ApexItemHandle`, `IslandDescriptor`. |

### 2.3 Non-Goals / Out-of-Scope

- No backward-compatibility shim or deprecated alias module for `vertebra.extensions.apex` or `@vertebra/client/apex`.
- No live Oracle APEX/ORDS container provisioning inside unit tests; unit tests verify real `AsyncOraclePool` contracts via faithful pool wrappers and local HTTP/wire doubles.
- No DataFusion relational pushdown or `ApexFederatedQuery.execute_arrow()` implementation here (deferred to `ch16-datafusion-federation`).
- No modifications to `crates/vertebra-oracle` (handled in `ch09`).

### 2.4 Failure Modes & Invariants

- **Pool Lease Safety**: Any attach, detach, or `set_session_attrs` reset failure must discard/evict the physical Oracle connection (`discard=True` on `pool.release`, `evict_connection()`, or `close()`) inside a shielded cleanup block so tainted VPD/APEX state never returns to the pool.
- **Zero `setattr` Crashes on Native Handles**: When a connection exposes callable `set_session_attrs`, `OracleSessionManager` must never invoke `setattr` on `module`, `action`, `client_identifier`, `ecid`, or `econtext_id`.
- **SQL Injection Prevention in ORDS QBE**: Every column in `?q=` and `orderBy` must match an explicit `allowed_columns` set; every value must bind as a SQL parameter; non-scalar operands (`dict`/`list`) on comparison/`$like`/`$instr` or `$between` bounds, unknown operators, unknown columns, invalid `$between` arity, non-`'ASC'`/`'DESC'`/`1`/`-1` `$orderby` directions (including booleans), or nesting past `max_depth`/`max_nodes` must fail closed with `ORDSQueryError` (HTTP `400`). When both `?q={"$orderby": ...}` and `orderBy=...` are present, validate both and apply `orderBy=...` with explicit precedence.
- **Fail-Closed Auth & ETag**: `ORDSSessionAuth` rejects blank secrets, negative `leeway_seconds`, and unsigned/disallowed JWT algorithms; `DualityViewMCPHandler` rejects blank or wildcard `*` ETags when `etag_checked=True`; `ORDSOAuth2ClientCredentialsAuth` serializes refreshes under one `asyncio.Lock` and retries at most once on HTTP `401`.
- **Wheel Boundary Isolation**: `vertebra-core` wheel must exclude `vertebra/extensions/ords/**`, and `vertebra-server` wheel must include `vertebra/extensions/ords/**` and the rebuilt `vertebra/server/_js/bundle/ords/*` artifacts with zero `apex/` residue.

## 3. Documentation & OKF Knowledge Plan

Status: [0/18 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| `docs/reference/extensions/ords.md` (replaces `apex.md`) | User Docs | `ch15:t04` | Document `vertebra.extensions.ords` session, server QBE/Arrow, client, Duality View CRUD, and `ords.apex` APIs. |
| `docs/reference/extensions/index.md` | User Docs | `ch15:t04` | Replace `apex.md` link and description with `ords.md`. |
| `zensical.toml` | User Docs | `ch15:t04` | Replace `apex.md` nav entry with `ords.md` and update TS client section title. |
| `docs/usage/extensions.md` | User Docs | `ch15:t04` | Replace `vertebra.extensions.apex` and `@vertebra/client/apex` guide with ORDS + APEX examples. |
| `docs/reference/typescript-client/index.md` | User Docs | `ch15:t04` | Update subpath export table from `@vertebra/client/apex` to `@vertebra/client/ords` and `@vertebra/client/ords/apex`. |
| `docs/reference/typescript-client/agents-and-data.md` | User Docs | `ch15:t04` | Document `@vertebra/client/ords` (`ORDSClient`, `ORDSError`, `encodeOrdsQbe`) and `@vertebra/client/ords/apex` exports. |
| `.agents/bundles/index.md` | OKF | `ch15:t04` | Replace `oracle-apex.md` bundle entry link and label with `oracle-ords.md`. |
| `.agents/bundles/knowledge/domains/extensions/oracle-ords.md` (replaces `oracle-apex.md`) | OKF | `ch15:t04` | Rewrite present-tense OKF chapter covering `extensions.ords`, `ords.apex`, QBE server, auth providers, and TS client. |
| `.agents/bundles/knowledge/index.md` | OKF | `ch15:t04` | Replace `oracle-apex.md` link with `oracle-ords.md`. |
| `.agents/bundles/knowledge/domains/index.md` | OKF | `ch15:t04` | Replace `oracle-apex.md` link with `oracle-ords.md`. |
| `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md` | OKF | `ch15:t04` | Update `repo:` citations and limitations from `extensions/apex` to `extensions/ords`. |
| `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` | OKF | `ch15:t04` | Update `extensions/apex` references and links to `extensions/ords`. |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` | OKF | `ch15:t04` | Update server-only wheel prefix references from `extensions/apex` to `extensions/ords`. |
| `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` | OKF | `ch15:t04` | Replace `src/apex/index.ts` citations and section heading with `src/ords/index.ts` and `src/ords/apex.ts` plus updated export count. |
| `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` | OKF | `ch15:t04` | Replace `./apex` (`apex/index.ts`) table row and subpath inventory with `./ords` and `./ords/apex`. |
| `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md` | OKF | `ch15:t04` | Replace `./apex` (`src/apex/index.ts`) root re-exports and subpath lockstep table entries with `./ords` and `./ords/apex`. |
| `.agents/skills/typescript-client/SKILL.md` | Skill | `ch15:t04` | Update subpath export inventory from `./apex` / `src/apex/index.ts` to `./ords` (`src/ords/index.ts`) and `./ords/apex` (`src/ords/apex.ts`). |
| `.agents/skills/typescript-client/references/sdk-and-bundler.md` | Skill | `ch15:t04` | Update subpath mapping table from `@vertebra/client/apex` (`src/apex/index.ts`) to `@vertebra/client/ords` and `@vertebra/client/ords/apex`. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Verification Strategy |
| --- | --- | --- |
| `R15.1`, `R15.2`, `R15.3`, `R15.4` | `ch15:t01` | Unit tests verifying real `AsyncOraclePool` (`lease`/`acquire`+`release(discard=...)`), zero `setattr` crashes, opt-in `ApexSessionManager`, RS256/ES256 JWKS + leeway, and `AsyncCacheStore`/`SQLSpecStore` offline sync persistence. |
| `R15.5` | `ch15:t02` | Unit tests covering all ORDS QBE operators, allowlist/depth/node rejections, dialect SQL bindings, `limit`/`offset`/`orderBy` pagination + `links`, and `Accept: application/vnd.apache.arrow.stream` negotiation. |
| `R15.6` | `ch15:t03` | Unit tests covering `ORDSError` payloads, OAuth2 client-credentials token caching/401 retry, Bearer/custom headers, canonical `/ords/<schema>/<view>/` CRUD + `If-Match`, and all 5 HTTP verbs on `ApexGateway`. |
| `R15.1`, `R15.7` | `ch15:t04` | TypeScript Vitest + `tsc` + Biome + bundle sync, wheel config unit tests, migrated pytest suite, zero-`extensions.apex` grep check, and `flow okf validate --strict`. |

## 5. Implementation Plan

- [x] [ae54633] `ch15:t01` — Replace `extensions.apex` with `extensions.ords`, fix `OracleSessionManager` for real `AsyncOraclePool`, add JWKS session auth, and back `ApexOfflineSyncEngine` with `AsyncCacheStore`/`SQLSpecStore` (`tasks/t01-ords-package-session-and-sync.md`)
- [x] [ae54633] `ch15:t02` — Build `vertebra.extensions.ords.server` QBE parser, pagination, canonical ORDS JSON envelope, and Arrow IPC content negotiation (`tasks/t02-ords-server-qbe-pagination-and-arrow.md`)
- [x] [ae54633] `ch15:t03` — Complete `vertebra.extensions.ords.{client,duality,apex/gateway}` with auth providers, canonical `/ords/<schema>/<view>/` CRUD, all HTTP verbs, and `ORDSError` (`tasks/t03-ords-client-duality-and-gateway.md`)
- [x] [ae54633] `ch15:t04` — Clean-break rename `@vertebra/client/ords`, update wheel manifests, migrate tests, and synchronize docs and OKF (`tasks/t04-ts-client-wheels-tests-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
uv run --no-sync ruff check python/vertebra/extensions/ords python/vertebra/framework/frontend/assets.py tests/unit/extensions/ords tests/unit/agent/mcp/test_controllers.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/test_import_map.py tools/scripts/_wheel_verify.py && uv run --no-sync pytest tests/unit/extensions/ords tests/unit/agent/mcp/test_controllers.py tests/unit/build/test_import_map.py -q --tb=short && (cd js/vertebra-client && bun run typecheck && bunx vitest run tests/client.test.ts tests/ords.test.ts tests/ords_apex.test.ts) && flow okf validate --strict --json
```

At PR closeout, run `make core-wheel-check`, `make server-wheel-check`, `make lint-all`, and `make docs` to verify wheel isolation and rendered documentation.

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "ae546338e"`, `last_reviewed_commit: "ae546338e"`).
- **Progress**: `4/4` tasks completed (`2/2` chapter issues closed: `#729`, `#730`).
- **Next Active Task**: None (chapter completed and verified).

[^apex-session]: `python/vertebra/extensions/apex/session.py::OracleSessionManager` — Current APEX/Oracle session manager replaced by `extensions.ords`.
[^apex-bridge]: `python/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine` — Current APEX island registry, offline HLC sync engine, and federated query bridge.
[^apex-gateway]: `python/vertebra/extensions/apex/gateway.py::ApexGateway` — Current APEX/ORDS MCP and A2A gateway.
[^apex-openapi]: `python/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer` — Current ORDS OpenAPI synthesizer and `DualityViewMCPHandler`.
[^oracle-pool]: `python/vertebra/db/adapters/oracle/driver.py::AsyncOraclePool` — Real `AsyncOraclePool` lease, acquire, release, and `set_session_attrs` contract.
[^jwks-verifier]: `python/vertebra/framework/security/jwt.py::JWKSVerifier` — Shared asymmetric JWKS verifier with RS256/ES256 and clock-skew leeway.
[^router-negotiation]: `python/vertebra/framework/routing/negotiation.py::negotiate_media_type` — RFC 9110 `Accept` header media-type negotiation helper.
[^cache-store]: `python/vertebra/cache/_async.py::AsyncCacheStore` — Shared asynchronous cache store for persistent offline sync state.
[^sqlspec-store]: `python/vertebra/extensions/sqlspec/store.py::SQLSpecStore` — SQL-backed key-value store for persistent offline sync state.
[^ts-apex]: `js/vertebra-client/src/apex/index.ts::ApexRegion` — Current TypeScript APEX region bridge replaced by `@vertebra/client/ords`.
[^wheel-verify]: `tools/scripts/_wheel_verify.py` — Core and server wheel prefix split verifier.
