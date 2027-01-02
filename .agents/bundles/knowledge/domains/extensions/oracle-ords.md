---
type: Concept
title: "Oracle ORDS, 26ai Duality View & Opt-In APEX Integration"
description: "The `vertebra.extensions.ords` package (scoped Oracle/VPD sessions, HMAC/JWKS auth, ORDS QBE/pagination/Arrow IPC server API, OAuth2/Bearer/header ORDS clients, canonical 26ai Duality View CRUD, and opt-in `ords.apex` sessions, reactive islands, persistent offline HLC sync, federated queries, and multi-verb gateway) plus `@vertebra/client/ords` and `@vertebra/client/ords/apex`."
status: stable
tags:
  - domains
  - extensions
  - oracle
  - ords
  - apex
  - duality-views
generated:
  by: flow/0.30.1
  at: "2027-01-02T03:15:00Z"
verified:
  - by: agent:code-reviewer
    at: "2027-01-02T04:16:00Z"
    commit: "ae546338e"
sources:
  - id: src-extensions-ords-init-py
    resource: repo:python/vertebra/extensions/ords/__init__.py
    title: "Consolidated ORDS and opt-in APEX package exports"
  - id: src-extensions-ords-session-py
    resource: repo:python/vertebra/extensions/ords/session.py::OracleSessionManager
    title: "General Oracle/ORDS session scoping, real AsyncOraclePool support, and HMAC/JWKS auth"
  - id: src-extensions-ords-server-py
    resource: repo:python/vertebra/extensions/ords/server.py::ORDSCollectionHandler
    title: "Server-side ORDS QBE parser, pagination, JSON envelope, and Arrow IPC negotiation"
  - id: src-extensions-ords-client-py
    resource: repo:python/vertebra/extensions/ords/client.py::ORDSOpenAPIGenerator
    title: "ORDS auth providers, structured ORDSError, OpenAPI loader, and MCP synthesizer"
  - id: src-extensions-ords-duality-py
    resource: repo:python/vertebra/extensions/ords/duality.py::DualityViewMCPHandler
    title: "Canonical /ords/<schema>/<view>/ 26ai Duality View full CRUD handler"
  - id: src-extensions-ords-apex-session-py
    resource: repo:python/vertebra/extensions/ords/apex/session.py::ApexSessionManager
    title: "Opt-in APEX session manager subclass and ApexSessionAuth"
  - id: src-extensions-ords-apex-bridge-py
    resource: repo:python/vertebra/extensions/ords/apex/bridge.py::ApexOfflineSyncEngine
    title: "APEX island registry, persistent lease-locked offline HLC sync stores, and federated query bridge"
  - id: src-extensions-ords-apex-gateway-py
    resource: repo:python/vertebra/extensions/ords/apex/gateway.py::ApexGateway
    title: "Policy-gated APEX PL/SQL and multi-verb ORDS REST MCP/A2A gateway"
  - id: src-agent-confirmation-py
    resource: repo:python/vertebra/agent/confirmation.py::AsyncConfirmationGate
    title: "Shared AsyncConfirmationGate implementation imported by APEX gateway"
  - id: src-src-ords-index-ts
    resource: repo:js/vertebra-client/src/ords/index.ts::ORDSClient
    title: "TypeScript @vertebra/client/ords client, QBE encoder, Arrow fetch, and ORDSError"
  - id: src-src-ords-apex-ts
    resource: repo:js/vertebra-client/src/ords/apex.ts::ApexRegion
    title: "TypeScript @vertebra/client/ords/apex region bridge and offline outbox"
  - id: src-tests-unit-extensions-ords-py
    resource: repo:tests/unit/extensions/ords/test_ords.py
    title: "Unit tests for ORDS and APEX integration"
---

# Oracle ORDS, 26ai Duality View & Opt-In APEX Integration

<!-- truth: start -->
- `vertebra.extensions.ords` provides general Oracle/VPD session scoping over real `AsyncOraclePool` handles (`lease()` and `acquire()`/`release(discard=...)` using `set_session_attrs`), HMAC + asymmetric JWKS (`RS256`/`ES256`) session auth, server-side ORDS QBE/pagination/Arrow IPC endpoints, OAuth2/Bearer/header ORDS clients, canonical `/ords/<schema>/<view>/` 26ai Duality View CRUD, and structured `ORDSError`.
- `vertebra.extensions.ords.apex` provides opt-in `ApexSessionManager` (`APEX_SESSION.ATTACH`/`DETACH`), `<vertebra-island>` rendering, lease-locked persistent offline sync stores (`AsyncCacheStore` and `SQLSpecStore`), DataFusion federated planning, and multi-verb (`GET`/`POST`/`PUT`/`PATCH`/`DELETE`) `ApexGateway`.
- `@vertebra/client/ords` exports `ORDSClient`, `ORDSError`, and `encodeOrdsQbe`, while `@vertebra/client/ords/apex` exports `ApexRegion`, `ApexOfflineOutbox`, and `ApexConflictError`.
<!-- truth: end -->

[`vertebra.extensions.ords`](../../../../../python/vertebra/extensions/ords/__init__.py)[^src-extensions-ords-init-py] integrates Oracle REST Data Services (ORDS), Oracle 26ai JSON Relational Duality Views, and opt-in Oracle APEX workflows with Vertebra. Unit coverage lives under `tests/unit/extensions/ords/` including [`test_ords.py`](../../../../../tests/unit/extensions/ords/test_ords.py)[^src-tests-unit-extensions-ords-py].

## 1. Scoped Oracle Sessions & HMAC/JWKS Auth (`session.py`, `apex/session.py`)

| Symbol | Behavior |
| :--- | :--- |
| [`OracleSessionContext`](../../../../../python/vertebra/extensions/ords/session.py)[^src-extensions-ords-session-py] & [`ORDSHandoffClaims`](../../../../../python/vertebra/extensions/ords/session.py) | Frozen structs for general Oracle/ORDS identity (`app_user`, `roles`, `client_info`, validated `vpd_context`). |
| [`ORDSSessionAuth`](../../../../../python/vertebra/extensions/ords/session.py) | Verifies HMAC-SHA256 handoff tokens with configurable `leeway_seconds` and asymmetric JWKS JWTs (`RS256`, `ES256`, etc.) via `JWKSVerifier`. |
| [`OracleSessionManager`](../../../../../python/vertebra/extensions/ords/session.py) | Emits `DBMS_SESSION.SET_IDENTIFIER`, `DBMS_APPLICATION_INFO.SET_CLIENT_INFO`, and `DBMS_SESSION.SET_CONTEXT`/`CLEAR_CONTEXT` with zero `APEX_*` calls. Supports `AsyncOraclePool.lease()`, coroutine `acquire()` + `release(client, discard=...)`, and third-party async-CM pools, staging and clearing tracing metadata exclusively via `set_session_attrs(...)` when available. |
| [`ApexSessionContext`](../../../../../python/vertebra/extensions/ords/apex/session.py)[^src-extensions-ords-apex-session-py], [`ApexSessionAuth`](../../../../../python/vertebra/extensions/ords/apex/session.py) & [`ApexSessionManager`](../../../../../python/vertebra/extensions/ords/apex/session.py) | Opt-in APEX subclasses adding `APEX_UTIL.SET_SECURITY_GROUP_ID`, `APEX_SESSION.ATTACH`/`DETACH`, and `APEX_UTIL.SET_SESSION_STATE` when given an `ApexSessionContext`, delegating plain `OracleSessionContext` directly to `OracleSessionManager`. |

## 2. Server-Side ORDS REST Data Source API (`server.py`)

| Symbol | Behavior |
| :--- | :--- |
| [`parse_ords_qbe`](../../../../../python/vertebra/extensions/ords/server.py)[^src-extensions-ords-server-py] & `ORDSQBEQuery` | Parses `?q={...}` filters (`$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`, `$like`, `$instr`, `$between`, `$and`, `$or`, `$null`, `$orderby` with `'ASC'`/`'DESC'` and `1`/`-1`) against an explicit `allowed_columns` set, rejects non-scalar operands and depth/node overflows with `ORDSQueryError` (HTTP `400`), and compiles parameterized SQL for `oracle`, `postgres`, `sqlite`, and `duckdb`. |
| `parse_ords_pagination` & `build_ords_envelope` | Validates `limit`, `offset`, and `orderBy` (with `orderBy=` precedence over `?q={"$orderby": ...}` after validating both) and builds canonical ORDS JSON envelopes (`items`, `hasMore`, `limit`, `offset`, `count`, `links`). |
| [`ORDSCollectionHandler`](../../../../../python/vertebra/extensions/ords/server.py) & `build_ords_router` | Fetches `limit + 1` rows to compute `hasMore`, negotiates `Accept` across `application/json` and `application/vnd.apache.arrow.stream` via `negotiate_media_type` (returning `406` when unacceptable), and sets `X-ORDS-{Has-More,Limit,Offset,Count}` headers on Arrow IPC streams. |

## 3. ORDS Client, Auth Providers & Canonical Duality View CRUD (`client.py`, `duality.py`)

| Symbol | Behavior |
| :--- | :--- |
| [`ORDSError`](../../../../../python/vertebra/extensions/ords/client.py)[^src-extensions-ords-client-py] | Structured HTTP error carrying `status_code`, `method`, `url`, decoded `payload`, `headers`, and `error_code` (`code` / `o:errorCode`) with a sanitized string message. |
| `ORDSBearerAuth`, `ORDSCustomHeaderAuth`, `ORDSOAuth2ClientCredentialsAuth` | Pluggable `ORDSAuthProvider` implementations validating headers against CR/LF injection; OAuth2 client-credentials uses single-flight `asyncio.Lock` caching, expiry refresh, and single `401` retry. |
| [`ORDSOpenAPIGenerator`](../../../../../python/vertebra/extensions/ords/client.py) & `ORDSMCPSynthesizer` | Loads ORDS OpenAPI 3.0 specs (local `$ref` + `allOf`), synthesizes executable MCP tools and A2A skills, injects auth headers and W3C `traceparent`, and supports full Duality View CRUD operations. |
| [`DualityViewSpec`](../../../../../python/vertebra/extensions/ords/duality.py)[^src-extensions-ords-duality-py] & [`DualityViewMCPHandler`](../../../../../python/vertebra/extensions/ords/duality.py) | Targets canonical `/ords/<schema>/<view>/` paths with `list_documents`, `get_document`, `create_document`, `put_document` (`If-Match`), and `delete_document` (`If-Match`). |

## 4. Opt-In APEX Islands, Persistent Offline Sync & Multi-Verb Gateway (`apex/bridge.py`, `apex/gateway.py`)

| Symbol | Behavior |
| :--- | :--- |
| [`ApexIslandRegistry`](../../../../../python/vertebra/extensions/ords/apex/bridge.py)[^src-extensions-ords-apex-bridge-py] & `ApexFederatedQuery` | Renders `<vertebra-island>` HTML mounts, syncs `page_items` with `LiveState`, and compiles DataFusion federated query plans enriched with APEX session binds. |
| [`ApexOfflineSyncEngine`](../../../../../python/vertebra/extensions/ords/apex/bridge.py), `MemoryApexOfflineSyncStore`, `CacheApexOfflineSyncStore`, `SQLSpecApexOfflineSyncStore` | Reconciles offline mutations in HLC order against in-memory or durable `AsyncCacheStore`/`SQLSpecStore` backends protected by bounded `set_if_absent` lease-key locks with owner-checked `finally` release. |
| [`ApexGateway`](../../../../../python/vertebra/extensions/ords/apex/gateway.py)[^src-extensions-ords-apex-gateway-py] & [`AsyncConfirmationGate`](../../../../../python/vertebra/agent/confirmation.py)[^src-agent-confirmation-py] | Executes PL/SQL processes inside `ApexSessionManager.acquire_scoped` and dispatches `GET`, `POST`, `PUT`, `PATCH`, and `DELETE` ORDS REST requests with policy evaluation, confirmation gates, auth providers, `If-Match` ETags, and `ORDSError`. |

## 5. TypeScript Client (`@vertebra/client/ords`, `@vertebra/client/ords/apex`)

- [`js/vertebra-client/src/ords/index.ts`](../../../../../js/vertebra-client/src/ords/index.ts)[^src-src-ords-index-ts] exports `ORDSClient` (`list`, `listArrow`, `get`, `create`, `update`, `remove`), `encodeOrdsQbe`, `ORDSError`, and typed collection/Arrow response interfaces.
- [`js/vertebra-client/src/ords/apex.ts`](../../../../../js/vertebra-client/src/ords/apex.ts)[^src-src-ords-apex-ts] exports `ApexRegion`, `ApexOfflineOutbox`, `ApexConflictError`, and `<vertebra-island>` parsing utilities.

[^src-extensions-ords-init-py]: `python/vertebra/extensions/ords/__init__.py` — Consolidated ORDS and opt-in APEX package exports.
[^src-extensions-ords-session-py]: `python/vertebra/extensions/ords/session.py::OracleSessionManager` — General Oracle/ORDS session scoping, real `AsyncOraclePool` support, and HMAC/JWKS auth.
[^src-extensions-ords-server-py]: `python/vertebra/extensions/ords/server.py::ORDSCollectionHandler` — Server-side ORDS QBE parser, pagination, JSON envelope, and Arrow IPC negotiation.
[^src-extensions-ords-client-py]: `python/vertebra/extensions/ords/client.py::ORDSOpenAPIGenerator` — ORDS auth providers, structured `ORDSError`, OpenAPI loader, and MCP synthesizer.
[^src-extensions-ords-duality-py]: `python/vertebra/extensions/ords/duality.py::DualityViewMCPHandler` — Canonical `/ords/<schema>/<view>/` 26ai Duality View full CRUD handler.
[^src-extensions-ords-apex-session-py]: `python/vertebra/extensions/ords/apex/session.py::ApexSessionManager` — Opt-in APEX session manager subclass and `ApexSessionAuth`.
[^src-extensions-ords-apex-bridge-py]: `python/vertebra/extensions/ords/apex/bridge.py::ApexOfflineSyncEngine` — APEX island registry, persistent lease-locked offline HLC sync stores, and federated query bridge.
[^src-extensions-ords-apex-gateway-py]: `python/vertebra/extensions/ords/apex/gateway.py::ApexGateway` — Policy-gated APEX PL/SQL and multi-verb ORDS REST MCP/A2A gateway.
[^src-agent-confirmation-py]: `python/vertebra/agent/confirmation.py::AsyncConfirmationGate` — Shared `AsyncConfirmationGate` implementation imported by APEX gateway.
[^src-src-ords-index-ts]: `js/vertebra-client/src/ords/index.ts::ORDSClient` — TypeScript `@vertebra/client/ords` client, QBE encoder, Arrow fetch, and `ORDSError`.
[^src-src-ords-apex-ts]: `js/vertebra-client/src/ords/apex.ts::ApexRegion` — TypeScript `@vertebra/client/ords/apex` region bridge and offline outbox.
[^src-tests-unit-extensions-ords-py]: `tests/unit/extensions/ords/test_ords.py` — Unit tests for ORDS and APEX integration.
