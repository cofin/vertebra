---
type: Task
id: "ch15:t01"
chapter_id: ch15-ords-clean-break-and-api
title: "Replace extensions.apex with extensions.ords, fix OracleSessionManager, add JWKS auth and persistent offline sync"
description: "Clean-break migrate python/vertebra/extensions/apex/ to python/vertebra/extensions/ords/ with zero deprecated aliases, fix live AsyncOraclePool crashes, separate opt-in ApexSessionManager, add asymmetric JWKS verification, and back ApexOfflineSyncEngine with AsyncCacheStore/SQLSpecStore."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - python/vertebra/extensions/apex/__init__.py
  - python/vertebra/extensions/apex/session.py
  - python/vertebra/extensions/apex/bridge.py
  - python/vertebra/extensions/apex/gateway.py
  - python/vertebra/extensions/apex/openapi.py
  - python/vertebra/db/adapters/oracle/driver.py
  - python/vertebra/db/adapters/oracle/_native.pyi
  - python/vertebra/framework/security/jwt.py
  - python/vertebra/framework/security/config.py
  - python/vertebra/cache/_async.py
  - python/vertebra/extensions/sqlspec/store.py
  - tests/unit/extensions/apex/test_apex_session.py
files:
  - python/vertebra/extensions/ords/__init__.py
  - python/vertebra/extensions/ords/session.py
  - python/vertebra/extensions/ords/client.py
  - python/vertebra/extensions/ords/duality.py
  - python/vertebra/extensions/ords/apex/__init__.py
  - python/vertebra/extensions/ords/apex/session.py
  - python/vertebra/extensions/ords/apex/bridge.py
  - python/vertebra/extensions/ords/apex/gateway.py
tests:
  - tests/unit/extensions/ords/__init__.py
  - tests/unit/extensions/ords/test_ords_session.py
  - tests/unit/extensions/ords/test_ords_sync_store.py
estimated_loc: 950
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:00:00Z"
commit: "ae546338e"
last_verified_at: "2027-01-02T04:16:00Z"
last_verified_commit: "ae546338e"
verification_evidence: "Clean-break python/vertebra/extensions/ords/ migration, real AsyncOraclePool lease/release(discard)/set_session_attrs, opt-in ApexSessionManager, RS256/ES256 JWKS auth, and persistent AsyncCacheStore/SQLSpecStore offline sync verified via ruff, mypy, pyright, make review-check, and 313/313 ORDS/packaging pytest tests."
sources:
  - id: apex-session
    resource: repo:python/vertebra/extensions/apex/session.py::OracleSessionManager
    title: "Current OracleSessionManager and ApexSessionAuth implementation"
  - id: apex-bridge
    resource: repo:python/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine
    title: "Current in-memory ApexOfflineSyncEngine and island bridge"
  - id: oracle-pool
    resource: repo:python/vertebra/db/adapters/oracle/driver.py::AsyncOraclePool
    title: "Real AsyncOraclePool lease, acquire, and release signatures"
  - id: jwks-verifier
    resource: repo:python/vertebra/framework/security/jwt.py::JWKSVerifier
    title: "Shared asymmetric JWKS verifier"
  - id: cache-store
    resource: repo:python/vertebra/cache/_async.py::AsyncCacheStore
    title: "Shared AsyncCacheStore backend"
  - id: sqlspec-store
    resource: repo:python/vertebra/extensions/sqlspec/store.py::SQLSpecStore
    title: "Standalone SQLSpecStore key-value backend"
tags:
  - ords
  - apex
  - oracle
  - session
  - jwks
  - offline-sync
---

# `ch15:t01` — Replace `extensions.apex` with `extensions.ords`, Fix Session Scoping, Add JWKS Auth & Persistent Sync

## Objective & Scope Boundary

Execute the clean-break package move from `python/vertebra/extensions/apex/` to `python/vertebra/extensions/ords/` (`#729`) with zero deprecated aliases. Fix all live `OracleSessionManager` crashes [^apex-session] against real `AsyncOraclePool` [^oracle-pool], isolate APEX PL/SQL hooks in an opt-in `ApexSessionManager` subclass, add asymmetric JWKS verification via `JWKSVerifier` [^jwks-verifier], and replace the in-memory-only `OrderedDict` state in `ApexOfflineSyncEngine` [^apex-bridge] with pluggable `AsyncCacheStore` [^cache-store] and `SQLSpecStore` [^sqlspec-store] persistence.

Out of scope for this task: ORDS server QBE/pagination/Arrow routes (`ch15:t02`), ORDS client auth/CRUD/verb enhancements (`ch15:t03`), and TypeScript/wheel/docs migration (`ch15:t04`). Remove `python/vertebra/extensions/apex/` once all modules are relocated cleanly into `python/vertebra/extensions/ords/`.

## Bounded Read Manifest

- `python/vertebra/extensions/apex/{__init__,session,bridge,gateway,openapi}.py` — Existing modules relocated and refactored into `python/vertebra/extensions/ords/`.
- `python/vertebra/db/adapters/oracle/{driver.py,_native.pyi}` — Exact `AsyncOraclePool.lease()`, `async def acquire()`, `async def release(client, discard=...)`, and `@final AsyncOracleClient.set_session_attrs(...)` signatures.
- `python/vertebra/framework/security/{jwt.py,config.py}` — `JWKSVerifier` and `JWKSConfig` APIs.
- `python/vertebra/cache/_async.py` and `python/vertebra/extensions/sqlspec/store.py` — Backing store protocols for durable offline sync state.
- `tests/unit/extensions/apex/test_apex_session.py` — Existing shielded cleanup and handoff assertions to preserve and expand.

## Symbol & Signature Contracts

Reference module ownership in `chapters/ch15-ords-clean-break-and-api/spec.md` Section 2.2:

- **`python/vertebra/extensions/ords/session.py`**:
  - `validate_oracle_ident(value: str, label: str) -> None` (1..128 chars matching `^[A-Za-z][A-Za-z0-9_$#]{0,127}$`).
  - `OracleSessionContext(msgspec.Struct, frozen=True, kw_only=True)`: `app_user: str`, `roles: tuple[str, ...] = ()`, `client_info: str | None = None`, `vpd_context: dict[str, dict[str, str]] = msgspec.field(default_factory=dict)`.
  - `ORDSHandoffClaims(msgspec.Struct, frozen=True, kw_only=True)`: `app_user: str`, `exp: int`, `roles: tuple[str, ...] = ()`, `iss: str | None = None`, `aud: str | None = None`, `nbf: int | None = None`, `sub: str | None = None`, plus `to_session_context() -> OracleSessionContext`.
  - `ORDSSessionAuth`: `__init__(self, secret: str | bytes | None = None, *, header_name: str = "x-ords-handoff-token", issuer: str | None = None, audience: str | tuple[str, ...] | None = None, leeway_seconds: int = 0, jwks_config: JWKSConfig | None = None, jwks_verifier: JWKSVerifier | None = None)`. Provides `issue_handoff_token(claims)`, `verify_handoff_token(token, *, now_epoch=None)`, `async def verify_jwt_token(token)`, `authenticate_headers(headers, *, now_epoch=None)`, `async def authenticate_headers_async(headers, *, now_epoch=None)`, and `async def aclose()`.
  - `OracleSessionManager`:
    - `build_attach_plsql(context: OracleSessionContext, *, context_package_proc: str | None = None) -> tuple[str, dict[str, Any]]` — emits `DBMS_SESSION.SET_IDENTIFIER(:app_user)`, optional `DBMS_APPLICATION_INFO.SET_CLIENT_INFO(:client_info)`, and `DBMS_SESSION.SET_CONTEXT` / `context_package_proc` binds (zero `APEX_*` calls).
    - `build_detach_plsql(context: OracleSessionContext | None = None, *, context_clear_proc: str | None = None) -> str | tuple[str, dict[str, Any]]` — emits `DBMS_SESSION.CLEAR_IDENTIFIER`, `DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL)`, and VPD clear calls (zero `APEX_SESSION.DETACH`).
    - `acquire_scoped(cls, pool: OraclePoolLike, context: OracleSessionContext, *, trace_id=None, span_id=None, module="Vertebra", action="ords.request", context_package_proc=None, context_clear_proc=None) -> AsyncGenerator[OracleConnectionLike]`.
- **`python/vertebra/extensions/ords/apex/session.py`**:
  - `ApexSessionContext(OracleSessionContext, frozen=True, kw_only=True)`: adds `app_id: int`, `page_id: int`, `session_id: int`, `workspace_id: int | None = None`, `page_items: dict[str, str] = msgspec.field(default_factory=dict)`.
  - `ApexHandoffClaims` and `ApexSessionAuth(ORDSSessionAuth)` defaulting `header_name="x-apex-handoff-token"` and mapping verified HMAC or JWKS JWT claims into `ApexSessionContext`.
  - `ApexSessionManager(OracleSessionManager)`: overrides `build_attach_plsql(context: OracleSessionContext, *, context_package_proc: str | None = None)`, `build_detach_plsql(context: OracleSessionContext | None = None, *, context_clear_proc: str | None = None)`, and `acquire_scoped(cls, pool: OraclePoolLike, context: OracleSessionContext, ...)` keeping the `OracleSessionContext` parameter type to satisfy Liskov substitution cleanly under `mypy --strict` (`[override]`) and `pyright`. When `isinstance(context, ApexSessionContext)`, emit `APEX_UTIL.SET_SECURITY_GROUP_ID`, `APEX_SESSION.ATTACH`, `APEX_UTIL.SET_SESSION_STATE`, and `APEX_SESSION.DETACH` alongside standard VPD/identifier statements; when a plain `OracleSessionContext` is passed, delegate cleanly to `super()` (or validate `ApexSessionContext` where APEX-only context is required).
- **`python/vertebra/extensions/ords/apex/bridge.py`**:
  - `ApexOfflineSyncStore(Protocol)`: async `get_watermark`, `set_watermark`, `get_etag`, `compare_and_set_etag`, `get_hlc`, `advance_hlc`.
  - `MemoryApexOfflineSyncStore(max_tracked_entries: int = 10_000)`, `CacheApexOfflineSyncStore(store: AsyncCacheStore, *, key_prefix: str = "vtb:apex:sync:", ttl_seconds: float | None = None, lock_ttl_seconds: float = 5.0, lock_timeout_seconds: float = 2.0)`, and `SQLSpecApexOfflineSyncStore(store: SQLSpecStore, *, key_prefix: str = "vtb:apex:sync:", ttl_seconds: float | None = None, lock_ttl_seconds: float = 5.0, lock_timeout_seconds: float = 2.0)`.
  - **Bounded Lease-Key Locking (`CacheApexOfflineSyncStore` & `SQLSpecApexOfflineSyncStore`)**: Guard every read-modify-write mutation (`compare_and_set_etag`, monotonic `set_watermark`, and `advance_hlc`) with a per-scope/key lease acquired via `store.set_if_absent(lock_key, token, ttl=lock_ttl_seconds)` on `AsyncCacheStore` (`store.set_if_absent(lock_key, token, expires_in=lock_ttl_seconds)` on `SQLSpecStore`), retrying with bounded sleep/backoff until `lock_timeout_seconds` (failing closed with `TimeoutError` on lock acquisition exhaustion), and releasing the lease in a `finally` block only when the stored value still equals `token` so an expired lease never deletes a newer holder's lock.
  - `ApexOfflineSyncEngine(..., store: ApexOfflineSyncStore | AsyncCacheStore | SQLSpecStore | None = None, scope: str = "default")` using `ApexSessionManager.acquire_scoped` when persisting accepted items to `pool`.
- **Relocated scaffolding in `ords/client.py`, `ords/duality.py`, `ords/apex/gateway.py`**:
  - Move existing `openapi.py` symbols into `ords/client.py` (`ORDSOpenAPIGenerator`, `ORDSMCPSynthesizer`, `ORDSEndpointSpec`, `ORDSTransportProtocol`) and `ords/duality.py` (`DualityViewSpec`, `DualityViewMCPHandler`), and relocate `gateway.py` to `ords/apex/gateway.py` referencing `ApexSessionManager` so `ords` imports cleanly for `t02` and `t03`.

## Edge Cases & Error Semantics

| Scenario | Required Behavior |
| --- | --- |
| Real `AsyncOraclePool` (`lease()` available) | Check out via `async with pool.lease() as conn:`; set/reset attrs via `conn.set_session_attrs(...)` only; on detach/reset error call `conn.evict_connection()` so the physical session is discarded and never reused. |
| Raw native `AsyncOraclePool` (`async def acquire()` + `async def release(client, discard=...)`) | `client = await pool.acquire()`, execute attach/yield/detach, and always call `await pool.release(client, discard=needs_evict)` in shielded `finally`. |
| Third-party pool (`acquire()` returns async context manager, writable attrs, no `set_session_attrs`) | Enter `async with pool.acquire() as conn:` and fall back to attribute assignment (`module`, `action`, `client_identifier`, `ecid`, `econtext_id`). |
| Frozen PyO3 `AsyncOracleClient` (no `.module` setter, has `set_session_attrs`) | Never invoke `setattr` on `module`/`action`/`client_identifier`/`ecid`/`econtext_id`; zero `AttributeError`s during attach or reset. |
| Non-APEX Oracle DB using `OracleSessionManager` | Emits zero `APEX_SESSION` or `APEX_UTIL` calls; `ApexSessionManager` emits them only when explicitly selected. |
| `ORDSSessionAuth` / `ApexSessionAuth` constructed with neither `secret` nor `jwks_config`/`jwks_verifier` or `leeway_seconds < 0` | Raise `ValueError` fail-closed. |
| JWKS JWT with RS256/ES256, expired within `leeway_seconds`, expired past `leeway_seconds`, or wrong `alg`/`iss`/`aud` | Accept within `leeway_seconds`; return `None` on invalid signature, algorithm, expiry, or audience/issuer mismatch. |
| Two `ApexOfflineSyncEngine` instances sharing one `AsyncCacheStore` or `SQLSpecStore` | Watermarks, ETags, and HLC state written by instance A are visible and enforced by instance B; stale HLC or mismatched ETag returns in `conflict_ids`. Under concurrent read-modify-write races, bounded `set_if_absent` lease-key locking serializes `compare_and_set_etag` (exactly 1 winner), enforces monotonic `set_watermark` (never regresses), and advances `advance_hlc` strictly monotonically; lease acquisition timeout fails closed with `TimeoutError`. |
| `asyncio.CancelledError` during detach cleanup | Shield detach, `set_session_attrs` reset, and pool discard/eviction before re-raising `CancelledError`. |

## Public-Seam Test Blueprint

- `tests/unit/extensions/ords/test_ords_session.py`:
  - Real `AsyncOraclePool` shape tests (using a `@final`-like slotted native client stub exposing ONLY `set_session_attrs`, `execute`, `close`, `closed`, `connection_tag` plus an `AsyncOraclePool` wrapper) proving zero `TypeError` on `acquire()` and zero `AttributeError` on `setattr`, plus `discard=True` on detach failure.
  - Separate PL/SQL assertions verifying `OracleSessionManager` emits zero `APEX_*` statements while `ApexSessionManager` emits `APEX_SESSION.ATTACH`/`DETACH` and `APEX_UTIL.SET_SESSION_STATE`.
  - HMAC handoff tests with `leeway_seconds` (`exp` and `nbf` boundary checks) plus real ephemeral RSA (`RS256`) and EC (`ES256`) keypair JWKS verification tests using `JWKSVerifier` with an injectable `StubRequester` JWKS endpoint.
  - Shielded cancellation and cleanup-error chaining tests migrated from `test_apex_session.py`.
- `tests/unit/extensions/ords/test_ords_sync_store.py`:
  - Two distinct `ApexOfflineSyncEngine` instances backed by a shared `AsyncCacheStore("memory://")` and by a shared SQLite `SQLSpecStore`, verifying cross-instance watermark conflict detection, ETag CAS advancement, and HLC monotonicity.
  - Concurrent two-instance race test (using `asyncio.gather` / `asyncio.Barrier` across two `CacheApexOfflineSyncStore` instances sharing one `AsyncCacheStore` and two `SQLSpecApexOfflineSyncStore` instances sharing one SQLite `SQLSpecStore`) verifying bounded `set_if_absent` lease-key locking guarantees exactly 1 winner on racing `compare_and_set_etag`, non-regressing `set_watermark`, strictly monotonic `advance_hlc`, `finally`-block lease release, and `TimeoutError` when a held lock exceeds `lock_timeout_seconds`.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/extensions/ords tests/unit/extensions/ords && uv run --no-sync pytest tests/unit/extensions/ords/test_ords_session.py tests/unit/extensions/ords/test_ords_sync_store.py -q --tb=short
```

## Acceptance Criteria

1. `python/vertebra/extensions/apex/` is removed with zero alias modules left behind; `python/vertebra/extensions/ords/` and `python/vertebra/extensions/ords/apex/` import cleanly.
2. `OracleSessionManager.acquire_scoped` succeeds against real `AsyncOraclePool` shapes (`lease()`, `await acquire()`+`release(discard=...)`, and async-CM `acquire()`) without `setattr` failures on slotted/PyO3 clients.
3. `OracleSessionManager` emits no `APEX_*` PL/SQL; `ApexSessionManager` emits APEX attach/detach PL/SQL for `ApexSessionContext`, delegates plain `OracleSessionContext` cleanly to `super()`, and passes `mypy --strict` and `pyright` with zero `[override]` errors.
4. `ORDSSessionAuth` and `ApexSessionAuth` verify both HMAC-SHA256 tokens (with `leeway_seconds`) and asymmetric `RS256`/`ES256` JWTs via `JWKSVerifier`.
5. `ApexOfflineSyncEngine` persists watermarks, ETags, and HLC state across instances via `CacheApexOfflineSyncStore` and `SQLSpecApexOfflineSyncStore` with bounded `set_if_absent` lease-key locking passing concurrent two-instance race tests.

## Notes & Discoveries

- Real `AsyncOraclePool.acquire()` in `python/vertebra/db/adapters/oracle/driver.py` is an `async def` returning `NativeAsyncOracleClient`, while `AsyncOraclePool.lease()` is an `@asynccontextmanager` yielding `AsyncOracleDriver`. Both native client and driver expose `set_session_attrs(client_identifier=..., module=..., action=..., ecid=...)` and do not expose writable `.module`/`.ecid` attributes.

[^apex-session]: `python/vertebra/extensions/apex/session.py::OracleSessionManager`
[^apex-bridge]: `python/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine`
[^oracle-pool]: `python/vertebra/db/adapters/oracle/driver.py::AsyncOraclePool`
[^jwks-verifier]: `python/vertebra/framework/security/jwt.py::JWKSVerifier`
[^cache-store]: `python/vertebra/cache/_async.py::AsyncCacheStore`
[^sqlspec-store]: `python/vertebra/extensions/sqlspec/store.py::SQLSpecStore`
