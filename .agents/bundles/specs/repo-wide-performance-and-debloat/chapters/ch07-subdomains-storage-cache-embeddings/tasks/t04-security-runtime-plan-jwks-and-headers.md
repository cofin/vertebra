---
type: Task
id: "ch07:t04"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Precompute SecurityRuntimePlan, lazy headers, JWKS kid map, and CSP templates"
description: "Precompute SecurityRuntimePlan participant_names and security_cookie_names, cache (route, plan) on request.state, make header dicts lazy, memoize effective_authorization, index JWKSVerifier by kid with loop-safe locks, and precompile CSP templates."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/security/plugin/core.py
  - src/py/vertebra/framework/security/plugin/mechanisms.py
  - src/py/vertebra/framework/security/principal.py
  - src/py/vertebra/framework/security/surface.py
  - src/py/vertebra/framework/security/policy.py
  - src/py/vertebra/framework/security/jwt.py
  - src/py/vertebra/framework/security/headers.py
  - src/py/vertebra/framework/security/csrf.py
files:
  - src/py/vertebra/framework/security/plugin/core.py
  - src/py/vertebra/framework/security/plugin/mechanisms.py
  - src/py/vertebra/framework/security/principal.py
  - src/py/vertebra/framework/security/surface.py
  - src/py/vertebra/framework/security/policy.py
  - src/py/vertebra/framework/security/jwt.py
  - src/py/vertebra/framework/security/headers.py
  - src/py/vertebra/framework/security/csrf.py
tests:
  - src/py/tests/unit/framework/security/test_plugin.py
  - src/py/tests/unit/framework/security/test_principal.py
  - src/py/tests/unit/framework/security/test_surface.py
  - src/py/tests/unit/framework/security/test_jwt.py
  - src/py/tests/unit/framework/security/test_csrf.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
  - src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py
estimated_loc: -420
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: sec-plugin
    resource: repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin
    title: "Repeated route/plan lookups and reflection-based cookie scanning"
  - id: sec-mech
    resource: repo:src/py/vertebra/framework/security/plugin/mechanisms.py::read_request_context
    title: "Eager headers dict materialization and per-request participant sorting"
  - id: sec-principal
    resource: repo:src/py/vertebra/framework/security/principal.py::SecurityContext
    title: "Unmemoized effective_authorization recomputed on every guard check"
  - id: sec-jwt
    resource: repo:src/py/vertebra/framework/security/jwt.py::JWKSVerifier
    title: "Linear JWKS key scan, double header decode, and loop-bound asyncio.Lock"
  - id: sec-headers
    resource: repo:src/py/vertebra/framework/security/headers.py::ContentSecurityPolicy
    title: "Per-request CSP directive serialization"
tags:
  - security
  - jwt
  - csp
  - performance
  - debloat
---

# ch07:t04 — Precompute SecurityRuntimePlan, lazy headers, JWKS kid map, and CSP templates

## Objective & Scope Boundary

Deliver +30–50% faster security guard and authentication pipelines by precomputing route/cookie metadata at init/ready time, caching per-request lookups, avoiding eager header copies, optimizing JWKS verification, and precompiling CSP templates.

- **`SecurityPlugin` & `SecurityRuntimePlan`** (`plugin/core.py`, `plugin/mechanisms.py`, `policy.py`, `surface.py`, `csrf.py`)[^sec-plugin][^sec-mech]:
  - Precompute `participant_names: tuple[str, ...]` on `SecurityRuntimePlan` at route compile time (and default participant names on `SecurityPlugin`) instead of rebuilding `_ordered_participant_names()` per request.
  - Precompute `security_cookie_names: frozenset[str]` and `session_cookie_prefixes: tuple[str, ...]` per app in `_resolve_session_cookie_on_ready()` / `__init__` instead of reflecting over mechanism attributes on every unsafe CSRF check.
  - Cache `(route, plan)` on `request.state` on first guard lookup and reuse across auth guard, CSRF guard, CSP nonce guard, and `before_send` hook.
  - Avoid eager full lowercased `headers` dict materialization on public/unauthenticated routes and single-header checks: inside `read_request_context()` and mechanism evaluation, query `request.headers` directly (`get`/`get_all` on native PyO3 `Headers`) without copying all request headers upfront, and materialize a real populated `LoweredHeaders` (preserving `.duplicates: frozenset[str]` whenever `plugin._lowered_headers_type` is active, as checked by `src/py/vertebra/agent/core/identity.py`) or `dict[str, str]` only when constructing `SecurityContext.headers` (or when full header maps are required), ensuring `msgspec.json.encode(security_ctx)` and `json.dumps(security_ctx.headers)` always serialize every lowercased header via C `PyDict_Next` without empty-dict loss.
  - Precompute static `Set-Cookie` suffix strings in `CsrfMiddleware` so `build_cookie_header(token)` concatenates once.
- **`SecurityContext.effective_authorization`** (`principal.py`)[^sec-principal]:
  - Declare `weakref=True` on `SecurityContext(msgspec.Struct, frozen=True, kw_only=True, weakref=True)` and memoize the computed `AuthorizationSnapshot` in a lock-guarded `dict[int, AuthorizationSnapshot]` keyed by `id(self)` with entry cleanup registered via `weakref.finalize(self, _AUTHZ_CACHE.pop, id(self), None)` (compatible with unhashable frozen `msgspec.Struct` carrying `headers: dict[str, str]`, without adding extra serialized struct fields) so multi-guard routes and DI providers evaluate `resolve_authorization()` at most once per `SecurityContext`.
- **`JWKSVerifier`** (`jwt.py`)[^sec-jwt]:
  - Index keys in `_update_jwk_set()` into `_keys_by_kid: dict[str, Any]` (plus `_single_key: Any | None`) for O(1) lookup.
  - Decode the JWT unverified header once (reuse parsed header/alg/kid rather than invoking PyJWT header parsing twice).
  - Replace the constructor-bound `self._async_lock = asyncio.Lock()` with a per-event-loop lock via `WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]` guarded by `self._sync_lock` so one verifier works safely across multiple loops.
- **`ContentSecurityPolicy`** (`headers.py`)[^sec-headers]:
  - Precompile static CSP header strings and nonce-interpolation templates (`tuple[str, ...]` chunks joined around `nonce`) inside `__post_init__` so `serialize(nonce=...)` performs a single validation plus string join.
- **Non-breaking debloat**: Consolidate duplicated sync/async mechanism evaluation, bearer/cookie verification branches, and repeated guard helpers across `plugin/core.py`, `plugin/mechanisms.py`, and `principal.py` (contributing roughly `-420` LOC toward the `-1,090` LOC `framework/security/` target shared with `t05`).

Out of scope: `crypto.py`, `sessions.py`, `rate_limit.py`, `operations.py`, `_refresh_stores.py`, `revocation.py`, `step_up.py` (`t05`).

## Bounded Read Manifest

- `src/py/vertebra/framework/security/plugin/core.py`
- `src/py/vertebra/framework/security/plugin/mechanisms.py`
- `src/py/vertebra/framework/security/principal.py`
- `src/py/vertebra/framework/security/surface.py`
- `src/py/vertebra/framework/security/policy.py`
- `src/py/vertebra/framework/security/jwt.py`
- `src/py/vertebra/framework/security/headers.py`
- `src/py/vertebra/framework/security/csrf.py`

## Contracts & Edge Cases

- **`SecurityContext` frozen/equality semantics**: Declaring `weakref=True` and storing memoized `effective_authorization` externally by `id(self)` with `weakref.finalize` cleanup preserves `msgspec.Struct` equality, repr, field layout, and `msgspec.json.encode` output without requiring `SecurityContext` to be hashable and without leaking entries after GC.
- **Multi-app `SecurityPlugin` isolation**: Precomputed `_security_cookies_by_app` remains keyed by `id(app)` (falling back to default precomputed set when `app is None`), preserving multi-app cookie isolation.
- **Header lookup & `LoweredHeaders.duplicates` parity**: Mechanism probes (`read_request_context()` / `evaluate_mechanisms_*`) avoid copying every request header when checking specific credentials or public routes; whenever `SecurityContext.headers` is populated, it holds a real populated `LoweredHeaders` (preserving `.duplicates: frozenset[str]` for duplicate IAP header rejection in `agent/core/identity.py`) or `dict[str, str]` so `isinstance(ctx.headers, dict)`, `msgspec.json.encode(ctx)`, and `json.dumps(ctx.headers)` serialize 100% of lowercased headers accurately.
- **JWKS key rotation & `kid=None`**: A single-key JWKS still matches tokens lacking `kid`; multi-key JWKS without `kid` still returns `None` and triggers bounded refresh rules.
- **CSP nonce validation**: `ContentSecurityPolicy.serialize(nonce=...)` still rejects empty, whitespace, quote, semicolon, and control-character nonces with `ImproperConfigurationError`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Cached `(route, plan)` | Request passing through auth, CSRF, CSP nonce, and `before_send` | `_route_for` executes once per request; guards read cached tuple from `request.state` |
| Precomputed `security_cookie_names` | Unsafe POST with `csrf_exempt_header_credentials=True` | Exempts header-only auth without per-request mechanism reflection; still rejects when any security or session-prefix cookie is present |
| Memoized `effective_authorization` & lazy header probes | `SecurityContext` with 3 restrictions checked by 4 `Guard` predicates + public-route header probe + duplicate-header IAP check + `msgspec.json.encode(ctx)` | `resolve_authorization` runs once, `weakref.finalize` clears cache on GC, public/single-header mechanism checks skip eager full-header dict allocation, and materialized `SecurityContext.headers` preserves `LoweredHeaders.duplicates` and full `msgspec.json.encode`/`json.dumps` serialization |
| `JWKSVerifier` O(1) kid + multi-loop | 20-key JWKS verified across two sequential `asyncio.run()` event loops | O(1) dict lookup hits target key; zero cross-loop `RuntimeError` |
| Precompiled CSP template | `ContentSecurityPolicy` with `nonce_directives=("script-src", "style-src")` | `serialize(nonce="abc")` produces byte-identical output and rejects invalid nonces |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security/plugin/core.py src/py/vertebra/framework/security/plugin/mechanisms.py src/py/vertebra/framework/security/principal.py src/py/vertebra/framework/security/surface.py src/py/vertebra/framework/security/policy.py src/py/vertebra/framework/security/jwt.py src/py/vertebra/framework/security/headers.py src/py/vertebra/framework/security/csrf.py
uv run --no-sync mypy src/py/vertebra/framework/security/plugin/core.py src/py/vertebra/framework/security/plugin/mechanisms.py src/py/vertebra/framework/security/principal.py src/py/vertebra/framework/security/surface.py src/py/vertebra/framework/security/policy.py src/py/vertebra/framework/security/jwt.py src/py/vertebra/framework/security/headers.py src/py/vertebra/framework/security/csrf.py
uv run --no-sync pytest src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_principal.py src/py/tests/unit/framework/security/test_surface.py src/py/tests/unit/framework/security/test_jwt.py src/py/tests/unit/framework/security/test_csrf.py src/py/tests/unit/framework/security/test_security_platform_runtime.py src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SecurityRuntimePlan` precomputes `participant_names`, `SecurityPlugin` precomputes cookie names/prefixes and caches `(route, plan)` on `request.state`, and `SecurityContext.effective_authorization` is memoized.
- [ ] `JWKSVerifier` uses a `kid -> key` dict, decodes unverified headers once, and uses a loop-safe async lock.
- [ ] `ContentSecurityPolicy` precompiles static and nonce templates while keeping exact validation semantics.
- [ ] Ruff, Mypy, and all 7 security unit test files pass.

[^sec-plugin]: `repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin`
[^sec-mech]: `repo:src/py/vertebra/framework/security/plugin/mechanisms.py::read_request_context`
[^sec-principal]: `repo:src/py/vertebra/framework/security/principal.py::SecurityContext`
[^sec-jwt]: `repo:src/py/vertebra/framework/security/jwt.py::JWKSVerifier`
[^sec-headers]: `repo:src/py/vertebra/framework/security/headers.py::ContentSecurityPolicy`
