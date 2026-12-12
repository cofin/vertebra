---
type: Task
id: refresh-token-rotation:t03
chapter_id: null
title: SecurityPlugin token-pair wiring and built-in refresh and logout endpoints
description: Add TokenRouteConfig, SecurityPlugin(token_pairs=..., token_routes=...) with DI registration and startup validation, and a private _token_endpoints module serving refresh and logout.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["refresh-token-rotation:t01", "refresh-token-rotation:t02"]
read_set:
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/jwt.py
  - src/py/vertebra/framework/security/refresh_tokens.py
  - src/py/vertebra/framework/security/__init__.py
  - src/py/vertebra/framework/asyncapi.py
  - src/py/tests/unit/framework/security/test_plugin.py
  - src/py/tests/unit/framework/security/test_config.py
  - src/py/tests/unit/framework/security/test_security_platform_e2e.py
  - src/py/tests/unit/framework/security/test_principal.py
files:
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/framework/security/_token_endpoints.py
  - src/py/vertebra/framework/security/__init__.py
tests:
  - src/py/tests/unit/framework/security/test_plugin.py
  - src/py/tests/unit/framework/security/test_config.py
  - src/py/tests/unit/framework/security/test_security_platform_e2e.py
  - src/py/tests/unit/framework/security/test_principal.py
estimated_loc: 480
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: Plugin gaining token_pairs and token_routes
  - id: security-config
    resource: repo:src/py/vertebra/framework/security/_config.py::SecurityConfig
    title: Config consulted for cookie, revocation, epoch, and CSRF consistency
  - id: token-cookie-config
    resource: repo:src/py/vertebra/framework/security/_config.py::TokenCookieConfig
    title: Cookie config compared against TokenPairService.cookie_config
  - id: token-pair-service
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPairService
    title: Service behind the endpoints
  - id: occupied-paths
    resource: repo:src/py/vertebra/framework/asyncapi.py::AsyncAPIPlugin
    title: Occupied-path scan pattern for plugin-registered routes
  - id: e2e-dual-test
    resource: repo:src/py/tests/unit/framework/security/test_security_platform_e2e.py::test_e2e_dual_cookie_bearer_jwt_csrf_refresh_replay_and_cli_routes
    title: Existing e2e test with app-authored refresh and logout routes
tags: [feature, security, refresh-tokens, plugin, tdd]
---

## Objective & Scope Boundary

Register `TokenPairService`[^token-pair-service] through `SecurityPlugin`[^security-plugin] and serve the refresh and logout endpoints from root `spec.md` section 2.4.
Add `TokenRouteConfig` to `_config.py` and export it.
Do not change the stores, `rotate`, the CSRF guard (done in `t02`), or app-authored routes in the existing e2e test[^e2e-dual-test].

## Bounded Read Manifest

- `plugin.py`: `__slots__`, `__init__`, properties, `on_app_init`, `_read_request_context`, `_authenticate_bearer_async`, `_authenticate_cookie_jwt_async`, `_security_cookie_names`, and the `ensure_module("vertebra.cli.security")` lazy-load pattern in `on_cli_init`.
- `jwt.py`: `JWTAuthGuard.revocation`, `JWTAuthGuard.verify_token_async` (store fallback), and `JWKSVerifier.revocation`.
- `_config.py`: `SecurityConfig`[^security-config], `TokenCookieConfig`[^token-cookie-config], and the `_is_valid_cookie_path` helper.
- `refresh_tokens.py`: `TokenPairService` public methods and properties, the four DTOs from `t01`, `RefreshRotationOutcome`.
- `asyncapi.py`: `AsyncAPIPlugin._collect_occupied_get_paths`[^occupied-paths] for scanning `Route`, `Router`, `Controller`, and decorated callables.
- `test_plugin.py`: `test_security_plugin_token_cookies_properties_di_and_lazy_config_imports` and its subprocess import probe.
- `test_security_platform_e2e.py`: `test_e2e_dual_cookie_bearer_jwt_csrf_refresh_replay_and_cli_routes` for fixtures, secrets, and the `vtb security routes` invocation.

## Symbol & Signature Contracts

Use `TokenRouteConfig` and the `SecurityPlugin.__init__` / `token_pairs` signatures from root `spec.md` section 2.2.

`plugin.py`:

- Type `token_pairs` as `TokenPairService | None` under `TYPE_CHECKING` only; the module must not import `refresh_tokens` at load.
- Add `_token_pairs` and `_token_routes` to `__slots__`.
- `__init__` raises `ImproperConfigurationError` when `token_routes` is set without `token_pairs`, and runs the consistency checks below when `token_pairs` is set.
- `on_app_init` calls `ensure_module("vertebra.framework.security._token_endpoints").register_token_endpoints(app_config, plugin=self, service=self._token_pairs, routes=self._token_routes)` when `token_pairs` is set.
- Expose two private async hooks for the endpoint module: `_client_key_for(request) -> str` (client IP from `_read_request_context`) and `_verify_access_principal(request) -> Principal[Any] | None` (runs `_authenticate_bearer_async` then `_authenticate_cookie_jwt_async` with `excluded=True` and returns the first authenticated principal).

`_token_endpoints.py` (private, module docstring, `__all__ = ("register_token_endpoints",)`):

```python
def register_token_endpoints(
    app_config: AppConfig,
    *,
    plugin: SecurityPlugin,
    service: TokenPairService,
    routes: TokenRouteConfig | None,
) -> None:
    """Register token-pair DI providers and, when ``routes`` is set, the refresh and logout endpoints.

    Args:
        app_config: Application config receiving providers, state, and routes.
        plugin: Owning plugin supplying client-key and best-effort access verification hooks.
        service: Token-pair service backing the endpoints.
        routes: Endpoint paths and metadata, or ``None`` to register providers only.

    Raises:
        ImproperConfigurationError: When an existing POST or ANY route occupies an endpoint path.
    """
```

- Providers via `app_config.dependencies.setdefault(...)` with `Provider.value(..., scope="app")` for `TokenPairService`, `RefreshTokenService`, and `RefreshTokenStore`; state keys `token_pairs`, `refresh_tokens`, `refresh_token_store`.
- Build new `Route` objects on every call (route `opt` is mutated by `receive_route`), with `auth=public()`, `name="security.token_refresh"` / `"security.token_logout"`, `tags=routes.tags`, `include_in_schema=routes.include_in_schema`.
- Set opts `{"csrf_required": True, "csrf_exempt_cookieless": True}` only when `plugin.csrf_middleware is not None`.
- Handlers take `request: Request`, decode bodies with `vertebra.utils.serializers.decode_json(body, type=RefreshTokenRequest)`, encode with `encode_json_bytes`, and return `Response` objects carrying the status and headers from root `spec.md` section 2.4.
- Map `RefreshRotationOutcome` to status through one module-level `Final` mapping.

Startup consistency checks in `SecurityPlugin.__init__` (each raises `ImproperConfigurationError` with the offending field named). The revocation checks mirror how verification resolves its store: `JWTAuthGuard.verify_token_async` uses the passed `config.revocation_store`, else its own `revocation`; `_verify_security_epoch_async` reads only `config.epoch_store`. A service without a revocation store is allowed.

| Condition | Message subject |
| --- | --- |
| `service.cookie_config is not None` and `config.token_cookies != service.cookie_config` | `token_pairs.cookie_config must equal SecurityConfig.token_cookies` |
| `token_routes` set, `service.cookie_config is not None`, `config.csrf is None` | Cookie endpoints require `CsrfConfig` |
| `service.revocation_store` set, and for `jwt_auth` or the JWKS verifier the consulted store (`config.revocation_store`, else that verifier's `revocation`) is `None` | Verifier ignores logout revocations |
| `service.revocation_store` set, and a verifier's consulted store is not the same object as `service.revocation_store` | Revocation store mismatch |
| `service.refresh_service.epoch_store` set, and `config.epoch_store` is `None` or not the same object | Epoch store mismatch; JWT epoch checks read only `SecurityConfig.epoch_store` |
| `token_routes` set and no `jwt_auth`, `jwks`, or `config.mechanisms` | Endpoints need an access-token verifier |

## Edge Cases & Error Semantics

- Refresh with malformed JSON body: `400 invalid_request`, no store access.
- Refresh with no body token and no refresh cookie: `400 invalid_request`.
- Refresh in cookie mode: expired access and refresh cookies are emitted exactly per the cookie-clearing rule in root `spec.md` section 2.4, and flushed through the plugin `before_send` hook.
- Refresh `RATE_LIMITED` or `UNAVAILABLE` with `retry_after`: `Retry-After: <seconds>`.
- Logout with an expired or forged access token: proceeds with `principal=None`; never `401`.
- Logout store failure: `503 temporarily_unavailable`, cookies untouched.
- Logout with nothing presented: `204`.
- Existing app route at an endpoint path: `ImproperConfigurationError` during `Vertebra(...)` construction.
- One plugin on two apps: each app gets its own `Route` objects and providers; both share the service.
- `SecurityPlugin(token_pairs=...)` without `token_routes`: providers only, no routes.

## Public-Seam Test Blueprint

`test_config.py`:

- `test_token_route_config_rejects_invalid_paths` parametrized over relative path, whitespace, control character, and `refresh_path == logout_path`.

`test_plugin.py`:

- `test_security_plugin_token_pairs_registers_providers_without_routes`: resolve `TokenPairService`, `RefreshTokenService`, and `RefreshTokenStore` through `DIContext`; assert no route at `/auth/refresh`.
- `test_security_plugin_token_pairs_rejects_inconsistent_config` parametrized over every startup check plus `token_routes` without `token_pairs`. Include these revocation and epoch cases: service store Y with `jwt_auth.revocation` X and no config store; service store with a verifier that consults no store; `refresh_service.epoch_store` set with `config.epoch_store` unset; and both epoch stores set but different. Add one passing case where the service store is the object `jwt_auth.revocation` holds and `config.revocation_store` is unset.
- `test_security_plugin_token_routes_reject_occupied_path`.
- Extend the subprocess probe in `test_security_plugin_token_cookies_properties_di_and_lazy_config_imports` to also import `vertebra.framework.security.plugin` and forbid `vertebra.framework.security._token_endpoints`.

`test_security_platform_e2e.py`, new `test_e2e_builtin_token_endpoints_browser_native_logout_and_cli`, using `AsyncTestClient`, `MemoryRefreshTokenStore`, `MemorySecurityEpochStore`, `MemoryAccessTokenRevocationStore`, `JWTAuthGuard`, and an app-authored login route that calls `issue_pair` then `deliver`:

- Browser: login body lacks token values; refresh without CSRF header is `403`; with header is `200` with `CookieTokenResponse` and rotated cookies; `Cache-Control: no-store` present.
- Native: `POST /auth/refresh` with JSON body and no cookies is `200` with a full `TokenPair` and no `Set-Cookie`.
- Replay of a rotated token: `401`, `outcome == "replay_detected"`, cleared cookies in cookie mode.
- A cookie-mode request with an unknown body token returns `401` with `outcome == "invalid"` and emits no `Set-Cookie`.
- Cookie mode with an access issuer that fails after rotation (a `LocalAccessTokenIssuer` whose `token_ids` callable raises on the refresh call, so `issue_claims` returns `VerificationUnavailable`) returns `503` and emits expired access and refresh cookies.
- Logout: second native family keeps rotating after the browser logs out; the browser's old access token gets `401` on a `required()` route.
- Rate limit: `RefreshTokenService(rate_limits=OperationRateLimitGuard(...))` with a budget of one returns `429` with `Retry-After` on the second call.
- `vtb security routes --json` lists `/auth/refresh` and `/auth/logout` with `policy == "public"` and `csrf == "required (cookieless-exempt)"`.

Update the `test_principal.py` export tuple with `TokenRouteConfig`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security src/py/tests/unit/framework/security
uv run --no-sync mypy src/py/vertebra/framework/security
GOOGLE_API_USE_CLIENT_CERTIFICATE=false uv run --no-sync pytest src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_config.py src/py/tests/unit/framework/security/test_security_platform_e2e.py src/py/tests/unit/framework/security/test_principal.py src/py/tests/unit/framework/security/test_csrf.py -q --tb=short
```

## Acceptance Criteria

- `SecurityPlugin(token_pairs=...)` registers the three providers and app-state entries and rejects every inconsistent configuration in the table.
- `SecurityPlugin(token_routes=...)` serves both endpoints with the exact statuses, bodies, and headers in root `spec.md` section 2.4.
- Cookie-mode responses never contain token values; Bearer-mode responses never set cookies.
- Apps without `token_pairs` get no new routes, providers, or imports; the import probe passes.
- `vtb security routes` reports both endpoints as `public` with `required (cookieless-exempt)` CSRF.

## Notes & Discoveries

None yet.

[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^security-config]: repo:src/py/vertebra/framework/security/_config.py::SecurityConfig
[^token-cookie-config]: repo:src/py/vertebra/framework/security/_config.py::TokenCookieConfig
[^token-pair-service]: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPairService
[^occupied-paths]: repo:src/py/vertebra/framework/asyncapi.py::AsyncAPIPlugin
[^e2e-dual-test]: repo:src/py/tests/unit/framework/security/test_security_platform_e2e.py::test_e2e_dual_cookie_bearer_jwt_csrf_refresh_replay_and_cli_routes
