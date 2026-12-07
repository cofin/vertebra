---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t03
title: litestar-vite 0.35.0 Runtime Parity (Inertia State/303/PRG, SSRCircuitBreaker, StdioIPCTransport, FragmentEngine, AsyncAPI 3.0)
state: completed
commit: a74ffdba
---

# t03: `litestar-vite 0.35.0` Runtime Parity (Inertia State/303/PRG, `SSRCircuitBreaker`, `StdioIPCTransport`, `FragmentEngine`, AsyncAPI 3.0)

## Read List

- `src/py/vertebra/framework/inertia/__init__.py`
- `src/py/vertebra/framework/ssr/__init__.py`
- `src/py/vertebra/framework/{vite.py,asyncapi.py}`

## Scope

1. **Inertia v3 state, PRG flash/errors, 303 redirects & struct aliases**: Add `inertia/_state.py` (`share`, `flash`, `error`, `clear_history`, `MAX_SESSION_FLASH_MESSAGES = 20`, session + HMAC-signed sessionless cookie PRG transport), `inertia/_redirects.py` (`InertiaRedirect`, `InertiaBack`, `InertiaExternalRedirect`, `InertiaRedirectMiddleware` rewriting 301/302/307 -> 303 on Inertia `PUT`/`PATCH`/`DELETE`), `InertiaConfig` parity fields (`encrypt_history`, `extra_session_page_props`, `shared_page_prop_types`, `type_gen`, `sessionless`, `flash_cookie_name`, `flash_secret`, `allow_insecure_flash_cookie`), `X-Inertia-Error-Bag` scoping, and `msgspec.Struct` top-level prop alias preservation via `msgspec.to_builtins`.
2. **SSR Circuit Breaker & `StdioIPCTransport`**: Add `ssr/_circuit_breaker.py` (thread-safe `CLOSED`/`OPEN`/`HALF_OPEN` `SSRCircuitBreaker`, `CircuitBreakerOpenError`), `ssr/_ipc.py` (`SSRIPCTransport`, NDJSON `StdioIPCTransport` with bounded stderr ring buffer and restart cap), `AsyncStdioSSRClient`, and wire circuit breaker into `SSRConfig`, `SSRPlugin`, and Inertia SSR rendering.
3. **`FragmentEngine` & `ComponentResponse`**: Add `framework/fragments.py` (`FragmentEngine` with cycle-safe transitive CSS resolution, `static`/`island` rendering with XSS-safe JSON escaping, `ComponentResponse`, `vite_fragment`) and wire into `ViteBridge` / `VitePlugin`.
4. **AsyncAPI 3.0 completeness**: Extend `framework/asyncapi.py` with `AsyncServerDef`, `AsyncOperationDef`, `add_server`, `add_operation`, protocol bindings (`{"ws": {}}` / `{"http": {}}`), path parameter extraction, and handler receive/send schema extraction.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/test_inertia_middleware.py src/py/tests/unit/framework/test_inertia_state_and_redirects.py src/py/tests/unit/framework/test_ssr.py src/py/tests/unit/framework/test_fragments.py src/py/tests/unit/framework/test_vite.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py -q`
