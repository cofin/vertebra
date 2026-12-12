---
type: Task
id: "native-websocket-routes:ch01:t08"
chapter_id: ch01-native-routes
title: Origin policy
description: Enforce the native WebSocket origin policy before the invoker, comparing host and port after default-port normalization against the Host header and scheme the proxy layer has already resolved.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t07"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/framework/middleware/_config.py
  - src/py/vertebra/framework/middleware/_builtin.py
files:
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/framework/middleware/_builtin.py
  - src/py/vertebra/testing/_client.py
  - docs/usage/routing-and-handlers.md
  - src/py/tests/unit/server/test_websocket_route_origin.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
tests:
  - src/py/tests/unit/server/test_websocket_route_origin.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
estimated_loc: 175
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: a78a02daf
last_verified_at: "2026-12-11T15:00:00Z"
last_verified_commit: 86f7cd8be
verification_evidence: "origin, app, client native WebSocket, proxy middleware suites 67 passed; ruff, mypy, pyright clean"
sources:
  - id: rust-proxy
    resource: repo:src/rs/vertebra-http/src/tls.rs::CompiledProxyHeaders
    title: "Ingress forwarded-header resolution applied before WebSocket upgrades"
  - id: proxy-config
    resource: repo:src/py/vertebra/framework/middleware/_config.py::ProxyHeadersConfig
    title: "trusted_hosts and trusted_proxy_hops"
  - id: proxy-helpers
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py
    title: "_parse_trusted_networks, _parse_ip, _ip_in_networks"
tags: [websocket, security, origins]
---

## Objective & Scope Boundary

Meet R4 with the rules in root `spec.md` section 2.5. The check runs first inside `_admit` (t07). Routes with `ws_security` skip this check; t09 hands origin enforcement to `extract_websocket_handshake`.

## Bounded Read Manifest

- `_websocket_routes.py`: `_admit` and `_deny` (t07).
- `middleware/_config.py`: `ProxyHeadersConfig` [^proxy-config].
- `middleware/_builtin.py`: `ProxyHeadersMiddleware` and the trusted-network helpers [^proxy-helpers].
- `src/rs/vertebra-http/src/tls.rs`: `CompiledProxyHeaders::apply`, which the ingress runs in `response.rs::dispatch_request` before WebSocket upgrades [^rust-proxy].

## Contracts & Edge Cases

- `_origin_allowed(scope, request, options) -> bool`, a pure function.
- `allowed_origins` set: a present `Origin` must equal one entry byte for byte.
- Neither option set: compare the normalized origin `host[:port]` with the normalized `Host` header, case-insensitively. Never compare schemes.
- Effective request scheme: `scope["scheme"]` mapped `ws`->`http`, `wss`->`https`.
- Effective request host: the `Host` header.
- `_origin_allowed` never reads forwarded headers. The ingress applies `CompiledProxyHeaders::apply` before the upgrade reaches the worker: it rewrites `Host` and passes the effective TLS flag that becomes `scope["scheme"]`. Re-applying forwarded headers would pick a different hop and refuse legitimate browsers.
- The in-process test clients have no ingress, so `_apply_trusted_proxy_headers` in `testing/_client.py` applies the same resolution to every WebSocket handshake, mounts included, through `ProxyHeadersMiddleware.resolve`, the method the middleware itself calls. It strips an untrusted peer's proxy headers and, for a trusted peer, walks `x-forwarded-for` (or RFC 7239 `for`) right to left past trusted hops and takes `x-forwarded-proto` and `x-forwarded-host` at the same hop, as `tls.rs` does.
- A missing `Origin` passes; two or more `Origin` headers fail; an unparsable `Origin` fails.
- Failure calls `_deny(403, close_code=4403)`.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_same_origin_default_ports` | Parametrized: `https://app.test` vs `Host: app.test` behind `ws`; `http://app.test:8000` vs `app.test:8000`; mixed case |
| `test_cross_origin_rejected` | 403 and close 4403 without the extension |
| `test_missing_origin_passes_and_duplicate_fails` | Both cases |
| `test_resolved_host_and_scheme_decide_behind_proxies` | With wildcard trust, the resolved `Host` passes despite a multi-hop `x-forwarded-host`, and `x-forwarded-host` never rescues a mismatched `Host` |
| `test_client_applies_trusted_proxy_headers_like_the_ingress` | Test client takes the forwarded host at the hop past trusted proxies; hop selection is positional; untrusted peers keep `Host` |
| `test_allowed_origins_override` | Listed origin passes; unlisted 403 |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_websocket_routes.py src/py/tests/unit/server/test_websocket_route_origin.py
uv run --no-sync ruff format --check src/py/vertebra/server/_websocket_routes.py src/py/tests/unit/server/test_websocket_route_origin.py
uv run --no-sync mypy src/py/vertebra/server/_websocket_routes.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_route_origin.py src/py/tests/unit/server/test_websocket_route_app.py src/py/tests/unit/testing/test_client_websocket_routes.py src/py/tests/unit/framework/test_native_middleware_and_logging.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and t07's tests still pass.

## Notes & Discoveries

- The origin check reads only the resolved `Host` and scope scheme (`a78a02daf`). The worker path relies on the ingress: `response.rs::dispatch_request` applies `CompiledProxyHeaders` (lines 180-183) before `handle_asgi_websocket_upgrade` (lines 527, 543), which sends the effective `secure` flag in the open frame (`asgi_ws.rs` line 449). Commit `c9d678125` added the policy.

[^proxy-config]: repo:src/py/vertebra/framework/middleware/_config.py::ProxyHeadersConfig
[^proxy-helpers]: repo:src/py/vertebra/framework/middleware/_builtin.py
[^rust-proxy]: repo:src/rs/vertebra-http/src/tls.rs::CompiledProxyHeaders
