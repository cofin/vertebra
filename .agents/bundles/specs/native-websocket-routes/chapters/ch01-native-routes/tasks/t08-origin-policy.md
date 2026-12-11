---
type: Task
id: "native-websocket-routes:ch01:t08"
chapter_id: ch01-native-routes
title: Origin policy
description: Enforce the native WebSocket origin policy before the invoker, comparing host and port after default-port normalization and honouring x-forwarded-proto and x-forwarded-host only from trusted proxies.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t07"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/server/_native_websocket.py
  - src/py/vertebra/framework/middleware/_config.py
  - src/py/vertebra/framework/middleware/_builtin.py
files:
  - src/py/vertebra/server/_native_websocket.py
  - src/py/tests/unit/server/test_native_websocket_origin.py
tests:
  - src/py/tests/unit/server/test_native_websocket_origin.py
estimated_loc: 175
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: c9d678125
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "origin and app suites 29 passed; ruff, mypy clean"
sources:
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

- `_native_websocket.py`: `_admit` and `_deny` (t07).
- `middleware/_config.py`: `ProxyHeadersConfig` [^proxy-config].
- `middleware/_builtin.py`: trusted-network parsing and matching helpers [^proxy-helpers].

## Contracts & Edge Cases

- `_origin_allowed(scope, headers, options, proxy_config) -> bool`, a pure function.
- `allowed_origins` set: a present `Origin` must equal one entry byte for byte.
- Neither option set: compare the normalized origin `host[:port]` with the normalized `Host` header, case-insensitively. Never compare schemes.
- Effective request scheme: `scope["scheme"]` mapped `ws`->`http`, `wss`->`https`.
- Effective request host: the `Host` header.
- When the app has `proxy_headers_config` and the peer IP is in its trusted networks, the last `x-forwarded-proto` value replaces the scheme and the last valid `x-forwarded-host` value replaces the host. Reuse the host validation the proxy middleware applies to `x-forwarded-host`.
- Untrusted peers' forwarded headers are ignored.
- Parse trusted networks once per router build, not per request.
- A missing `Origin` passes; two or more `Origin` headers fail; an unparsable `Origin` fails.
- Failure calls `_deny(403, close_code=4403)`.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_same_origin_default_ports` | Parametrized: `https://app.test` vs `Host: app.test` behind `ws`; `http://app.test:8000` vs `app.test:8000`; mixed case |
| `test_cross_origin_rejected` | 403 and close 4403 without the extension |
| `test_missing_origin_passes_and_duplicate_fails` | Both cases |
| `test_trusted_forwarded_proto_normalizes_443` | `Host: app.test:443` passes only from a trusted peer |
| `test_trusted_forwarded_host_replaces_host` | `x-forwarded-host: app.test` with `Host: internal:8000` passes from a trusted peer and fails from an untrusted one |
| `test_allowed_origins_override` | Listed origin passes; unlisted 403 |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_native_websocket.py src/py/tests/unit/server/test_native_websocket_origin.py
uv run --no-sync ruff format --check src/py/vertebra/server/_native_websocket.py src/py/tests/unit/server/test_native_websocket_origin.py
uv run --no-sync mypy src/py/vertebra/server/_native_websocket.py
uv run --no-sync pytest src/py/tests/unit/server/test_native_websocket_origin.py src/py/tests/unit/server/test_native_websocket_app.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and t07's tests still pass.

[^proxy-config]: repo:src/py/vertebra/framework/middleware/_config.py::ProxyHeadersConfig
[^proxy-helpers]: repo:src/py/vertebra/framework/middleware/_builtin.py
