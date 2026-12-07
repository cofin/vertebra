---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t08
title: ServerSideSessionConfig, Session Middleware, and SessionPlugin
state: completed
sources:
  - id: stores
    path: ../../../../../src/py/vertebra/framework/stores.py
  - id: csrf
    path: ../../../../../src/py/vertebra/framework/security/csrf.py
commit: c99477f8
---

# t08: ServerSideSessionConfig, Session Middleware, and SessionPlugin

## Scope

Implement server-side sessions for `#273` on top of native middleware (`#274`), `KeyValueStoreProtocol`, and `Response.append_header`[^stores][^csrf]:
- Add `src/py/vertebra/framework/sessions.py` with `Session` (dirty/cleared/rotated tracking, `.clear()`, `.rotate_id()`), `ServerSideSessionConfig` (non-empty `secret` required with no random fallback, `__Host-session` default when `secure=True`, `path == "/"`, `domain is None`, RFC 6265bis validation, `samesite="none"` requires `secure=True`, `max_age`, `renew_on_access`, `store` alias or `KeyValueStoreProtocol`), `ServerSideSessionMiddleware`, and `SessionPlugin(InitPlugin)`.
- Sign session IDs with HMAC-SHA256 (`hmac.digest` + `hmac.compare_digest`), serialize session data via `msgspec.json`, append `Set-Cookie` headers via `Response.append_header`, store `Session` in `request.state["session"]`, and register request-scoped DI for `Session` and `"session"`.
- Lazy-export `Session`, `ServerSideSessionConfig`, `ServerSideSessionMiddleware`, and `SessionPlugin` from `vertebra.framework`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/test_server_side_sessions.py -v`

[^stores]: `src/py/vertebra/framework/stores.py`
[^csrf]: `src/py/vertebra/framework/security/csrf.py`
