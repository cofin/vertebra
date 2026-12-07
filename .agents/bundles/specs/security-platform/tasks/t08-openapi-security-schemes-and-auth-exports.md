---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t08
title: OpenAPI securitySchemes Emission and Auth Package Lazy Exports
state: completed
commit: 86551e6d
sources:
  - id: openapi
    path: ../../../../../src/py/vertebra/framework/openapi.py
  - id: auth_init
    path: ../../../../../src/py/vertebra/framework/auth/__init__.py
---

# t08: OpenAPI securitySchemes Emission and Auth Package Lazy Exports

## Scope

Complete OpenAPI security scheme generation (`#266`) and lazy package exports[^openapi][^auth_init]:
- Extend `OpenAPISpecBuilder` in `src/py/vertebra/framework/openapi.py` to emit `components.securitySchemes` (`http`/`bearer`, `apiKey` in header, cookie session) and per-operation `security` arrays derived from configured `SecurityPlugin` mechanisms and compiled route policies (omitting `security` on `public()`/`exclude()` routes).
- Add lazy exports in `src/py/vertebra/framework/auth/__init__.py` for `accounts`, `local`, `mfa`, `api_keys`, and `oauth_accounts`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_openapi_security_schemes.py src/py/tests/unit/framework/test_openapi_params_and_generics.py -v`

[^openapi]: `src/py/vertebra/framework/openapi.py`
[^auth_init]: `src/py/vertebra/framework/auth/__init__.py`
