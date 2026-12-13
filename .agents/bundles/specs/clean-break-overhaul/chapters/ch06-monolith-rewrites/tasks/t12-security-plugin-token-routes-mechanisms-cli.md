---
type: Task
id: "ch06:t12"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/security/_plugin/{token_routes,mechanisms,cli}.py"
description: "Create token_routes, mechanisms, and cli submodules under framework/security/_plugin/, keeping token_routes lazily loaded to preserve SecurityPlugin import isolation."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t09"
read_set:
  - "src/py/vertebra/framework/security/plugin.py:746-816"
  - "src/py/vertebra/framework/security/plugin.py:1409-2165"
  - "src/py/vertebra/framework/security/plugin.py:2170-2306"
  - "src/py/vertebra/framework/security/_token_endpoints.py:1-120"
files:
  - src/py/vertebra/framework/security/_plugin/token_routes.py
  - src/py/vertebra/framework/security/_plugin/mechanisms.py
  - src/py/vertebra/framework/security/_plugin/cli.py
tests:
  - src/py/tests/unit/framework/security/test_token_endpoints.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: security-plugin
    resource: "repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin"
    title: "Security plugin monolith"
tags:
  - refactoring
  - python
  - security
  - modularity
---

# Task ch06:t12 — Extract framework/security/_plugin/{token_routes,mechanisms,cli}.py

## Objective & Scope Boundary

Create `token_routes.py`, `mechanisms.py`, and `cli.py` under `src/py/vertebra/framework/security/_plugin/` from `plugin.py` and `_token_endpoints.py`[^security-plugin]. Keep `token_routes.py` completely isolated from eager imports so `SecurityPlugin` never imports `refresh_tokens`, `_refresh_stores`, or `stores` unless `token_pairs` is configured. Do not delete `plugin.py` or `_token_endpoints.py` until `ch06:t13`.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/plugin.py:746-816` — `on_cli_init`, `_validate_token_pairs`, `_validate_token_route_cookies`.
- `src/py/vertebra/framework/security/plugin.py:1409-2165` — mechanism evaluation, Bearer/Cookie-JWT/IAP verification, security-epoch enforcement, alternative selection, identity/authorization resolvers, and `collect_guard_security_keys`.
- `src/py/vertebra/framework/security/plugin.py:2170-2306` — private normalization, coercion, cookie, and policy fingerprint helpers.
- `src/py/vertebra/framework/security/_token_endpoints.py:1-120` — `register_token_endpoints` and refresh/logout endpoint wiring.

## Contracts & Edge Cases

- `src/py/vertebra/framework/security/_plugin/token_routes.py`:
  - Fold `framework/security/_token_endpoints.py` plus `_TOKEN_REFRESH_ROUTE_NAME`, `_TOKEN_LOGOUT_ROUTE_NAME`, `validate_token_pairs`, and `validate_token_route_cookies` here.
  - This module is the sole `_plugin` submodule permitted to import from `vertebra.framework.security.refresh_tokens` at runtime; `core.py` loads it strictly via `ensure_module("vertebra.framework.security._plugin.token_routes")`.
- `src/py/vertebra/framework/security/_plugin/mechanisms.py`:
  - Own typed helpers operating on `plugin: SecurityPlugin` (imported under `if TYPE_CHECKING:`): `evaluate_mechanisms_sync`, `evaluate_mechanisms_async`, `run_mechanism_sync`, `run_mechanism_async`, `authenticate_bearer_sync`, `authenticate_bearer_async`, `authenticate_cookie_jwt_sync`, `authenticate_cookie_jwt_async`, `verify_security_epoch_async`, `enforce_security_epoch_async`, `authenticate_iap_by_name`, `select_alternative`, `challenge_headers`, `synthetic_evidence`, `apply_identity_resolver_sync`, `apply_identity_resolver_async`, `apply_authorization_resolver_sync`, `apply_authorization_resolver_async`, `read_request_context`, `resolve_principal_sync`, `resolve_principal_async`, `resolve_iap_principal`, `resolve_hmac_principal`, plus `_is_async_callable`, `_principal_from_iap_identity`, `_ordered_participant_names`, `_normalize_mechanism_result`, `_resolver_takes_request`, `_provider_takes_request`, `_coerce_resolved_identity`, and `_coerce_authorization_snapshot`.
- `src/py/vertebra/framework/security/_plugin/cli.py`:
  - Own `register_security_plugin_cli(cli: click.Group) -> None` (via `ensure_module("vertebra.cli.security")`) and `collect_guard_security_keys`.
- Zero inline `#` comments, grouped top-level imports, sorted `__all__` tuples.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Lazy import boundary | Import `mechanisms.py` and `cli.py` in a fresh Python process | `refresh_tokens`, `_refresh_stores`, `stores`, and `token_routes` are not in `sys.modules` |
| Static lint and formatting | Run `ruff check` and `ruff format --check` on the three new files | Zero errors |
| Token endpoints baseline | Run `test_token_endpoints.py` | Existing suite passes before switchover |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security/_plugin/token_routes.py src/py/vertebra/framework/security/_plugin/mechanisms.py src/py/vertebra/framework/security/_plugin/cli.py
uv run --no-sync ruff format --check src/py/vertebra/framework/security/_plugin/token_routes.py src/py/vertebra/framework/security/_plugin/mechanisms.py src/py/vertebra/framework/security/_plugin/cli.py
uv run --no-sync pytest src/py/tests/unit/framework/security/test_token_endpoints.py -q --tb=short
```

## Acceptance Criteria

- `token_routes.py`, `mechanisms.py`, and `cli.py` exist under `src/py/vertebra/framework/security/_plugin/` with zero inline `#` comments.
- Importing `mechanisms.py` or `cli.py` never pulls in `refresh_tokens`, `_refresh_stores`, or `token_routes.py`.
