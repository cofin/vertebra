---
type: Task
id: refresh-token-rotation:t02
chapter_id: null
title: Cookieless CSRF exemption plan flag and CLI label
description: Add SecurityRuntimePlan.csrf_exempt_cookieless, compile it from route opt csrf_exempt_cookieless, skip CSRF for cookieless requests in the guard, and label it in vtb security routes.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/security/_policy.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/cli/security.py
  - src/py/tests/unit/framework/security/test_csrf.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
files:
  - src/py/vertebra/framework/security/_policy.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/cli/security.py
tests:
  - src/py/tests/unit/framework/security/test_csrf.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
estimated_loc: 130
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: runtime-plan
    resource: repo:src/py/vertebra/framework/security/_policy.py::SecurityRuntimePlan
    title: Compiled per-route CSRF plan gaining csrf_exempt_cookieless
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: receive_route, CSRF guard, and security-cookie detection
  - id: security-cli
    resource: repo:src/py/vertebra/cli/security.py::routes
    title: vtb security routes CSRF labels
tags: [feature, security, csrf, cli]
---

## Objective & Scope Boundary

Let a route require CSRF only when the request carries a security cookie.
Touch only `SecurityRuntimePlan`[^runtime-plan], `SecurityPlugin.receive_route` and `_make_csrf_guard`[^security-plugin], and `_csrf_label`[^security-cli].
No token-endpoint code here; `t03` sets the opt on its routes.

## Bounded Read Manifest

- `_policy.py`: `SecurityRuntimePlan`.
- `plugin.py`: `receive_route`, `_derive_csrf_plan`, `_make_csrf_guard`, `_can_exempt_header_csrf`, `_request_has_any_security_cookie`, `_security_cookie_names`, module helper `_parse_cookie_names`.
- `cli/security.py`: `_csrf_label`, `_SecurityRouteEntry`.
- `test_csrf.py`: existing app-building helpers and CSRF token fixtures.
- `test_security_platform_runtime.py`: `test_vtb_security_routes_cli_table_json_and_excluded_guards_warning`.

## Contracts & Edge Cases

- Add `csrf_exempt_cookieless: bool = False` to `SecurityRuntimePlan` after `csrf_exempt_header_credentials`.
- In `receive_route`, read `route.opt.get("csrf_exempt_cookieless")`. A non-bool value raises `ImproperConfigurationError` naming the route, matching the `csrf_required` check.
- Set the plan flag to `opt_value is True and csrf_required`; it never turns CSRF on by itself.
- In `enforce_csrf`, after the `csrf_required` and header-exempt checks, skip verification when `plan.csrf_exempt_cookieless` is set, the request has at most one `Cookie` header line, and `_request_has_any_security_cookie(_parse_cookie_names(lines))` is false.
- Bind the cookie helpers to locals when building the guard, like the existing `find_cookie` and `can_exempt` locals.
- `_csrf_label` returns `required (cookieless-exempt)` when `plan.csrf_required and plan.csrf_exempt_cookieless`, checked before the header-exempt label.
- Routes without the opt keep identical plans and guard behavior.

| Request to a cookieless-exempt `POST` route | Expected |
| --- | --- |
| No `Cookie` header, no CSRF header | Allowed |
| Unrelated cookie only (for example `theme=dark`) | Allowed |
| Access, refresh, CSRF, session, or binding cookie present without a valid CSRF pair | `403` |
| Security cookie present with a valid signed CSRF pair | Allowed |
| Two `Cookie` header lines | CSRF enforced |
| Route opt `csrf_exempt_cookieless="yes"` | `ImproperConfigurationError` at registration |

## Test Matrix

- `test_csrf.py`: parametrized `test_cookieless_exempt_route_skips_csrf_only_without_security_cookies` over the table rows, using `SecurityConfig(csrf=..., token_cookies=...)` and a `public()` route with opts `csrf_required=True` and `csrf_exempt_cookieless=True`.
- `test_csrf.py`: `test_cookieless_exempt_opt_rejects_non_bool`.
- `test_security_platform_runtime.py`: extend the `vtb security routes` test with one cookieless-exempt route and assert the label in both table and JSON output.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security/_policy.py src/py/vertebra/framework/security/plugin.py src/py/vertebra/cli/security.py src/py/tests/unit/framework/security/test_csrf.py src/py/tests/unit/framework/security/test_security_platform_runtime.py
uv run --no-sync mypy src/py/vertebra/framework/security/_policy.py src/py/vertebra/framework/security/plugin.py src/py/vertebra/cli/security.py
GOOGLE_API_USE_CLIENT_CERTIFICATE=false uv run --no-sync pytest src/py/tests/unit/framework/security/test_csrf.py src/py/tests/unit/framework/security/test_security_platform_runtime.py src/py/tests/unit/framework/security/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- Cookieless requests to opted-in routes pass without CSRF tokens; any security cookie restores enforcement.
- `vtb security routes` shows `required (cookieless-exempt)` for opted-in routes in text and JSON.
- Plans for routes without the opt are unchanged, and existing CSRF tests pass.

[^runtime-plan]: repo:src/py/vertebra/framework/security/_policy.py::SecurityRuntimePlan
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^security-cli]: repo:src/py/vertebra/cli/security.py::routes
