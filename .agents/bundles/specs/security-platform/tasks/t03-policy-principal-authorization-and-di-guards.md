---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t03
title: Layered Auth Policies, Generic Principal, AuthorizationSnapshot, Controllers, and DI-in-Guards
state: completed
commit: 5db86583
sources:
  - id: guards
    path: ../../../../../src/py/vertebra/server/_guards.py
  - id: principal
    path: ../../../../../src/py/vertebra/framework/security/_principal.py
  - id: router
    path: ../../../../../src/py/vertebra/framework/_router.py
---

# t03: Layered Auth Policies, Generic Principal, AuthorizationSnapshot, Controllers, and DI-in-Guards

## Scope

Implement Stage 5A policy/authorization primitives and first-class DI-in-Guards (`#260`, `#262`, `#263`, `#269`)[^guards][^principal][^router]:
- Add `src/py/vertebra/framework/security/_policy.py` (`AuthenticationPolicy`, `public(issue_csrf_cookie=False)`, `exclude()`, `required()`, `optional()`, `mechanism()`, `any_of`/`all_of`/`at_least`, `AuthenticationMechanism` with mutually exclusive `session_capable`/`header_credential`, `SecurityRuntimePlan`, outcome structs preserving `NoCredentials` exception compatibility).
- Extend `src/py/vertebra/framework/security/_principal.py` with generic `Principal[UserT]` (`user`, `display_name`, `id`, `is_authenticated`, `has_user`, `anonymous()`, `require_user()`), `ResourcePermission`, `AuthenticationEvidence`, `AuthorizationSnapshot`, `CredentialRestrictions`, `resolve_authorization`, `AssuranceTrait`, `AssuranceRequirement`, `AuthorizationDecision`, `AuthorizationPredicate`, `requires_authenticated`/`requires_role`/`requires_scope`/`requires_capability`/`requires_tenant`/`requires_tenant_role`/`requires_resource_permission`/`requires_assurance`/`requires_any_of`/`requires_all_of`/`requires_one_of`/`requires_at_least`, and updated `SecurityContext`.
- Add `src/py/vertebra/framework/security/controllers.py` (`SecureController`, `PublicController`).
- Wire `auth: AuthenticationPolicy | None = None` onto `Route`, `Router`, `Controller`, route decorators, and `Vertebra`; seed `Route` and `AuthorizationSnapshot` into request `DIContext`; unwrap generic `Principal[UserT]` in `_guards.py` and `_args.py`; preserve app-only guard DI zero-request-`DIContext` fast path; dispatch `AuthorizationPredicate` with `(sec_ctx, request, route)` raising 401 when `authentication_required` else 403.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -v`

[^guards]: `src/py/vertebra/server/_guards.py`
[^principal]: `src/py/vertebra/framework/security/_principal.py`
[^router]: `src/py/vertebra/framework/_router.py`
