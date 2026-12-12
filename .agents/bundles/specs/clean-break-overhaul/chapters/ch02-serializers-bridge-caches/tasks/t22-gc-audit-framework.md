---
type: Task
id: "ch02:t22"
chapter_id: ch02-serializers-bridge-caches
title: "Audit explicit gc=False structs & is_struct checks across vertebra.framework"
description: "Remove gc=False from all 48 cyclic-capable class definitions (including _LocalAccountStateBase, TYPE_CHECKING and runtime LocalAccountState, and parameter/auth/realtime/session structs) and RequestParamsStruct defstruct across vertebra.framework while preserving verified acyclic structs such as CredentialRestrictions, and adopt is_struct/is_struct_type."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/framework/_app.py:1952-1968"
  - "src/py/vertebra/framework/_plugins.py:52-75"
  - "src/py/vertebra/framework/_plugins.py:390-405"
  - "src/py/vertebra/framework/_router.py:100-130"
  - "src/py/vertebra/framework/auth/accounts.py:218-238"
  - "src/py/vertebra/framework/auth/accounts.py:335-380"
  - "src/py/vertebra/framework/auth/api_keys.py:465-485"
  - "src/py/vertebra/framework/auth/local.py:790-810"
  - "src/py/vertebra/framework/auth/oauth.py:116-140"
  - "src/py/vertebra/framework/auth/oauth.py:512-528"
  - "src/py/vertebra/framework/di/_context.py:1018-1035"
  - "src/py/vertebra/framework/di/_core.py:232-246"
  - "src/py/vertebra/framework/di/_core.py:288-350"
  - "src/py/vertebra/framework/di/_core.py:438-490"
  - "src/py/vertebra/framework/di/_core.py:750-770"
  - "src/py/vertebra/framework/di/_registry.py:45-85"
  - "src/py/vertebra/framework/email/base.py:58-100"
  - "src/py/vertebra/framework/email/providers.py:38-55"
  - "src/py/vertebra/framework/fragments.py:388-398"
  - "src/py/vertebra/framework/htmx.py:104-125"
  - "src/py/vertebra/framework/inertia/__init__.py:272-282"
  - "src/py/vertebra/framework/live.py:98-115"
  - "src/py/vertebra/framework/params/_declaration.py:40-62"
  - "src/py/vertebra/framework/params/_declaration.py:385-396"
  - "src/py/vertebra/framework/params/_markers.py:70-90"
  - "src/py/vertebra/framework/params/_markers.py:144-262"
  - "src/py/vertebra/framework/params/_request.py:430-446"
  - "src/py/vertebra/framework/problem_details.py:76-98"
  - "src/py/vertebra/framework/procedures.py:66-92"
  - "src/py/vertebra/framework/procedures.py:174-184"
  - "src/py/vertebra/framework/procedures.py:905-938"
  - "src/py/vertebra/framework/realtime_auth.py:128-156"
  - "src/py/vertebra/framework/realtime_auth.py:245-260"
  - "src/py/vertebra/framework/realtime_auth.py:912-928"
  - "src/py/vertebra/framework/security/_config.py:106-128"
  - "src/py/vertebra/framework/security/_policy.py:168-196"
  - "src/py/vertebra/framework/security/websocket.py:123-152"
  - "src/py/vertebra/framework/sessions.py:137-158"
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/_plugins.py
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/auth/accounts.py
  - src/py/vertebra/framework/auth/api_keys.py
  - src/py/vertebra/framework/auth/local.py
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/di/_core.py
  - src/py/vertebra/framework/di/_registry.py
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/framework/email/providers.py
  - src/py/vertebra/framework/fragments.py
  - src/py/vertebra/framework/htmx.py
  - src/py/vertebra/framework/inertia/__init__.py
  - src/py/vertebra/framework/live.py
  - src/py/vertebra/framework/params/_declaration.py
  - src/py/vertebra/framework/params/_markers.py
  - src/py/vertebra/framework/params/_request.py
  - src/py/vertebra/framework/problem_details.py
  - src/py/vertebra/framework/procedures.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/_policy.py
  - src/py/vertebra/framework/security/websocket.py
  - src/py/vertebra/framework/sessions.py
tests:
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/framework/test_params.py
estimated_loc: 95
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: framework-di
    resource: "repo:src/py/vertebra/framework/di/_core.py::Provider"
    title: "DI provider and injection binding structs"
  - id: framework-params
    resource: "repo:src/py/vertebra/framework/params/_request.py::compile_request_params"
    title: "Dynamic request parameter validation struct builder"
tags:
  - gc-safety
  - msgspec
  - framework
  - di
completed_at: 2026-12-12T21:01:18Z
blocked_reason: null
---

## Objective & Scope Boundary

Remove explicit `gc=False` from all 48 audited cyclic-capable `msgspec.Struct` class definitions and the dynamic `msgspec.defstruct('RequestParamsStruct', ..., gc=False)` call across `src/py/vertebra/framework/` (`#344`). This includes `_LocalAccountStateBase` (matching `_PrincipalBase` by omitting `gc=False` so subclasses do not inherit `gc=False`), both `if TYPE_CHECKING:` and runtime `LocalAccountState` definitions, DI key structs, parameter subclasses, and auth/realtime/websocket/session structs. Keep `gc=False` on verified acyclic structs such as `src/py/vertebra/framework/security/_principal.py::CredentialRestrictions`, `ResourcePermission`, `AuthenticationEvidence`, and `AssuranceRequirement`, and adopt `msgspec.inspect.is_struct` / `is_struct_type` across framework callers (`#345`)[^framework-di][^framework-params].

Out of scope: `framework/openapi.py` (`ch02:t14`), `framework/queues/*` (`ch02:t06`, `ch02:t15`), and `framework/vite.py` (`ch02:t20`).

## Bounded Read Manifest

Read only the targeted class headers, `defstruct` call, and `isinstance`/`issubclass` lines listed in `read_set`.

## Contracts & Edge Cases

1. **Remove `gc=False` from all 48 audited cyclic-capable class definitions and `defstruct` (`#344`)**:
   - `src/py/vertebra/framework/_app.py:1956` (`_RouteLayers`), `src/py/vertebra/framework/_plugins.py:56` (`FieldDefinition`), `src/py/vertebra/framework/_router.py:104` (`Route`).
   - `src/py/vertebra/framework/auth/accounts.py:222` (`PasswordPolicy`), `src/py/vertebra/framework/auth/accounts.py:337` (`_LocalAccountStateBase`, matching `src/py/vertebra/framework/security/_principal.py:286` where `_PrincipalBase` omits `gc=False` so `LocalAccountState` does not inherit `gc=False`), `src/py/vertebra/framework/auth/accounts.py:360` (`if TYPE_CHECKING: class LocalAccountState`), `src/py/vertebra/framework/auth/accounts.py:367` (runtime `LocalAccountState`), `src/py/vertebra/framework/auth/api_keys.py:468` (`APIKeyConfig`), `src/py/vertebra/framework/auth/local.py:793` (`LocalAuthConfig`), `src/py/vertebra/framework/auth/oauth.py:119` (`OAuthProvider`) and `src/py/vertebra/framework/auth/oauth.py:516` (`OAuthCompletion`).
   - `src/py/vertebra/framework/di/_context.py:1021` (`_TeardownEntry`), `src/py/vertebra/framework/di/_core.py:234` (`Dependency`), `src/py/vertebra/framework/di/_core.py:292` (`InjectionParameter`), `src/py/vertebra/framework/di/_core.py:313` (`RequestParameter`), `src/py/vertebra/framework/di/_core.py:332` (`InjectionTarget`), `src/py/vertebra/framework/di/_core.py:440` (`DependencyBinding`), `src/py/vertebra/framework/di/_core.py:473` (`Provider`), `src/py/vertebra/framework/di/_registry.py:47` (`ValueGraphDivergence`), `src/py/vertebra/framework/di/_registry.py:64` (`ProviderPlan`).
   - `src/py/vertebra/framework/email/base.py:61` (`EmailMessage`), `src/py/vertebra/framework/email/base.py:79` (`EmailReceipt`), `src/py/vertebra/framework/email/base.py:88` (`WebhookEvent`), `src/py/vertebra/framework/email/providers.py:42` (`HttpResponseData`), `src/py/vertebra/framework/htmx.py:107` (`HTMXResponse`), `src/py/vertebra/framework/live.py:101` (`StateDeltaFrame`).
   - `src/py/vertebra/framework/params/_declaration.py:44` (`ParamDeclaration`), `src/py/vertebra/framework/params/_markers.py:73` (`KwargDefinition`), `src/py/vertebra/framework/params/_markers.py:147` (`ParameterKwarg`), `src/py/vertebra/framework/params/_markers.py:188` (`QueryParameter`), `src/py/vertebra/framework/params/_markers.py:204` (`HeaderParameter`), `src/py/vertebra/framework/params/_markers.py:220` (`CookieParameter`), `src/py/vertebra/framework/params/_markers.py:236` (`PathParameter`), `src/py/vertebra/framework/params/_markers.py:252` (`BodyKwarg`), `src/py/vertebra/framework/params/_request.py:438` (`msgspec.defstruct('RequestParamsStruct', struct_fields, kw_only=True)` without `gc=False`).
   - `src/py/vertebra/framework/problem_details.py:79` (`ProblemDetailsConfig`), `src/py/vertebra/framework/procedures.py:70` (`Procedure`), `src/py/vertebra/framework/procedures.py:908` (`_ProcGuardArg`), `src/py/vertebra/framework/procedures.py:925` (`_ProcGuardPlan`).
   - `src/py/vertebra/framework/realtime_auth.py:130` (`RealtimeSession`), `src/py/vertebra/framework/realtime_auth.py:142` (`RealtimeTicket`), `src/py/vertebra/framework/realtime_auth.py:247` (`RoomSocket`), `src/py/vertebra/framework/realtime_auth.py:916` (`_UpgradeHeaders`), `src/py/vertebra/framework/security/_config.py:110` (`RateLimitConfig`), `src/py/vertebra/framework/security/_policy.py:172` (`PresentedCredential`), `src/py/vertebra/framework/security/_policy.py:184` (`Authenticated`), `src/py/vertebra/framework/security/websocket.py:125` (`IssuedWebSocketConnectToken`), `src/py/vertebra/framework/security/websocket.py:142` (`WebSocketHandshakeResult`), `src/py/vertebra/framework/sessions.py:139` (`ServerSideSessionConfig`).
2. **Preserve verified acyclic security structs**: Do NOT touch `src/py/vertebra/framework/security/_principal.py` (`ResourcePermission`, `AuthenticationEvidence`, `CredentialRestrictions`, `AssuranceRequirement`) so `test_principal.py` continues observing `gc.is_tracked(...) is False`.
3. **Adopt `is_struct` / `is_struct_type` (`#345`)**:
   - `src/py/vertebra/framework/_plugins.py:395`, `src/py/vertebra/framework/di/_core.py:755`, `src/py/vertebra/framework/di/_core.py:764`, `src/py/vertebra/framework/params/_declaration.py:389`, `src/py/vertebra/framework/procedures.py:178`: replace `issubclass(..., msgspec.Struct)` with `is_struct_type(...)` (retaining `and type_ is not msgspec.Struct` where base `Struct` is excluded).
   - `src/py/vertebra/framework/fragments.py:392`, `src/py/vertebra/framework/inertia/__init__.py:276`: replace `isinstance(..., msgspec.Struct)` with `is_struct(...)`.

## Test Matrix

- `test_di_provider.py` and `test_params.py`:
  - `Provider`, `Dependency`, `DependencyBinding`, `Route`, `ParamDeclaration`, `QueryParameter`, `BodyKwarg`, `_LocalAccountStateBase`, `LocalAccountState`, `RealtimeSession`, `ServerSideSessionConfig`, and dynamic `RequestParamsStruct` report `__struct_config__.gc is True`.
  - Verify `test_principal.py` still passes unchanged (`ResourcePermission`, `CredentialRestrictions`, etc. remain `gc=False`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_plugins.py src/py/vertebra/framework/auth/accounts.py src/py/vertebra/framework/auth/api_keys.py src/py/vertebra/framework/auth/local.py src/py/vertebra/framework/auth/oauth.py src/py/vertebra/framework/di/_core.py src/py/vertebra/framework/di/_registry.py src/py/vertebra/framework/params/_declaration.py src/py/vertebra/framework/params/_markers.py src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/procedures.py src/py/vertebra/framework/realtime_auth.py src/py/vertebra/framework/security/websocket.py src/py/vertebra/framework/sessions.py
uv run --no-sync mypy src/py/vertebra/framework/_plugins.py src/py/vertebra/framework/auth/accounts.py src/py/vertebra/framework/di/_core.py src/py/vertebra/framework/params/_markers.py src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/realtime_auth.py src/py/vertebra/framework/security/websocket.py src/py/vertebra/framework/sessions.py
uv run --no-sync pytest src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/security/test_principal.py -q --tb=short
```

## Acceptance Criteria

- All 48 cyclic-capable class definitions (including `_LocalAccountStateBase` and both `if TYPE_CHECKING:` and runtime `LocalAccountState`) and `RequestParamsStruct` `defstruct` in `vertebra.framework` run with `gc=True`.
- Verified acyclic security structs in `src/py/vertebra/framework/security/_principal.py` stay `gc=False` and `test_principal.py` passes.
- Targeted `is_struct`/`is_struct_type` replacements pass ruff, mypy, and pytest with exit `0`.
