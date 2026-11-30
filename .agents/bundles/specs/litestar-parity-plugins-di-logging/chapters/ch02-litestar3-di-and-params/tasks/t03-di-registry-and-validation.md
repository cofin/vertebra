---
type: Task
id: "ch02-litestar3-di-and-params:t03"
chapter_id: ch02-litestar3-di-and-params
title: "Frozen DIRegistry graph compilation and startup validation"
description: "Implement DIRegistry with layer merging, DIPlugin inspection, provider request-param tracking, graphlib topological freeze, cycle/missing/captive/variadic validation, and check_divergence."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-litestar3-di-and-params:t01"
  - "ch02-litestar3-di-and-params:t02"
read_set:
  - "src/py/vertebra/framework/di/_core.py:1-240"
  - "src/py/vertebra/framework/params.py:1-245"
  - "src/py/vertebra/framework/_plugins.py::DIPlugin"
files:
  - src/py/vertebra/framework/di/_registry.py
tests:
  - src/py/tests/unit/framework/test_di_registry.py
estimated_loc: 260
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:00:00Z"
updated_at: "2026-11-30T17:00:00Z"
sources:
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 PR #5227 DIRegistry validation and check_divergence"
tags:
  - di
  - registry
  - validation
commit: 713518f2
---

# Frozen DIRegistry graph compilation and startup validation

## Objective & Scope Boundary

Implement `src/py/vertebra/framework/di/_registry.py` containing `ProviderPlan`, `DIRegistry`, and `coerce_dependencies`. `DIRegistry` merges mapping or sequence provider declarations across layers, inspects providers with `DIPlugin` hooks, tracks provider request-parameter markers, validates scopes and pure-sync subgraphs, and freezes with `graphlib.TopologicalSorter`. Startup validation rejects cycles, missing non-default dependencies, captive dependencies (including request parameters on `app`-scoped providers), variadic parameters, and outer-scope divergence.

Out of scope: runtime `DIContext` execution (`t04`) and package re-exports in `di/__init__.py` (`t04`).

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_core.py:1-240` — `Provider`, `Dependency`, `DependencyBinding`, exceptions, and `inspect_callable_bindings`.
- `src/py/vertebra/framework/params.py:1-245` — `ParamDeclaration` and `extract_param_declaration`.
- `src/py/vertebra/framework/_plugins.py::DIPlugin` — `has_typed_init` and `get_typed_init` protocol.

## Symbol & Signature Contracts

In `src/py/vertebra/framework/di/_registry.py`:

```python
class ProviderPlan(msgspec.Struct, frozen=True, gc=False):
    key: DependencyKey
    provider: Provider
    scope_index: int
    bindings: tuple[DependencyBinding, ...]
    dep_params: tuple[tuple[str, DependencyKey], ...]
    seed_params: tuple[tuple[str, DependencyKey], ...]
    request_params: tuple[ParamDeclaration, ...]
    default_params: tuple[tuple[str, Any], ...]
    is_subgraph_async: bool
    is_subgraph_generator: bool
    requires_thread: bool

class DIRegistry:
    def __init__(
        self,
        dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None = None,
        *,
        scopes: Sequence[str] = DEFAULT_SCOPES,
        di_plugins: Sequence[Any] = (),
        parent: DIRegistry | None = None,
    ) -> None: ...

    @property
    def scopes(self) -> tuple[str, ...]: ...
    @property
    def is_frozen(self) -> bool: ...
    @property
    def providers(self) -> MappingProxyType[DependencyKey, Provider]: ...
    @property
    def plans(self) -> MappingProxyType[DependencyKey, ProviderPlan]: ...
    @property
    def topological_order(self) -> tuple[DependencyKey, ...]: ...
    @property
    def di_plugins(self) -> tuple[Any, ...]: ...

    def register(
        self,
        key_or_provider: DependencyKey | Provider,
        provider: Provider | Callable[..., Any] | None = None,
        *,
        scope: str | None = None,
    ) -> Provider: ...
    def register_seed(self, key: DependencyKey, *, scope: str = "request") -> Provider: ...
    def register_many(
        self,
        dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider],
    ) -> None: ...
    def merge(
        self,
        overrides: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None = None,
        *,
        di_plugins: Sequence[Any] = (),
    ) -> DIRegistry: ...
    def freeze(self) -> DIRegistry: ...
    def get_plan(self, key: DependencyKey) -> ProviderPlan: ...
    def validate_scope(
        self,
        scope: str,
        *,
        parent_scope: str | None = None,
        seed_keys: Collection[DependencyKey] = (),
    ) -> int: ...
    def is_pure_sync_no_gen(self, keys: Sequence[DependencyKey]) -> bool: ...
    def resolve_callable_bindings(
        self,
        fn: Callable[..., Any],
    ) -> tuple[DependencyBinding, ...]: ...
    def collect_request_param_declarations(
        self,
        keys: Iterable[DependencyKey],
    ) -> tuple[ParamDeclaration, ...]: ...
    def check_divergence(
        self,
        other: DIRegistry,
        *,
        shared_scopes: Sequence[str] | None = None,
    ) -> None: ...

def coerce_dependencies(
    dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None,
) -> dict[DependencyKey, Provider]: ...
```

## Edge Cases & Error Semantics

- **Immutability after freeze**: Calling `register`, `register_seed`, or `register_many` after `freeze()` raises `DIRegistrationError`. Calling `freeze()` repeatedly returns `self`.
- **Scope validation**: Registering a provider whose `scope` is absent from `self._scopes` raises `DIRegistrationError`. Empty or duplicate entries in `scopes` raise `DIRegistrationError`.
- **Variadic rejection**: Any provider whose inspected signature includes `*args` or `**kwargs` (`binding.is_variadic is True`) raises `DIRegistrationError` on `freeze()`.
- **No implicit name DI**: Only parameters carrying an explicit `Dependency` marker resolve to user providers. Bare type annotations match only registered `is_seed=True` framework seeds (such as `Request`, `Vertebra`, `State`).
- **Provider request-parameter markers and captive check**: For a provider parameter with no `Dependency` marker and no matching seed, call `extract_param_declaration(..., require_explicit_marker=True)`. If a `ParamDeclaration` is found and `provider.scope` precedes `"request"` in `self._scopes` (such as `"app"`), raise `CaptiveDependencyError`. Otherwise store it in `plan.request_params`. Any remaining unmarked parameter without a default raises `MissingProviderError`.
- **Missing provider with default**: If a parameter with an explicit `Dependency` marker targets a missing key and `binding.has_default` is `True`, record it in `default_params`. Otherwise raise `MissingProviderError`.
- **Captive dependency check**: Let `scope_index = scopes.index(provider.scope)` where `0` is outermost (`"app"`) and `len(scopes) - 1` is innermost (`"handler"`). If `provider_scope_index < dependency_scope_index`, raise `CaptiveDependencyError`.
- **Cycle detection**: `graphlib.TopologicalSorter` detects cycles and raises `CircularDependencyError(cycle=...)`.
- **Shared-scope `check_divergence`**: Compares all providers whose scope appears in `shared_scopes` (defaulting to `self.scopes[:-1]`). If two frozen registries share a provider in a shared scope whose transitive dependency provider identities differ, raise `DIDivergenceError`. Callers sharing only `"app"` scope across routes (such as `Vertebra.add_route`) pass `shared_scopes=("app",)` so sibling routes can override `"request"`-scoped providers without false divergence errors.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Mapping & sequence registration | `DIRegistry({"a": fn_a})` and `DIRegistry([Provider(fn_b, scope="request")])` | Coerces and freezes into topological order with `ProviderPlan` |
| Cycle rejection | Provider `a` depends on `NamedDependency["b"]`, `b` depends on `NamedDependency["a"]` | `freeze()` raises `CircularDependencyError` naming both keys |
| Missing provider rejection | Provider depends on `NamedDependency["missing"]` with and without default | Raises `MissingProviderError` without default; stores default when present |
| Captive dependency & request-param rejection | `"app"` provider depends on `"request"` provider, or `"app"` provider declares `FromHeader[str]` | Raises `CaptiveDependencyError` naming outer and inner scopes |
| Provider request-param collection | `"request"` provider declares `x_tenant: FromHeader[str]` | Stored in `plan.request_params` and returned by `collect_request_param_declarations` |
| Variadic & implicit-name rejection | `def bad(*args: int)` and `def svc(db: str)` when `"db"` is registered | Raises `DIRegistrationError` for variadic and `MissingProviderError` for implicit name |
| Framework seed resolution | `DIRegistry` with `Provider.seed(FakeRequest, scope="request")` and `def auth(req: FakeRequest)` | Resolves `req` in `seed_params` without a `Dependency` marker |
| `check_divergence` across `"app"` vs `"request"` | Sibling route registries overriding a `"request"` provider vs overriding an `"app"` dependency | `shared_scopes=("app",)` allows `"request"` overrides and rejects `"app"` divergence; default `shared_scopes` rejects `"request"` divergence when sharing a `"request"` context |
| `DIPlugin` integration | `msgspec.Struct` provider with `MsgspecDIPlugin`-shaped plugin | `freeze()` inspects struct fields and builds `ProviderPlan` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_di_registry.py -q` fails before creating `_registry.py`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_di_registry.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/di/_registry.py src/py/tests/unit/framework/test_di_registry.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R2` (`REQ-05`): `DIRegistry` validates cycles, missing providers, captive dependencies, provider request-param scope safety, variadic params, implicit names, seeds, `DIPlugin`, and `check_divergence`.
- [x] All tests in `src/py/tests/unit/framework/test_di_registry.py` pass with zero Ruff warnings.

## Notes & Discoveries

- Implemented `ProviderPlan`, `DIRegistry`, and `coerce_dependencies` in `src/py/vertebra/framework/di/_registry.py` with 28 unit tests in `src/py/tests/unit/framework/test_di_registry.py`.
- Verified with `UV_CACHE_DIR=/tmp/uv-cache uv run --no-sync pytest src/py/tests/unit/framework/test_di_registry.py -q`, `ruff check`, `ruff format --check`, `mypy`, and `pyright` (all exit `0`). Full `make lint` is deferred to the end-of-chapter gate while downstream DI migration tasks (`t04`–`t11`) are still pending.
