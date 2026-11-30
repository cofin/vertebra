---
type: Task
id: "ch02-litestar3-di-and-params:t01"
chapter_id: ch02-litestar3-di-and-params
title: "DI v3 core exceptions, markers, Provider, @provide, and DIPlugin inspection"
description: "Convert vertebra.framework.di into a package and implement DI exceptions, explicit Dependency markers, Provider, @provide, Provider.seed, and DIPlugin-aware parameter inspection."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/di.py:1-133"
  - "src/py/vertebra/framework/di.py:671-818"
  - "src/py/vertebra/typing.py::VertebraError"
  - "src/py/vertebra/framework/_plugins.py::DIPlugin"
files:
  - src/py/vertebra/framework/di/_core.py
  - src/py/vertebra/framework/di/__init__.py
  - src/py/vertebra/framework/di.py
tests:
  - src/py/tests/unit/framework/test_di_provider.py
estimated_loc: 240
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
  - id: vtb-di
    resource: src/py/vertebra/framework/di.py::Provide
    title: "Legacy Provide descriptor and callable binding inspection"
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 PR #5227 provider and marker design"
tags:
  - di
  - framework
  - provider
commit: 713518f2
---

# DI v3 core exceptions, markers, Provider, @provide, and DIPlugin inspection

## Objective & Scope Boundary

Replace `src/py/vertebra/framework/di.py` with the `src/py/vertebra/framework/di/` package and implement foundational DI v3 types in `_core.py`. This includes typed exceptions, explicit `Dependency` markers, `Provider` (`Provider.seed` and `Provider.value`), `@provide`, and `DIPlugin`-aware parameter inspection.

Out of scope: `DIRegistry` graph compilation (`t03`), `DIContext` and `PreparedDIContext` runtime execution (`t04`), and migrating downstream callers (`t05` through `t12`).

## Bounded Read Manifest

- `src/py/vertebra/framework/di.py:1-133` — existing `Inject`, `ParamBinding`, `Provide`, and constants to replace.
- `src/py/vertebra/framework/di.py:671-818` — existing `extract_inject_marker`, `inspect_callable_bindings`, `_safe_get_type_hints`, and `_infer_provider_type`.
- `src/py/vertebra/typing.py::VertebraError` — base framework exception class.
- `src/py/vertebra/framework/_plugins.py::DIPlugin` — `has_typed_init` and `get_typed_init` protocol created in `ch01`.

## Symbol & Signature Contracts

In `src/py/vertebra/framework/di/_core.py`:

```python
type DependencyKey = str | type[Any]
type DependencyKind = Literal["named", "type"]
type Scope = Literal["app", "request", "handler"]
DEFAULT_SCOPES: Final[tuple[str, ...]] = ("app", "request", "handler")

class DIError(VertebraError): ...
class DIRegistrationError(DIError): ...
class CircularDependencyError(DIError):
    cycle: tuple[DependencyKey, ...]
class MissingProviderError(DIError):
    key: DependencyKey
    consumer: str
class CaptiveDependencyError(DIError):
    provider_key: DependencyKey
    provider_scope: str
    dependency_key: DependencyKey
    dependency_scope: str
class DIScopeError(DIError): ...
class DIDivergenceError(DIError):
    provider_key: DependencyKey
    scope: str

class Dependency(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    key: DependencyKey | None = None
    kind: DependencyKind | None = None
    skip_validation: bool = False

NamedDependency = Annotated[_T, Dependency(kind="named")]
TypeDependency = Annotated[_T, Dependency(kind="type")]

class DependencyBinding(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    name: str
    annotation: Any = Any
    raw_annotation: Any = Any
    marker: Dependency | None = None
    dependency_key: DependencyKey | None = None
    dependency_kind: DependencyKind | None = None
    skip_validation: bool = False
    has_default: bool = False
    default: Any = None
    is_variadic: bool = False

class Provider(msgspec.Struct, frozen=True, gc=False):
    dependency: Callable[..., Any] | None = None
    key: DependencyKey | None = None
    kind: DependencyKind | None = None
    scope: str = "handler"
    sync_to_thread: bool | None = None
    use_cache: bool = True
    is_seed: bool = False
    return_type: type[Any] | None = None
    is_async: bool = False
    is_generator: bool = False
    is_async_generator: bool = False
    resolved_key: DependencyKey = ""
    resolved_kind: DependencyKind = "named"

    @classmethod
    def seed(cls, key: DependencyKey, *, scope: str = "request") -> Provider: ...
    @classmethod
    def value(
        cls,
        instance: Any,
        *,
        key: DependencyKey | None = None,
        scope: str = "app",
    ) -> Provider: ...

def provide(
    fn: Callable[..., Any] | None = None,
    *,
    key: DependencyKey | None = None,
    kind: DependencyKind | None = None,
    scope: str = "handler",
    sync_to_thread: bool | None = None,
    use_cache: bool = True,
) -> Provider | Callable[[Callable[..., Any]], Provider]: ...

def extract_dependency_marker(annotation: Any) -> tuple[Any, Dependency | None, bool]: ...
def inspect_callable_bindings(
    fn: Callable[..., Any],
    *,
    di_plugins: Sequence[Any] = (),
) -> tuple[DependencyBinding, ...]: ...
```

- Remove `src/py/vertebra/framework/di.py` and create `src/py/vertebra/framework/di/__init__.py` re-exporting all public `_core.py` symbols (extended in `t04` with `DIRegistry`, `DIContext`, and `PreparedDIContext`).
- Keep zero inline `#` comments in Python code; use Google-style docstrings and PEP 585/604/695 typing.

## Edge Cases & Error Semantics

- `Dependency(key="db", kind="type")` or `Dependency(key=MySvc, kind="named")` raises `DIRegistrationError`.
- `Provider(fn, kind="type")` where `fn` is a function with no return annotation (or `Any`/`None` return) and no explicit `key` raises `DIRegistrationError`.
- `Provider(dependency=None, is_seed=False)` raises `DIRegistrationError`; `Provider.seed(key)` sets `is_seed=True`, `dependency=None`, `resolved_key=key`, and `resolved_kind="type" if isinstance(key, type) else "named"`.
- Generator return annotations (`Iterator[T]`, `Generator[T, Any, Any]`, `AsyncIterator[T]`, `AsyncGenerator[T, Any]`) unwrap to yielded element type `T` for `return_type` inference.
- `extract_dependency_marker` unwraps nested `Annotated`, `typing.TypeAliasType` (PEP 695 aliases), `Dependency`, and `SkipValidationMarker` into `(base_type, Dependency | None, skip_validation)`.
- `inspect_callable_bindings` queries each `DIPlugin` in order (`plugin.has_typed_init(fn)` then `plugin.get_typed_init(fn)`) for classes before falling back to `msgspec.Struct` fields or `fn.__init__`. Variadic `*args` and `**kwargs` are recorded with `is_variadic=True` rather than dropped.
- `Provider.value(instance)` with `key=None` sets `resolved_key = type(instance)` (`resolved_kind = "type"`) for non-scalar types. Passing `key=None` for a builtin scalar (`str`, `int`, `float`, `bool`, `bytes`, `dict`, `list`, `tuple`, `set`) raises `DIRegistrationError`.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `@provide` bare & parameterized | `@provide` on function and `@provide(scope="request", key="db")` | Returns frozen `Provider` with inferred/explicit `resolved_key`, `resolved_kind`, `scope`, and async/generator flags |
| `Provider.seed` & `Provider.value` | `Provider.seed(Request, scope="request")` and `Provider.value(svc)` | `is_seed=True` with `resolved_key is Request`; constant provider returns `svc` with `scope="app"` |
| Marker unwrapping | `NamedDependency[int]`, `TypeDependency[Svc]`, `Annotated[Svc, Dependency("k", skip_validation=True)]`, nested `SkipValidation[NamedDependency[Svc]]` | Extracts exact `base_type`, `Dependency` key/kind, and `skip_validation=True` |
| Marker validation errors | `Dependency(key="a", kind="type")` and `Provider(unannotated_fn, kind="type")` | Raises `DIRegistrationError` |
| `DIPlugin` constructor hook | Custom `DIPlugin` implementing `has_typed_init`/`get_typed_init` for a custom model class | `inspect_callable_bindings(Model, di_plugins=(plugin,))` uses plugin signature and preserves field defaults |
| Variadic parameter capture | `def bad(*args, **kwargs): ...` | `inspect_callable_bindings(bad)` yields bindings with `is_variadic=True` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_di_provider.py -q` fails before creating `_core.py` and `__init__.py`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_di_provider.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/di/ src/py/tests/unit/framework/test_di_provider.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R1` (`REQ-05`): `di.py` is replaced by `di/_core.py` and `di/__init__.py` with all 7 DI exception types, `Dependency`, `NamedDependency`, `TypeDependency`, `Provider`, `@provide`, `Provider.seed`, `Provider.value`, and `DIPlugin`-aware `inspect_callable_bindings`.
- [x] All unit tests in `src/py/tests/unit/framework/test_di_provider.py` pass with zero Ruff warnings.

## Notes & Discoveries

- Replaced `src/py/vertebra/framework/di.py` with the `src/py/vertebra/framework/di/` package (`_core.py`, `__init__.py`) without adding backward-compatibility shims.
- Classes without a custom `__init__` (`cls.__init__ is object.__init__`) return `()` from `inspect_callable_bindings` instead of inheriting `object.__init__(self, /, *args, **kwargs)` variadic bindings.
- `msgspec.Struct` inspection falls back to `__struct_fields__` / `__struct_defaults__` + caller-frame `_safe_get_type_hints` when forward references fail inside local function scopes.
- Full-repo `make lint` is deferred until downstream callers (`t05`–`t12`) migrate off legacy `vertebra.framework.di` exports; `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` all exit `0` on `src/py/vertebra/framework/di/` and `src/py/tests/unit/framework/test_di_provider.py` (`49 passed`).
