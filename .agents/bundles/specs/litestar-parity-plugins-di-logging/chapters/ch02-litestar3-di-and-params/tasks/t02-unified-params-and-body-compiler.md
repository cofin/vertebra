---
type: Task
id: "ch02-litestar3-di-and-params:t02"
chapter_id: ch02-litestar3-di-and-params
title: "Unified parameter and body markers with one-shot msgspec.Struct compiler"
description: "Create vertebra.framework.params with unified parameter and body markers and a startup one-shot msgspec.Struct validator, unify build.codegen.markers exports, and fix UNSET default filtering."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-litestar3-di-and-params:t01"
read_set:
  - "src/py/vertebra/framework/di/_core.py:90-115"
  - "src/py/vertebra/build/codegen/markers.py:1-151"
  - "src/py/vertebra/build/codegen/_json_schema.py:170-265"
  - "src/py/vertebra/build/codegen/__init__.py:40-145"
  - "src/py/vertebra/build/codegen/procedures.py:25-82"
  - "src/py/vertebra/server/_dispatch.py:1329-1568"
  - "src/py/vertebra/typing.py::VertebraError"
files:
  - src/py/vertebra/framework/params.py
  - src/py/vertebra/build/codegen/markers.py
  - src/py/vertebra/build/codegen/_json_schema.py
  - src/py/vertebra/build/codegen/__init__.py
  - src/py/vertebra/build/codegen/procedures.py
tests:
  - src/py/tests/unit/framework/test_params.py
estimated_loc: 265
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
  - id: vtb-markers
    resource: src/py/vertebra/build/codegen/markers.py::LocationMarker
    title: "Existing parameter, body, and dependency markers"
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 unified request parameter compiler"
tags:
  - params
  - validation
  - msgspec
  - framework
commit: 713518f2
---

# Unified parameter and body markers with one-shot msgspec.Struct compiler

## Objective & Scope Boundary

Create `src/py/vertebra/framework/params.py` as the canonical home for unified parameter and body markers (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `MultipartBody`, `URLEncodedBody`, `Parameter`, `Body`, `SkipValidation`). Implement `compile_request_params` to merge declarations across handlers, providers, and layers into one startup `msgspec.Struct` validated once per request. Unify `src/py/vertebra/build/codegen/markers.py` (plus codegen package exports) to re-export markers from `vertebra.framework.params` and `vertebra.framework.di`, removing `NamedDependencyMarker` and stale `Provide`. Fix `UNSET` default filtering in `src/py/vertebra/build/codegen/_json_schema.py`.

Out of scope: wiring `CompiledRequestParams` into `_dispatch.py` (`t07`), top-level `vertebra` re-exports (`t06`), and migrating `_metadata.py` (`t08`).

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_core.py:90-115` — `Dependency`, `NamedDependency`, and `TypeDependency` definitions from `t01`.
- `src/py/vertebra/build/codegen/markers.py:1-151` — existing marker structs and type aliases to unify and re-export.
- `src/py/vertebra/build/codegen/_json_schema.py:170-265` — marker inspection and constraint default filtering in JSON schema generation.
- `src/py/vertebra/build/codegen/__init__.py:40-145` — codegen package marker re-exports.
- `src/py/vertebra/build/codegen/procedures.py:25-82` — procedure codegen marker re-exports.
- `src/py/vertebra/server/_dispatch.py:1329-1568` — current query, header, cookie, and body decoding helpers.
- `src/py/vertebra/typing.py::VertebraError` — base exception and `UNSET` sentinel.

## Symbol & Signature Contracts

In `src/py/vertebra/framework/params.py`:

```python
type ParameterLocation = Literal["path", "query", "header", "cookie", "body"]
type ParamKey = tuple[ParameterLocation, str]

class ParamConflictError(VertebraError): ...

class ParamValidationError(msgspec.ValidationError, VertebraError):
    status_code: int = 400
    errors: tuple[dict[str, Any], ...]

    def __init__(
        self,
        message: str,
        *,
        errors: Sequence[dict[str, Any]] = (),
        status_code: int = 400,
    ) -> None: ...

class LocationMarker(msgspec.Struct, frozen=True, gc=False):
    location: ParameterLocation
    media_type: str | None = None

class SkipValidationMarker(msgspec.Struct, frozen=True, gc=False): ...

class ParameterMarker(msgspec.Struct, frozen=True, gc=False):
    query: str | None = None
    header: str | None = None
    cookie: str | None = None
    title: str | None = None
    description: str | None = None
    ge: int | float | None = None
    gt: int | float | None = None
    le: int | float | None = None
    lt: int | float | None = None
    multiple_of: int | float | None = None
    min_length: int | None = None
    max_length: int | None = None
    pattern: str | None = None
    default: Any = UNSET
    required: bool = True
    include_in_schema: bool = True

class BodyMarker(msgspec.Struct, frozen=True, gc=False):
    media_type: str = "application/json"
    title: str | None = None
    description: str | None = None
    include_in_schema: bool = True

def Parameter(...) -> ParameterMarker: ...
def Body(...) -> BodyMarker: ...

FromPath = Annotated[_T, LocationMarker("path")]
FromQuery = Annotated[_T, LocationMarker("query")]
FromHeader = Annotated[_T, LocationMarker("header")]
FromCookie = Annotated[_T, LocationMarker("cookie")]
FromBody = Annotated[_T, LocationMarker("body")]
JSONBody = Annotated[_T, LocationMarker("body", "application/json")]
MsgPackBody = Annotated[_T, LocationMarker("body", "application/x-msgpack")]
MultipartBody = Annotated[_T, LocationMarker("body", "multipart/form-data")]
URLEncodedBody = Annotated[_T, LocationMarker("body", "application/x-www-form-urlencoded")]
SkipValidation = Annotated[_T, SkipValidationMarker()]

class ParamDeclaration(msgspec.Struct, frozen=True, gc=False):
    param_name: str
    location: ParameterLocation
    wire_name: str
    annotation: Any
    constraints: ParameterMarker | None = None
    media_type: str | None = None
    has_default: bool = False
    default: Any = None
    skip_validation: bool = False

    @property
    def param_key(self) -> ParamKey: ...

class CompiledRequestParams:
    declarations: tuple[ParamDeclaration, ...]
    canonical_declarations: tuple[ParamDeclaration, ...]
    field_names_by_key: MappingProxyType[ParamKey, str]
    validation_struct: type[msgspec.Struct] | None
    needs_path: bool
    needs_query: bool
    needs_headers: bool
    needs_cookies: bool
    body_declaration: ParamDeclaration | None

    def extract_and_validate(
        self,
        request: Any,
        path_map: Mapping[str, Any] = ...,
    ) -> dict[ParamKey, Any]: ...

    def bind_consumer_kwargs(
        self,
        validated: Mapping[ParamKey, Any],
        consumer_declarations: Sequence[ParamDeclaration],
    ) -> dict[str, Any]: ...

def compile_request_params(
    declarations: Sequence[ParamDeclaration],
) -> CompiledRequestParams: ...

def extract_param_declaration(
    name: str,
    raw_annotation: Any,
    *,
    has_default: bool = False,
    default: Any = None,
    path_param_names: AbstractSet[str] = frozenset(),
    require_explicit_marker: bool = False,
) -> ParamDeclaration | None: ...
```

- `ParamValidationError` subclasses both `msgspec.ValidationError` and `VertebraError` with `status_code = 400` and structured `errors`. This lets `ch03`'s `_exception_policy.py` normalize it into a 400 `ValidationException` or RFC 9457 Problem Details payload with zero traceback noise.
- `src/py/vertebra/build/codegen/markers.py` re-exports all parameter and body markers from `vertebra.framework.params`, and re-exports `Dependency`, `NamedDependency`, and `TypeDependency` directly from `vertebra.framework.di`. Remove `NamedDependencyMarker` and stale `Provide` from `markers.py`, `build/codegen/__init__.py`, and `build/codegen/procedures.py` (behavior change with zero internal callers).
- `src/py/vertebra/build/codegen/_json_schema.py` skips DI parameters by checking `isinstance(meta, Dependency) or type(meta).__name__ in {"Dependency", "DependencyKwarg"}` instead of `NamedDependencyMarker`. In the constraint loop (`_json_schema.py:236-239`), append `(key, val)` only when `val is not None and val is not UNSET`.

## Edge Cases & Error Semantics

- **Case-insensitive headers**: `Parameter(header="X-Request-Id")` and `Parameter(header="x-request-id")` normalize to `wire_name = "x-request-id"`. When `FromHeader[T]` omits `Parameter(header=...)`, `wire_name` defaults to `name.replace("_", "-").lower()`.
- **Multi-consumer lookup by `(location, wire_name)`**: `compile_request_params` deduplicates declarations by `ParamKey = (location, wire_name)` (body uses `("body", "body")`). `extract_and_validate` returns validated values keyed by `ParamKey`. A provider declaring `x_tenant: FromHeader[str]` and a handler declaring `tenant: Annotated[str, Parameter(header="X-Tenant")]` both map to `("header", "x-tenant")` and share one validated value via `bind_consumer_kwargs`.
- **Startup conflict rejection**: Merging declarations sharing the same `(location, wire_name)` succeeds only when `annotation`, constraint fields (`ge`, `gt`, `le`, `lt`, `multiple_of`, `min_length`, `max_length`, `pattern`), and defaults match. Any mismatch raises `ParamConflictError` at startup. Two incompatible body types or media types on one route also raise `ParamConflictError`.
- **Explicit marker mode for DI providers**: When `require_explicit_marker=True`, `extract_param_declaration` returns a `ParamDeclaration` only when `raw_annotation` carries `LocationMarker`, `ParameterMarker`, or `BodyMarker`. Bare scalar annotations on DI providers return `None` so `DIRegistry.freeze()` rejects them as `MissingProviderError`.
- **One-shot `msgspec.Struct` validation**: All non-`SkipValidation` path, query, header, and cookie declarations compile into one `msgspec.defstruct` class with `msgspec.Meta(...)` constraints. Each request populates one raw dict and validates all fields in one `msgspec.convert(raw, type=validation_struct, strict=False)` call. `msgspec.ValidationError` is converted into `ParamValidationError` (`status_code=400`) with structured field and location entries.
- **Missing required parameter**: If a required parameter without a default or `None` union is absent, `msgspec.convert` fails and raises `ParamValidationError` (`status_code=400`).
- **Body decoding**: `JSONBody[T]`, `MsgPackBody[T]`, `FromBody[T]`, and `Body(media_type=...)` compile once via `ZeroCopyCodecRegistry.compile(target_type)`. Decode or validation failures raise `ParamValidationError`. Raw `FromBody[bytes]` passes `bytes(request.body)` without JSON decoding.
- **`SkipValidation[T]`**: Raw values pass through without `msgspec.convert` coercion while still reading from the declared location.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Unified extraction | Request with path `{id:int}`, constrained `FromQuery[int]`, `FromHeader[str]`, `FromCookie[str]`, and `JSONBody[Item]` | `extract_and_validate` returns validated dict keyed by `(location, wire_name)` |
| Multi-consumer distinct names | Provider `x_tenant: FromHeader[str]` and handler `tenant: Annotated[str, Parameter(header="X-Tenant")]` | Compiles to one `("header", "x-tenant")` entry; `bind_consumer_kwargs` returns `{"x_tenant": "acme"}` and `{"tenant": "acme"}` |
| Startup conflict rejection | Handler `limit: Annotated[int, Parameter(query="limit", ge=1)]` and provider `limit: Annotated[str, Parameter(query="limit")]` | `compile_request_params` raises `ParamConflictError` |
| Constraint violation & `ch03` alignment | Request `?limit=500` against `Parameter(query="limit", le=100)` | Raises `ParamValidationError` with `status_code == 400`, structured `errors`, and `isinstance(err, msgspec.ValidationError)` |
| MsgPack and raw bytes body | `MsgPackBody[Item]` and `FromBody[bytes]` | Decodes `Item` struct and raw `bytes` payload |
| Codegen marker identity & `UNSET` | `markers.FromQuery is params.FromQuery`, `markers.Dependency is di.Dependency`, `resolve_parameter_node` on `Parameter(query="q")` | Identity checks pass; `UNSET` default is omitted from `constraints` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_params.py -q` fails before implementing `params.py`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_params.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/params.py src/py/vertebra/build/codegen/markers.py src/py/vertebra/build/codegen/_json_schema.py src/py/vertebra/build/codegen/__init__.py src/py/vertebra/build/codegen/procedures.py src/py/tests/unit/framework/test_params.py` exit `0`. (Full `src/py/tests/unit/codegen/` runs in `t08` after `_metadata.py` migrates off `Container`.)

## Acceptance Criteria

- [x] Maps to `CH02-R4` (`REQ-07`): unified markers and one-shot `msgspec.Struct` compiler live in `src/py/vertebra/framework/params.py` and key validated values by `(location, wire_name)`.
- [x] `ParamValidationError` subclasses `(msgspec.ValidationError, VertebraError)` with `status_code = 400` and structured `errors`.
- [x] `build/codegen/markers.py` re-exports unified param and DI v3 markers with `NamedDependencyMarker` and stale `Provide` removed, and `_json_schema.py` omits `UNSET` defaults.
- [x] All tests in `src/py/tests/unit/framework/test_params.py` pass with zero Ruff warnings.

## Notes & Discoveries

- Converted `src/py/vertebra/build/codegen/__init__.py` to PEP 562 `lazy_exports` (matching `vertebra/build/__init__.py`) so `vertebra.build.codegen.markers` and `vertebra.build.codegen._json_schema` import without eagerly pulling in `_metadata.py` (migrated in `t08`).
- Attached `msgspec.Meta` constraints to the non-`None` arm of `T | None` unions when building `CompiledRequestParamsStruct`, because `msgspec.defstruct` rejects `Annotated[T | None, msgspec.Meta(...)]`.
- Repo-wide `make lint` and `src/py/tests/unit/codegen/` remain deferred until `t05`–`t08` finish migrating legacy `Container`/`Inject`/`Provide` imports across `_router.py`, `_app.py`, `_dispatch.py`, and `_metadata.py`; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` across all 6 touched files pass cleanly (`60 passed` in `test_params.py`, `109 passed` combined with `test_di_provider.py`).
- `MultipartBody` (`multipart/form-data`) marker is unified and exported; `CompiledRequestParams._decode_body` handles JSON, MsgPack, Protobuf/gRPC, raw buffers (`bytes`/`bytearray`/`memoryview`), and `application/x-www-form-urlencoded`, while multipart boundary parsing remains out of scope for `t02`.
