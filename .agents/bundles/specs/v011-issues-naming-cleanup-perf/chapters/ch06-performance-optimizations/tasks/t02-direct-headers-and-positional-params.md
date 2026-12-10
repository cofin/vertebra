---
type: Task
id: "ch06-performance-optimizations:t02"
chapter_id: ch06-performance-optimizations
title: "Add direct header lookup and positional parameter extraction"
description: "Avoid full header dict materialization for up to 4 header parameters, avoid copying untyped path_params dicts, and bind positional parameter extraction in _build_no_di_flat_invoker."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/params/_request.py:40-218"
  - "src/py/vertebra/framework/params/_request.py:272-345"
  - "src/py/vertebra/framework/_router.py:1192-1246"
  - "src/py/vertebra/server/_args.py:431-467"
  - "src/py/vertebra/server/_args.py:855-901"
  - "src/py/tests/unit/framework/test_params.py:1-120"
  - "src/py/tests/unit/server/test_dispatch_handler_spec.py:1-120"
files:
  - src/py/vertebra/framework/params/_request.py
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/server/_args.py
tests:
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
estimated_loc: 185
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-params-request
    resource: src/py/vertebra/framework/params/_request.py
    title: "Compiled RequestParams extraction and validation"
  - id: src-router
    resource: src/py/vertebra/framework/_router.py
    title: "Route path template compilation and path extractor"
  - id: src-server-args
    resource: src/py/vertebra/server/_args.py
    title: "Compiled handler argument resolvers and flat invokers"
tags:
  - performance
  - params
  - routing
  - python
completed_at: 2026-12-10T00:31:39Z
blocked_reason: null
---

# Task t02: Add Direct Header Lookup and Positional Parameter Extraction

## Objective & Scope Boundary

Eliminate 2 to 3 temporary dictionaries per parameterized HTTP request (`perf-06`, `REQ-17`) across `src/py/vertebra/framework/params/_request.py` [^src-params-request], `src/py/vertebra/framework/_router.py` [^src-router], and `src/py/vertebra/server/_args.py` [^src-server-args]. Target post-`ch01` names (`TypeCodecRegistry`, `TypeCodecPlan`) in `_request.py`. Do not modify DI resolution or guard execution paths.

## Bounded Read Manifest

- `src/py/vertebra/framework/params/_request.py:40-218`: Inspect `RequestParams.__init__` and `extract_and_validate` header and validation loops.
- `src/py/vertebra/framework/params/_request.py:272-345`: Inspect `compile_request_params` and `validation_struct` field generation.
- `src/py/vertebra/framework/_router.py:1192-1246`: Inspect `_param_converter` and `_compile_path_extractor`.
- `src/py/vertebra/server/_args.py:431-467`: Inspect `_assemble_sync_args`.
- `src/py/vertebra/server/_args.py:855-901`: Inspect `_build_no_di_flat_invoker`.
- `src/py/tests/unit/framework/test_params.py:1-120` and `src/py/tests/unit/server/test_dispatch_handler_spec.py:1-120`: Inspect existing parameter extraction and flat-invoker tests.

## Symbol & Signature Contracts

Update `src/py/vertebra/framework/params/_request.py` [^src-params-request]:

- Add module constant `_DIRECT_HEADER_LOOKUP_LIMIT: Final[int] = 4`.
- In `RequestParams.extract_and_validate`, when `1 <= len(header_decls) <= _DIRECT_HEADER_LOOKUP_LIMIT`, iterate `header_decls` calling `headers.get(wire_name)` directly instead of calling `headers.as_dict()`. Fall back to `headers.as_dict()` only when `len(header_decls) > _DIRECT_HEADER_LOOKUP_LIMIT`.
- Add `RequestParams.compile_positional_extractor(self, param_keys: tuple[ParamKey, ...]) -> Callable[[Request, Mapping[str, Any]], tuple[Any, ...]] | None`:
  - Return `None` when `not param_keys`, `self.validation_struct is None`, or `self.body_declaration is not None`. Also return `None` when `len(self.field_names_by_key) != len(self.canonical_declarations)` (indicating any `SkipValidation` parameter on the route) or when any `param_key` is absent from `self.field_names_by_key`.
  - Precompute `getter = operator.attrgetter(*ordered_field_names)`. Wrap single-field extraction as `(getattr(validated_obj, field0),)` so callers always unpack a tuple.
  - Return `_extract_positional(request: Request, path_map: Mapping[str, Any] = _EMPTY_MAPPING) -> tuple[Any, ...]`. It populates `raw: dict[str, Any]` from `path_map` (or `request.path_params`), query parameters, direct headers (up to `_DIRECT_HEADER_LOOKUP_LIMIT`), and cookies.
  - Inside `_extract_positional`, handle `self._query_multi_decls` via `_parse_query_multi_dict(raw_query)` assigning `values if is_seq else values[-1]` to `raw[field_name]`, and handle scalar queries via `_parse_query_dict(raw_query)`. Validate once with `msgspec.convert(raw, type=validation_struct, strict=False)` (which supplies all compiled defaults) and return `getter(validated_obj)` without allocating `result: dict[ParamKey, Any]`.

Update `src/py/vertebra/framework/_router.py` [^src-router]:

- In `_compile_path_extractor(segments: tuple[str | ParamSpec, ...]) -> Callable[[Request], dict[str, Any]]`:
  - Check `all_plain_str = all(convert is None for _, convert in specs)`.
  - When `all_plain_str` and `len(specs) == 1`, specialize a fast closure that checks `matched = request.path_params`, returns `matched` directly if `matched` is non-empty and `name0 in matched` (zero second dict allocation), and falls back to `_extract_params_from_segments` otherwise.
  - When `all_plain_str` and `len(specs) > 1`, check `matched = request.path_params` and `len(matched) >= len(specs)` and every `name in matched`, returning `matched` directly without copying into a second `params` dictionary.
  - Keep existing converter coercion and `NotFoundException(detail="Not Found")` error mapping unchanged whenever any segment has a non-`None` converter.

Update `src/py/vertebra/server/_args.py` [^src-server-args]:

- In `_build_no_di_flat_invoker(plan: _CompiledHandlerPlan, invoker_name: str) -> Callable[[Any], Any]`:
  - Build `param_keys = tuple(p.param_key for p in compiled_plans if p.kind == "param" and p.param_key is not None)`.
  - Only when `compiled_params is not None`, `bool(compiled_plans)` is `True`, and `len(param_keys) == len(compiled_plans)`:
    - Call `pos_extractor = compiled_params.compile_positional_extractor(param_keys)`.
    - When `pos_extractor is not None`, bind `_invoke_pos_no_path` (`return _h(*_extract_pos(request, _EMPTY_PARAM_MAP))`) or `_invoke_pos_with_path` (`return _h(*_extract_pos(request, _read_path(request)))`), skipping `result: dict[ParamKey, Any]` and `_assemble_sync_args`.
  - Keep existing `_assemble_sync_args` invokers for 0-argument handlers with layer-level parameters and for handlers mixing `request`, `default`, `seed`, `body`, or `SkipValidation` parameters.

## Edge Cases & Error Semantics

- **Empty `compiled_plans` on routes with layer parameters**: A 0-argument handler under a router declaring `parameters=` has `compiled_params is not None` and `compiled_plans == ()`. Checking `bool(compiled_plans)` and `not param_keys` avoids calling `operator.attrgetter()` with zero arguments.
- **Sequence query parameters (`list[str]`)**: `_extract_positional` branches on `self._query_multi_decls` identically to `extract_and_validate`, preserving multi-value query lists and last-value scalar semantics.
- **Single validated parameter**: `operator.attrgetter("p_0")` returns the scalar value instead of a 1-tuple; wrap single-field extraction as `(getattr(validated_obj, field0),)` so `_h(*args)` always unpacks one positional argument.
- **Validation error formatting**: `compile_positional_extractor` must catch `msgspec.ValidationError` and raise `_build_param_validation_error(exc, self._field_keys_by_name)` identically to `extract_and_validate`.
- **Multiple headers (2 to 4 vs 5+)**: Case-insensitive header matching via `Headers.get` must match `headers.as_dict()` behavior for 1 to 4 declared headers, and 5+ declared headers continue using `headers.as_dict()`.
- **Synthetic requests missing `request.path_params`**: `_compile_path_extractor` must still fall back to `_extract_params_from_segments(segments, request.path)` and raise `NotFoundException` when a path parameter fails coercion or is absent.
- **Handler signature with `Request` or `Body`**: Handlers declaring `Request`, `Body`, or `SkipValidation` fall back transparently to `_assemble_sync_args` without behavioral drift.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/framework/test_params.py`:

- Test 2, 3, 4, and 6 declared header parameters verifying identical extracted values, defaults, case-insensitive lookup, and `ParamValidationError` reporting.
- Test `compile_positional_extractor` with 1 parameter, path + query + header parameters, and sequence query parameters (`list[str]`). Cover missing required values, type coercion errors, empty `param_keys` returning `None`, and `None` return when a `Body` or `SkipValidation` parameter is present.

Update `src/py/tests/unit/server/test_dispatch_handler_spec.py`:

- Test compiled flat invokers for single-param, multi-param (path + query + header), sequence query (`list[str]`), and 0-argument handlers under layer-level `parameters=`. Assert exact return payloads, `ParamValidationError` on invalid query/path ints, and `NotFoundException` on invalid typed path segments (`{item_id:int}`).
- Verify untyped `{item_id}` path extraction reuses `request.path_params` when populated and falls back to `request.path` parsing on synthetic requests without `path_params`.

## Verification

Run targeted tests, static checks, and the parameter microbenchmark:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/server/test_dispatch_handler_spec.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/_router.py src/py/vertebra/server/_args.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync mypy src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/_router.py src/py/vertebra/server/_args.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync pyright src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/_router.py src/py/vertebra/server/_args.py
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_params_extract_invoke; print(benchmark_params_extract_invoke(iterations=500))"
```

## Acceptance Criteria

- [x] Up to 4 declared header parameters read via `headers.get(wire_name)` without calling `headers.as_dict()`.
- [x] Untyped route path templates return `request.path_params` directly when all names are present.
- [x] Flat parameterized handlers execute via `compile_positional_extractor` with zero intermediate `dict[ParamKey, Any]` or `_assemble_sync_args` list allocations.
- [x] All error types (`ParamValidationError`, `NotFoundException`) match existing contracts.
- [x] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- `RequestParams` uses `TypeCodecRegistry` and `TypeCodecPlan` after `ch01-naming-sweep`; verify those names when reading `_request.py`.
- In `_extract_positional`, resolving `path_map or request.path_params` handles `_EMPTY_MAPPING`, `_args._EMPTY_PARAM_MAP`, and `{}` transparently without reading `request.path_params` when a non-empty `path_map` is passed.
- `benchmark_params_extract_invoke(iterations=500)` improved from median `11404.5 ns` (`87,684 ops/s`) to `10091.6 ns` (`99,092 ops/s`).

[^src-params-request]: `src/py/vertebra/framework/params/_request.py` — Compiled RequestParams extraction and validation.
[^src-router]: `src/py/vertebra/framework/_router.py` — Route path template compilation and path extractor.
[^src-server-args]: `src/py/vertebra/server/_args.py` — Compiled handler argument resolvers and flat invokers.
