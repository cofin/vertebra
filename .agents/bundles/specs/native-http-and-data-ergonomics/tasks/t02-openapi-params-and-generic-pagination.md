---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t02
title: OpenAPISpecBuilder Parameter Emission and Generic Pagination Schemas
state: completed
sources:
  - id: openapi
    path: ../../../../../src/py/vertebra/framework/openapi.py
  - id: di_registry
    path: ../../../../../src/py/vertebra/framework/di/_registry.py
commit: e2429ec4
---

# t02: OpenAPISpecBuilder Parameter Emission and Generic Pagination Schemas

## Scope

Deliver the OpenAPI prerequisite for `#272`[^openapi][^di_registry]:
- Emit OpenAPI `parameters` objects (`name`, `in`, `required`, `description`, `deprecated`, `examples`, `schema` with `msgspec.Meta` numeric/length/pattern constraints) on operations from handler `ParamDeclaration`s, merged `route.parameters` (`LayerParameters`, including `documentation_only=True`, skipping `include_in_schema=False`), and transitive DI provider parameters via `DIRegistry.collect_request_param_declarations`.
- Accept optional `di_registry: DIRegistry | None = None` in `OpenAPISpecBuilder.add_route` (populated in `from_app` and `OpenAPIPlugin.receive_route`).
- Update `_resolve_schema_object` so parameterized generics (`OffsetPagination[T]`, `CursorPagination[T]`, `list[T]`), unions, `Literal[...]`, and `TypeAliasType` resolve through `schema_components` and emit component `$ref` schemas instead of silently returning `None`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/test_openapi_params_and_generics.py src/py/tests/unit/framework/test_openapi*.py -v`

[^openapi]: `src/py/vertebra/framework/openapi.py`
[^di_registry]: `src/py/vertebra/framework/di/_registry.py`
