---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t08
title: Litestar-to-Vertebra Source-Preserving AST Codemod Engine
state: completed
commit: 490a7130
---

# t08: Litestar-to-Vertebra Source-Preserving AST Codemod Engine

## Read List

- `src/py/vertebra/framework/{_app.py,_router.py,di/_core.py,params/__init__.py}`
- `src/py/vertebra/cli/errors.py`

## Scope

Implement `src/py/vertebra/cli/_convert_litestar.py` (`#277`):

1. Pure-stdlib (`ast`, `difflib`, `pathlib`) source-span-preserving bottom-to-top AST codemod engine validating every transformed output with `ast.parse` before returning/writing.
2. Frozen `msgspec.Struct` report models (`ConversionDiagnostic`, `FileConversionResult`, `ConversionReport`) with inline PEP 257 field docstrings.
3. Import & call rewrites covering `Litestar` -> `Vertebra`, `Request`/`Response` -> `vertebra._vertebra`, `Provide(fn, use_cache=...)` -> `Provider(fn, scope=...)` (NEVER emitting `provide(fn, ...)`), `Parameter(...)` -> `QueryParameter`/`HeaderParameter`/`CookieParameter`, `data: MyStruct` -> `RequestBody[MyStruct]`, `HTTPException` subclasses, `ImproperlyConfiguredException` -> `ImproperConfigurationError`, `litestar.testing` -> `vertebra.testing`, `SQLAlchemyPlugin` -> `AlchemyPlugin`, and `litestar_{security,queues,email,htmx,vite,autowire,mcp}` ecosystem imports.
4. Actionable `info`/`warning`/`unconvertible` diagnostics for `lifespan=`, `dto=`/`return_dto=`, `template_config=`, `AbstractMiddleware`, `JWTAuth`, `@websocket`, `UploadFile`, `BackgroundTask`, `state.<attr>` access, unannotated reserved params, and `@post`/`@delete` default status codes.
5. Deterministic directory runner skipping `.venv`/`__pycache__`/`.git`/`node_modules`/`dist`/`build` plus user exclude globs, supporting `dry-run`, `in-place`, and `output` modes.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/cli/test_convert_engine.py -q`
