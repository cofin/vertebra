---
type: Task
id: "ch02:t02"
chapter_id: ch02-framework
title: "Merge middleware/pipeline.py and scaffold queues/backends/__init__.py"
description: "Hand-assemble middleware/pipeline.py from _types.py and _pipeline.py, update middleware/__init__.py lazy exports, and create docstring-only queues/backends/__init__.py."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02:t01"
read_set:
  - "src/py/vertebra/framework/middleware/_types.py:1-29"
  - "src/py/vertebra/framework/middleware/_pipeline.py:1-51"
  - "src/py/vertebra/framework/middleware/__init__.py:1-76"
  - "src/py/vertebra/framework/queues/backends.py:1-50"
files:
  - src/py/vertebra/framework/middleware/pipeline.py
  - src/py/vertebra/framework/middleware/__init__.py
  - src/py/vertebra/framework/queues/backends/__init__.py
tests: []
estimated_loc: 120
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ed33e760
sources:
  - id: ch02-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch02-framework/spec.md"
    title: "Chapter 02 framework reorganization specification"
  - id: middleware-types
    resource: "repo:src/py/vertebra/framework/middleware/_types.py"
    title: "Middleware protocol and type aliases source"
  - id: middleware-pipeline
    resource: "repo:src/py/vertebra/framework/middleware/_pipeline.py"
    title: "Middleware chain compiler source"
  - id: middleware-init
    resource: "repo:src/py/vertebra/framework/middleware/__init__.py"
    title: "Middleware package lazy-export table"
tags:
  - python-layout
  - middleware
  - queues
completed_at: 2026-12-15T04:04:28Z
blocked_reason: null
---

# `ch02:t02` — Merge `middleware/pipeline.py` and scaffold `queues/backends/__init__.py`

## Objective & Scope Boundary

Hand-assemble `src/py/vertebra/framework/middleware/pipeline.py` from `_types.py`[^middleware-types] and `_pipeline.py`[^middleware-pipeline], delete the two source files, deduplicate `src/py/vertebra/framework/middleware/__init__.py`[^middleware-init], and create the docstring-only `src/py/vertebra/framework/queues/backends/__init__.py` package initializer per Chapter 02[^ch02-spec].

## Bounded Read Manifest

- `src/py/vertebra/framework/middleware/_types.py:1-29` — `NextHandler`, `MiddlewareProtocol`, `MiddlewareCallable`, and `MiddlewareInput` definitions.
- `src/py/vertebra/framework/middleware/_pipeline.py:1-51` — `compile_middleware_chain` and `_wrap_middleware` implementations.
- `src/py/vertebra/framework/middleware/__init__.py:1-76` — `TYPE_CHECKING`, `__all__`, `__lazy_modules__`, and `_EXPORT_MAP`.
- `src/py/vertebra/framework/queues/backends.py:1-50` — Context for the `queues/backends/` subpackage docstring (`SharedQueueBackend` and backend re-exports).

## Symbol & Signature Contracts

- **`src/py/vertebra/framework/middleware/pipeline.py`**:
  - Assemble in dependency order: merged imports (`inspect`, `collections.abc.{Awaitable, Callable, Sequence}`, `typing.{TYPE_CHECKING, Any, Protocol, cast, runtime_checkable}`, `vertebra.utils.type_guards.is_coroutine_callable`, and `if TYPE_CHECKING: from vertebra._vertebra import Request, Response`), followed by `__all__ = ("MiddlewareCallable", "MiddlewareInput", "MiddlewareProtocol", "NextHandler", "compile_middleware_chain")`, type definitions from `_types.py`[^middleware-types] (`NextHandler`, `MiddlewareProtocol`, `MiddlewareCallable`, `MiddlewareInput`), and `compile_middleware_chain` + `_wrap_middleware` from `_pipeline.py`[^middleware-pipeline].
  - Drop the internal `from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler` line since both symbols live in `pipeline.py`.
  - Remove `src/py/vertebra/framework/middleware/_types.py` and `src/py/vertebra/framework/middleware/_pipeline.py`.
- **`src/py/vertebra/framework/middleware/__init__.py`**:
  - Collapse duplicate `pipeline` entries in `TYPE_CHECKING` and `__lazy_modules__` so `__lazy_modules__` lists `["vertebra.framework.middleware.builtin", "vertebra.framework.middleware.config", "vertebra.framework.middleware.pipeline"]`.
  - Point `_EXPORT_MAP` entries for `MiddlewareCallable`, `MiddlewareInput`, `MiddlewareProtocol`, `NextHandler`, and `compile_middleware_chain` to `"vertebra.framework.middleware.pipeline"`, and config/builtin entries to `middleware.config` and `middleware.builtin`.
- **`src/py/vertebra/framework/queues/backends/__init__.py`**:
  - Docstring-only file describing the queue backend implementations (`core`, `memory`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `valkey`) and shared transport helpers (`resp`, `sql`, `shm`), with zero code or imports.

## Edge Cases & Error Semantics

- **Inline comments & PEP 695**: Keep `type NextHandler = ...`, `type MiddlewareCallable = ...`, and `type MiddlewareInput = ...` verbatim with zero inline `#` comments so Ruff and Mypy strict checks pass without edits.
- **No eager sibling imports in `queues/backends/__init__.py`**: Leaving `queues/backends/__init__.py` docstring-only ensures importing `vertebra.framework.queues.backends.valkey` never triggers an import of `redis` or SQL drivers.

## Public-Seam Test Blueprint

- Verify `from vertebra.framework.middleware import MiddlewareCallable, MiddlewareInput, MiddlewareProtocol, NextHandler, compile_middleware_chain` resolves through lazy exports and `middleware/pipeline.py` + `middleware/__init__.py` pass Ruff and strict Mypy.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/middleware src/py/vertebra/framework/queues/backends/__init__.py
uv run --no-sync mypy src/py/vertebra/framework/middleware src/py/vertebra/framework/queues/backends/__init__.py
```

## Acceptance Criteria

- `src/py/vertebra/framework/middleware/_types.py` and `src/py/vertebra/framework/middleware/_pipeline.py` are removed.
- `src/py/vertebra/framework/middleware/pipeline.py` preserves every name exported by `_types.py` and `_pipeline.py` and compiles without behavior change.
- `src/py/vertebra/framework/middleware/__init__.py` has deduplicated `TYPE_CHECKING`, `__lazy_modules__`, and `_EXPORT_MAP` pointing to `builtin`, `config`, and `pipeline`.
- `src/py/vertebra/framework/queues/backends/__init__.py` exists and contains only a module docstring.

## Notes & Discoveries

- Caller files importing both `_types` and `_pipeline` will have duplicate `from vertebra.framework.middleware.pipeline import ...` lines after `ch02:t01`, which `ruff check --fix` merges in `ch02:t04`.
