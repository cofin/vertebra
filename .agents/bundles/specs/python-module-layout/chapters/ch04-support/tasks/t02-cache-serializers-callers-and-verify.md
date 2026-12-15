---
type: Task
id: "ch04:t02"
chapter_id: ch04-support
title: "Merge cache/keys.py, update serializers and msgspec_bridge, switch external callers, and verify Chapter 04"
description: "Hand-merge cache/_keys.py and cache/_prefix.py into cache/keys.py, export resolve_uuid_utils_type on vertebra.utils.serializers, update msgspec_bridge.rs and rebuild with make dev, switch single outside callers to package roots, verify zero old paths and underscore leaks, and pass Chapter 04 checks."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t01"
read_set:
  - "src/py/vertebra/cache/_keys.py:1-35"
  - "src/py/vertebra/cache/_keys.py:270-295"
  - "src/py/vertebra/cache/_prefix.py:1-28"
  - "src/py/vertebra/utils/serializers/__init__.py:29-108"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:119-156"
  - "src/py/vertebra/agent/mcp/_cache_index.py:1-20"
  - "src/py/vertebra/cli/ai/models.py:1-20"
  - "src/py/vertebra/extensions/alchemy/native.py:18-30"
files:
  - src/py/vertebra/cache/keys.py
  - src/py/vertebra/utils/serializers/__init__.py
  - src/rs/vertebra-py/src/msgspec_bridge.rs
  - src/py/vertebra/agent/mcp/_cache_index.py
  - src/py/vertebra/cli/ai/models.py
  - src/py/vertebra/extensions/alchemy/native.py
tests: []
estimated_loc: 115
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 3af315fb
sources:
  - id: ch04-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch04-support/spec.md"
    title: "Chapter 04 support packages specification"
  - id: cache-keys
    resource: "repo:src/py/vertebra/cache/_keys.py"
    title: "Cache key encoding and envelope helpers"
  - id: cache-prefix
    resource: "repo:src/py/vertebra/cache/_prefix.py"
    title: "Relative key-prefix helper"
  - id: serializers-init
    resource: "repo:src/py/vertebra/utils/serializers/__init__.py"
    title: "Serializers root package exports"
  - id: rust-msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs"
    title: "Rust msgspec bridge calling Python Pydantic helpers"
  - id: cache-index
    resource: "repo:src/py/vertebra/agent/mcp/_cache_index.py"
    title: "MCP cache index importing cache._async"
  - id: cli-ai-models
    resource: "repo:src/py/vertebra/cli/ai/models.py"
    title: "CLI AI models importing embeddings._models"
  - id: alchemy-native
    resource: "repo:src/py/vertebra/extensions/alchemy/native.py"
    title: "Alchemy plugin importing utils.serializers._schema"
tags:
  - python-layout
  - cache
  - serializers
  - pyo3-strings
  - verification
completed_at: 2026-12-15T04:48:12Z
blocked_reason: null
---

# `ch04:t02` — Merge `cache/keys.py`, update `serializers` and `msgspec_bridge`, switch external callers, and verify Chapter 04

## Objective & Scope Boundary

Hand-assemble `src/py/vertebra/cache/keys.py` from `cache/_keys.py`[^cache-keys] and `cache/_prefix.py`[^cache-prefix] and delete both source files. Add `resolve_uuid_utils_type` to `src/py/vertebra/utils/serializers/__init__.py`[^serializers-init], update the three `"vertebra.utils.serializers._pydantic"` strings in `src/rs/vertebra-py/src/msgspec_bridge.rs`[^rust-msgspec-bridge], and rebuild native extensions via `make dev`. Switch the three single outside callers (`agent/mcp/_cache_index.py`[^cache-index], `cli/ai/models.py`[^cli-ai-models], and `extensions/alchemy/native.py`[^alchemy-native]) to their package roots and merge duplicate imports with `ruff check --fix`. Confirm zero remaining old Chapter 04 paths and zero cross-directory underscore leaks via `rewrite_layout.py --check`, and pass the Chapter 04 verification suite[^ch04-spec].

## Bounded Read Manifest

- `src/py/vertebra/cache/_keys.py:1-35` and `src/py/vertebra/cache/_keys.py:270-295` — Imports, `__all__`, and trailing capped-reply helpers.
- `src/py/vertebra/cache/_prefix.py:1-28` — `resolve_relative_key_prefix` implementation and docstring.
- `src/py/vertebra/utils/serializers/__init__.py:29-108` — `_schema` imports, `__all__`, `_PYDANTIC_MODULE`, and `lazy_exports`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:119-156` — `is_pydantic_schema_type_py`, `get_pydantic_type_adapter_py`, and `get_pydantic_list_adapter_py`.
- `src/py/vertebra/agent/mcp/_cache_index.py:1-20`, `src/py/vertebra/cli/ai/models.py:1-20`, and `src/py/vertebra/extensions/alchemy/native.py:18-30` — Single outside callers switching to package roots.

## Symbol & Signature Contracts

- **`src/py/vertebra/cache/keys.py`**:
  - Combine `cache/_keys.py`[^cache-keys] first and `resolve_relative_key_prefix` from `cache/_prefix.py`[^cache-prefix] at the end (`from typing import Any` is already present in `_keys.py`).
  - Add `"resolve_relative_key_prefix"` to `__all__` in alphabetical order (`RUF022`, immediately after `"parse_url_scheme"`), preserving every name from both modules.
  - Delete `src/py/vertebra/cache/_keys.py` and `src/py/vertebra/cache/_prefix.py`.
- **`src/py/vertebra/utils/serializers/__init__.py`**[^serializers-init]:
  - Import `resolve_uuid_utils_type` in the `from vertebra.utils.serializers._schema import (...)` block and add `"resolve_uuid_utils_type"` to `__all__` in alphabetical order (between `"get_pydantic_type_adapter"` and `"schema_components"`).
  - Confirm `TYPE_CHECKING` and `_PYDANTIC_MODULE` reference `"vertebra.utils.serializers.pydantic"`.
- **`src/rs/vertebra-py/src/msgspec_bridge.rs`**[^rust-msgspec-bridge]:
  - Update lines 122, 135, and 149 from `py.import("vertebra.utils.serializers._pydantic")` to `py.import("vertebra.utils.serializers.pydantic")`.
  - Run `make dev` so the compiled `vertebra._vertebra` extension embeds the updated module path.
- **Single outside callers switched to package roots**:
  - `src/py/vertebra/agent/mcp/_cache_index.py`[^cache-index] line 11 (`if TYPE_CHECKING:`): `from vertebra.cache import AsyncCacheStore`.
  - `src/py/vertebra/cli/ai/models.py`[^cli-ai-models] line 14: `from vertebra.embeddings import ModelSpec, get_model_spec, list_model_specs`.
  - `src/py/vertebra/extensions/alchemy/native.py`[^alchemy-native] line 23: `from vertebra.utils.serializers import resolve_uuid_utils_type`.

## Edge Cases & Error Semantics

- **Alphabetical `__all__` (`RUF022`)**: Both `cache/keys.py` and `utils/serializers/__init__.py` enforce Ruff `RUF022`, so public names stay sorted after underscore names.
- **No behavior or signature change**: `resolve_relative_key_prefix` keeps its exact keyword-only `owns_store: bool` signature and Google docstring without inline `#` comments.
- **Extension rebuild required before pytest**: `test_dispatch_schema_converters.py` and `test_serializers.py` exercise `msgspec_bridge.rs` through `vertebra._vertebra`; `make dev` must run before pytest.
- **Import consolidation, depth check, and underscore-leak check**: Run `uv run --no-sync ruff check --fix src/py tools` to collapse duplicate `cache.keys` imports. Run `rewrite_layout.py --chapter ch04-support --check` to confirm zero old Chapter 04 paths, zero unaddressed `__file__`-relative depth changes, and zero cross-directory underscore leaks in finished packages (`server/`, `cli/`, `supervisor/`, `framework/`, `db/`, `storage/`, `cache/`, `testing/`, `embeddings/`, `utils/`, `build/`). Fix any leak exposed by a move in this chapter by dropping the underscore while keeping the stem (recorded in `move-map.json` and chapter notes), or record an open decision on a name clash.

## Public-Seam Test Blueprint

- Run `make dev`, verify `from vertebra.cache.keys import parse_url_scheme, resolve_relative_key_prefix` and `from vertebra.utils.serializers import resolve_uuid_utils_type` resolve at runtime, and run `src/py/tests/unit/test_import_boundaries.py` plus the unit test suites for `storage`, `cache`, `testing`, `embeddings`, `utils`, and `build`.

## Verification

```bash
make dev
uv run --no-sync ruff check --fix src/py tools
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch04-support --check
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/storage src/py/tests/unit/cache src/py/tests/unit/testing src/py/tests/unit/embeddings src/py/tests/unit/utils src/py/tests/unit/build -q --tb=short
```

## Acceptance Criteria

- `cache/_keys.py` and `cache/_prefix.py` are deleted and `cache/keys.py` preserves every name from both modules under Ruff `RUF022`.
- `vertebra.utils.serializers` exports `resolve_uuid_utils_type` and points `_PYDANTIC_MODULE` at `vertebra.utils.serializers.pydantic`.
- `msgspec_bridge.rs` uses `"vertebra.utils.serializers.pydantic"` at lines 122, 135, and 149 and `make dev` exits `0`.
- `agent/mcp/_cache_index.py`, `cli/ai/models.py`, and `extensions/alchemy/native.py` import from `vertebra.cache`, `vertebra.embeddings`, and `vertebra.utils.serializers` respectively.
- `rewrite_layout.py --chapter ch04-support --check` reports zero remaining old Chapter 04 paths and zero cross-directory underscore leaks in finished packages.
- `ruff check src/py tools`, `mypy src/py/vertebra tools`, and the Chapter 04 pytest command all exit `0`.

## Notes & Discoveries

- `make dev` runs before the Chapter 04 pytest command because `msgspec_bridge.rs` holds the serializer module name inside the compiled extension.
