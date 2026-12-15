---
type: Task
id: "ch04:t01"
chapter_id: ch04-support
title: "Append Chapter 04 move map, flatten storage/_store, fix storage siblings, and update wheel sentinel"
description: "Append all 24 Chapter 04 rows to the move map, run the AST rewrite script, delete storage/_store/__init__.py, update storage/{__init__,_sync,_async,signing,streaming}.py, and update verify_wheels.py core_sentinel."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/storage/__init__.py:1-69"
  - "src/py/vertebra/storage/_store/__init__.py:1-58"
  - "src/py/vertebra/storage/_store/sync.py:1-25"
  - "src/py/vertebra/storage/_store/sync.py:88-105"
  - "src/py/vertebra/storage/_store/async_store.py:1-25"
  - "src/py/vertebra/storage/_store/async_store.py:92-110"
  - "src/py/vertebra/storage/_signing.py:10-30"
  - "src/py/vertebra/storage/_streaming.py:1-20"
  - "tools/scripts/verify_wheels.py:108-131"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
  - src/py/vertebra/storage/__init__.py
  - src/py/vertebra/storage/_sync.py
  - src/py/vertebra/storage/_async.py
  - src/py/vertebra/storage/signing.py
  - src/py/vertebra/storage/streaming.py
  - tools/scripts/verify_wheels.py
tests: []
estimated_loc: 185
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
  - id: storage-init
    resource: "repo:src/py/vertebra/storage/__init__.py"
    title: "Storage root package exports"
  - id: storage-store-init
    resource: "repo:src/py/vertebra/storage/_store/__init__.py"
    title: "Legacy storage._store facade"
  - id: storage-sync
    resource: "repo:src/py/vertebra/storage/_store/sync.py"
    title: "Synchronous object store facade"
  - id: storage-async
    resource: "repo:src/py/vertebra/storage/_store/async_store.py"
    title: "Asynchronous object store facade"
  - id: storage-signing
    resource: "repo:src/py/vertebra/storage/_signing.py"
    title: "Object store presigner module"
  - id: storage-streaming
    resource: "repo:src/py/vertebra/storage/_streaming.py"
    title: "HTTP range streaming response module"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py"
    title: "Wheel isolation verification script"
tags:
  - python-layout
  - storage
  - move-map
completed_at: 2026-12-15T04:48:12Z
blocked_reason: null
---

# `ch04:t01` — Append Chapter 04 move map, flatten `storage/_store`, fix storage siblings, and update wheel sentinel

## Objective & Scope Boundary

Append all 24 `ch04-support` per-file rows from the Chapter 04 spec[^ch04-spec] to the Chapter 01 move map, then run the AST rewrite script to move files and rewrite callers across `src/`, `tools/`, `docs/`, `.agents/`, `.github/`, and `pyproject.toml`. Remove `src/py/vertebra/storage/_store/__init__.py`[^storage-store-init], update `src/py/vertebra/storage/__init__.py`[^storage-init], `src/py/vertebra/storage/_sync.py`[^storage-sync], `src/py/vertebra/storage/_async.py`[^storage-async], `src/py/vertebra/storage/signing.py`[^storage-signing], and `src/py/vertebra/storage/streaming.py`[^storage-streaming], and update `core_sentinel` in `tools/scripts/verify_wheels.py`[^verify-wheels] so `storage/` passes Ruff, strict Mypy, and `tests/unit/storage` immediately. Leave `cache/keys.py`, `utils/serializers/__init__.py`, `msgspec_bridge.rs`, and single-caller switches to `ch04:t02`.

## Bounded Read Manifest

- `src/py/vertebra/storage/__init__.py:1-69` — Current root re-exports from `vertebra.storage._store`.
- `src/py/vertebra/storage/_store/__init__.py:1-58` — Every name re-exported by `_store`.
- `src/py/vertebra/storage/_store/sync.py:1-25` and `src/py/vertebra/storage/_store/sync.py:88-105` — `_arrow`/`_store` imports and `to_async()`.
- `src/py/vertebra/storage/_store/async_store.py:1-25` and `src/py/vertebra/storage/_store/async_store.py:92-110` — `_arrow`/`_store` imports and `to_sync()`.
- `src/py/vertebra/storage/_signing.py:10-30` — Config imports and `TYPE_CHECKING` import of `_BaseObjectStore`.
- `src/py/vertebra/storage/_streaming.py:1-20` — Top-level import of `AsyncObjectStore`, `ObjectMeta`, and `SyncObjectStore`.
- `tools/scripts/verify_wheels.py:108-131` — `COMPANION_SPECS["storage"]` entry referencing `core_sentinel="vertebra/storage/_store/__init__.py"`.

## Symbol & Signature Contracts

- **Authoritative Chapter 04 move-map rows**:
  - `storage/` (`8` `"move"` + `1` `"merge"`): `storage._store.sync` -> `storage._sync`, `storage._store.async_store` -> `storage._async`, `storage._store.base` -> `storage._common`, `storage._store` -> `storage` (`kind: "merge"`), `storage._config` -> `storage.config`, `storage._files` -> `storage.files`, `storage._signing` -> `storage.signing`, `storage._streaming` -> `storage.streaming`, `storage._arrow` -> `storage.arrow`.
  - `testing/` (`1` `"move"`): `testing._base` -> `testing._common`.
  - `cache/` (`1` `"move"` + `2` `"merge"`): `cache._backends` -> `cache.backends`, `cache._keys` -> `cache.keys` (`kind: "merge"`), `cache._prefix` -> `cache.keys` (`kind: "merge"`).
  - `utils/serializers/` (`1` `"move"`): `utils.serializers._pydantic` -> `utils.serializers.pydantic`.
  - `build/` (`10` `"move"`): `build._assets` -> `build.assets`, `build._config` -> `build.config`, `build._executor` -> `build.executor`, `build._import_map` -> `build.import_map`, `build._npm` -> `build.npm`, `build._typecheck` -> `build.typecheck`, `build._test_runner` -> `build.testrunner`, `build.codegen._metadata` -> `build.codegen.metadata`, `build.codegen._typescript` -> `build.codegen.typescript`, `build.codegen._watch` -> `build.codegen.watch`.
- **`src/py/vertebra/storage/_store/__init__.py`**:
  - Delete `storage/_store/__init__.py` and remove the empty `storage/_store/` directory after `git mv` moves `base.py`, `sync.py`, and `async_store.py`.
- **`src/py/vertebra/storage/__init__.py`**[^storage-init]:
  - Replace `from vertebra.storage._store import (...)` with direct imports from:
    - `vertebra._vertebra` (`AsyncGcpIdTokenCache`, `AsyncGcpTokenCache`, `GcpIdTokenSnapshot`, `GcpTokenSnapshot`, `SyncGcpIdTokenCache`, `SyncGcpTokenCache`)
    - `vertebra.typing` (`IntegrityError`, `PreconditionError`)
    - `vertebra.storage.config` (`ArtifactReference`, `AzureConfig`, `GCSConfig`, `HTTPConfig`, `LocalConfig`, `MemoryConfig`, `OCIConfig`, `ObjectMeta`, `PutResult`, `R2Config`, `S3Config`, `StorageConfig`)
    - `vertebra.storage.files` (`AsyncReadableFile`, `AsyncWritableFile`, `SyncReadableFile`, `SyncWritableFile`)
    - `vertebra.storage._async` (`AsyncObjectStore`)
    - `vertebra.storage._sync` (`SyncObjectStore`)
  - Import `_async` and `_sync` before `vertebra.storage.streaming`, and preserve every name in `__all__`.
- **`src/py/vertebra/storage/_sync.py`**[^storage-sync] & **`src/py/vertebra/storage/_async.py`**[^storage-async]:
  - Replace `from vertebra.storage import _arrow, _store` with `import vertebra.storage as _storage` and `from vertebra.storage import arrow` (updating `_arrow.*` calls to `arrow.*`).
  - Add `from vertebra.storage._async import AsyncObjectStore` under `if TYPE_CHECKING:` in `_sync.py` (`def to_async(self) -> "AsyncObjectStore": return _storage.AsyncObjectStore(...)`), and the mirror `from vertebra.storage._sync import SyncObjectStore` in `_async.py` (`def to_sync(self) -> "SyncObjectStore": return _storage.SyncObjectStore(...)`).
- **`src/py/vertebra/storage/signing.py`**[^storage-signing]:
  - Update the `if TYPE_CHECKING:` import from `vertebra.storage` (rewritten from `_store`) to `from vertebra.storage._common import _BaseObjectStore`, because `_BaseObjectStore` is not exported from `vertebra.storage`.
- **`src/py/vertebra/storage/streaming.py`**[^storage-streaming]:
  - Replace the top-level `from vertebra.storage import AsyncObjectStore, ObjectMeta, SyncObjectStore` with direct sibling imports (`from vertebra.storage._async import AsyncObjectStore`, `from vertebra.storage._sync import SyncObjectStore`, and `from vertebra.storage.config import ObjectMeta`) so `import vertebra.storage` never reads an unpopulated root attribute during package initialization.
- **`tools/scripts/verify_wheels.py`**[^verify-wheels]:
  - Update line 115 from `core_sentinel="vertebra/storage/_store/__init__.py"` to `core_sentinel="vertebra/storage/_sync.py"`.

## Edge Cases & Error Semantics

- **AST rewrites of `from <pkg> import _mod as alias`**: Confirm the rewrite pass preserves alias bindings such as `from vertebra.utils.serializers import _pydantic as _pydantic_mod` in `src/py/tests/unit/utils/test_serializers.py:65` by rewriting `_pydantic` to `pydantic`.
- **`storage._store` merge row**: Keep `vertebra.storage._store` -> `vertebra.storage` as `kind: "merge"` in `move-map.json` so `--apply` rewrites `docs/reference/storage/{io,stores}.md` and `cache/_{async,backends,sync}.py` without attempting to overwrite `storage/__init__.py`.
- **No `PLC0415` inside `to_async`/`to_sync`**: Top-level `import vertebra.storage as _storage` avoids inline imports inside methods and prevents a circular top-level import between `_sync.py` and `_async.py`.

## Public-Seam Test Blueprint

- Dry-run the Chapter 01 AST rewrite script on `ch04-support` first, apply moves and rewrites, verify `storage/__init__.py` exposes every name in `__all__`, and run `ruff check`, strict `mypy`, `test_import_boundaries.py`, and `src/py/tests/unit/storage` across `storage/` and `tools/scripts/verify_wheels.py`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/storage tools/scripts/verify_wheels.py
uv run --no-sync mypy src/py/vertebra/storage tools/scripts/verify_wheels.py
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/storage -q --tb=short
```

## Acceptance Criteria

- All 24 Chapter 04 rows are recorded in the move map and applied via the Chapter 01 AST rewrite script.
- `src/py/vertebra/storage/_store/` is deleted and all 21 whole-file moves (`storage/`, `testing/`, `cache/backends.py`, `utils/serializers/pydantic.py`, `build/`) sit at their target paths.
- `storage/signing.py` imports `_BaseObjectStore` from `vertebra.storage._common`, `storage/streaming.py` imports from sibling modules directly, and `tools/scripts/verify_wheels.py` uses `"vertebra/storage/_sync.py"`.
- `src/py/vertebra/storage/__init__.py` preserves every name in `__all__`, and Ruff, strict Mypy, `test_import_boundaries.py`, and `src/py/tests/unit/storage` exit `0`.

## Notes & Discoveries

- `cache/_keys.py` and `cache/_prefix.py` remain on disk until `ch04:t02` hand-assembles `cache/keys.py` and deletes the two source files.
