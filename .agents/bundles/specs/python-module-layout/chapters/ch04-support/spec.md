---
type: Spec
kind: Spec
parent_prd: null
parent_flow: python-module-layout
chapter_id: ch04-support
title: "Chapter 04: Support Packages & Rust msgspec Bridge"
description: "Flatten storage/_store/ into storage/{_sync,_async,_common}.py, remove underscore leaks in storage/, testing/, cache/, utils/serializers/, and build/, merge cache/keys.py, update msgspec_bridge.rs with make dev, and switch single external callers to package roots."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch03-data
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: c2662fbd
created_at: "2026-12-15T01:50:01Z"
tags:
  - python-layout
  - storage
  - cache
  - build
  - pyo3-strings
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/spec.md"
    title: "Python package layout reorganization root specification"
  - id: storage-init
    resource: "repo:src/py/vertebra/storage/__init__.py"
    title: "Storage root package exports"
  - id: storage-store-init
    resource: "repo:src/py/vertebra/storage/_store/__init__.py"
    title: "Legacy storage._store facade removed in Chapter 04"
  - id: storage-sync
    resource: "repo:src/py/vertebra/storage/_store/sync.py"
    title: "Synchronous object store moving to storage/_sync.py"
  - id: storage-async
    resource: "repo:src/py/vertebra/storage/_store/async_store.py"
    title: "Asynchronous object store moving to storage/_async.py"
  - id: storage-signing
    resource: "repo:src/py/vertebra/storage/_signing.py"
    title: "Presigned URL configuration and signer moving to storage/signing.py"
  - id: storage-streaming
    resource: "repo:src/py/vertebra/storage/_streaming.py"
    title: "Range streaming response moving to storage/streaming.py"
  - id: cache-keys
    resource: "repo:src/py/vertebra/cache/_keys.py"
    title: "Cache key, URL, and envelope helpers merged into cache/keys.py"
  - id: cache-prefix
    resource: "repo:src/py/vertebra/cache/_prefix.py"
    title: "Relative key-prefix helper folded into cache/keys.py"
  - id: serializers-init
    resource: "repo:src/py/vertebra/utils/serializers/__init__.py"
    title: "Serializers root lazy-export table"
  - id: rust-msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs"
    title: "Rust msgspec bridge importing vertebra.utils.serializers._pydantic"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py"
    title: "Wheel payload isolation checks referencing storage._store"
  - id: cache-index
    resource: "repo:src/py/vertebra/agent/mcp/_cache_index.py"
    title: "MCP cache index caller switching from cache._async to vertebra.cache"
  - id: cli-ai-models
    resource: "repo:src/py/vertebra/cli/ai/models.py"
    title: "CLI model command switching from embeddings._models to vertebra.embeddings"
  - id: alchemy-native
    resource: "repo:src/py/vertebra/extensions/alchemy/native.py"
    title: "Alchemy plugin switching from utils.serializers._schema to vertebra.utils.serializers"
---

# Chapter 04: Support Packages & Rust `msgspec` Bridge

<!-- truth: start -->
- Chapter 04 runs sequentially after `ch03-data`, appends all 24 `storage/`, `testing/`, `cache/`, `utils/serializers/`, and `build/` entries to the Chapter 01 move map, and runs the Chapter 01 AST rewrite script across `src/`, `tools/`, `docs/`, `.agents/`, `.github/`, and `pyproject.toml`.
- `storage/_store/{sync,async_store,base}.py` flatten into `storage/{_sync,_async,_common}.py`, `storage/_store/__init__.py` is deleted, `vertebra.storage` becomes the sole storage export root, `storage/{_config,_files,_signing,_streaming,_arrow}.py` lose their leading underscores, and `tools/scripts/verify_wheels.py` updates `core_sentinel` to `vertebra/storage/_sync.py`.
- `testing/_base.py` renames to `testing/_common.py`, `cache/_backends.py` renames to `cache/backends.py`, `cache/_keys.py` and `cache/_prefix.py` merge into `cache/keys.py`, `utils/serializers/_pydantic.py` renames to `utils/serializers/pydantic.py` alongside `src/rs/vertebra-py/src/msgspec_bridge.rs` (rebuilt with `make dev`), and ten `build/` and `build/codegen/` modules lose their leading underscores (`build/_test_runner.py` -> `build/testrunner.py`).
- Single outside callers (`agent.mcp._cache_index`, `cli.ai.models`, `extensions.alchemy.native`) switch to package roots (`vertebra.cache`, `vertebra.embeddings`, `vertebra.utils.serializers` with `resolve_uuid_utils_type` added to `vertebra.utils.serializers.__all__`).
- Chapter 04 ends with zero remaining old paths reported by the rewrite script and green `make dev`, `ruff check`, `mypy`, `test_import_boundaries.py`, and unit tests across `storage`, `cache`, `testing`, `embeddings`, `utils`, and `build`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

`ch04-support` executes Requirement `R5` and the Chapter 04 verification checks of `R10` from the root specification[^root-spec]. Across the six support packages (`storage/`, `cache/`, `testing/`, `embeddings/`, `utils/`, `build/`), every source path in the approved layout plan was checked against the working tree and confirmed present.

Today `storage/` exposes two re-export roots (`vertebra.storage`[^storage-init] and `vertebra.storage._store`[^storage-store-init]) and names its sync/async/base split `sync.py`, `async_store.py`, and `base.py` instead of the repository's reserved `_sync.py`, `_async.py`, and `_common.py` names. `testing/_base.py` also uses `_base.py` rather than `_common.py`, `cache/_prefix.py` sits alone as a 28-line fragment[^cache-prefix], `utils/serializers/_pydantic.py` is imported across directories and by Rust `msgspec_bridge.rs`[^rust-msgspec-bridge], and ten `build/` and `build/codegen/` modules plus five `storage/` modules use leading underscores despite external callers.

Directory-private modules (`storage/_secrets.py`, `cache/_types.py`, `cache/_memory.py`, `cache/_sync.py`, `cache/_async.py`, `testing/_*.py` aside from `_base.py`, `embeddings/_*.py`, `utils/serializers/{_json,_msgpack,_numpy,_schema,_zero_copy}.py`, `build/{_bundler,_orchestrator,_vite}.py`, `build/codegen/{_emitter,_extractor,_ir,_json_schema,_manifest}.py`, and `build/packaging/_onefile_extract.py`) remain at their current paths.

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

| Option | Module Depth | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| Flatten `storage/_store/` into `storage/{_sync,_async,_common}.py`, merge `cache/keys.py`, rename cross-directory underscore files, and route single callers through package roots[^storage-init][^cache-keys] | High: eliminates duplicate `storage._store` facade, aligns execution splits on `_sync`/`_async`/`_common`, and exports `resolve_uuid_utils_type` on `vertebra.utils.serializers`[^serializers-init] | Mechanical move map + AST rewrite across callers and docs, plus 3 Rust string sites[^rust-msgspec-bridge], `verify_wheels.py`[^verify-wheels], and 3 single callers | 1 deleted facade, 1 merged `cache/keys.py`, 21 whole-file renames, 0 shims | Selected |
| Keep `storage/_store/` as a subpackage with `_sync.py`/`_async.py`/`_common.py` and keep `cache/_prefix.py` separate | Medium: preserves nested `storage/_store` package directory alongside top-level `storage` root and retains 28-line fragment | Avoids removing `storage/_store/__init__.py`, but still requires rewriting every `storage._store` reference once `_store` is renamed | +2 extra package/fragment files | Rejected |
| Expose `cache._async`, `embeddings._models`, and `utils.serializers._schema` via public module renames instead of root exports | Low: converts internal implementation modules into public import paths for a single external caller each | Adds 3 public module surfaces for 1 import site each instead of reusing existing package roots | +3 public module surfaces | Rejected |

### Concrete Contracts

- **Move map, `storage/` consolidation & wheel isolation check (`ch04:t01`)**:
  - Append all 24 Chapter 04 per-file entries to the Chapter 01 move map before running the AST rewrite script:
    - `storage/`: `storage._store.sync` -> `storage._sync`, `storage._store.async_store` -> `storage._async`, `storage._store.base` -> `storage._common`, `storage._store` -> `storage` (mapped as `"merge"` so `storage/_store/__init__.py` is deleted rather than moved over `storage/__init__.py`), `storage._config` -> `storage.config`, `storage._files` -> `storage.files`, `storage._signing` -> `storage.signing`, `storage._streaming` -> `storage.streaming`, `storage._arrow` -> `storage.arrow`.
    - `testing/`: `testing._base` -> `testing._common`.
    - `cache/`: `cache._backends` -> `cache.backends`, `cache._keys` -> `cache.keys` (`"merge"`), `cache._prefix` -> `cache.keys` (`"merge"`).
    - `utils/serializers/`: `utils.serializers._pydantic` -> `utils.serializers.pydantic`.
    - `build/`: `build._assets` -> `build.assets`, `build._config` -> `build.config`, `build._executor` -> `build.executor`, `build._import_map` -> `build.import_map`, `build._npm` -> `build.npm`, `build._typecheck` -> `build.typecheck`, `build._test_runner` -> `build.testrunner`, `build.codegen._metadata` -> `build.codegen.metadata`, `build.codegen._typescript` -> `build.codegen.typescript`, `build.codegen._watch` -> `build.codegen.watch`.
  - Delete `src/py/vertebra/storage/_store/__init__.py`[^storage-store-init] and remove the empty `_store/` directory.
  - Update `src/py/vertebra/storage/__init__.py`[^storage-init] to import every name directly from `vertebra._vertebra`, `vertebra.typing`, `vertebra.storage.config`, `vertebra.storage.files`, `vertebra.storage._async`, and `vertebra.storage._sync`, ordering `_async` and `_sync` before `streaming`.
  - Update `src/py/vertebra/storage/_sync.py`[^storage-sync] and `src/py/vertebra/storage/_async.py`[^storage-async] to import `arrow` from `vertebra.storage`, `import vertebra.storage as _storage` at top level for `to_async()` and `to_sync()`, and import the peer store class under `if TYPE_CHECKING:`.
  - Update `src/py/vertebra/storage/signing.py`[^storage-signing] (`if TYPE_CHECKING: from vertebra.storage._common import _BaseObjectStore`, since `_BaseObjectStore` is not exported from `vertebra.storage`) and `src/py/vertebra/storage/streaming.py`[^storage-streaming] (direct imports from `vertebra.storage._async`, `vertebra.storage._sync`, and `vertebra.storage.config`).
  - Update `tools/scripts/verify_wheels.py`[^verify-wheels] line 115 (`COMPANION_SPECS["storage"].core_sentinel`) from `"vertebra/storage/_store/__init__.py"` to `"vertebra/storage/_sync.py"`.
- **Merged `cache/keys.py`, `serializers/__init__.py`, `msgspec_bridge.rs`, external callers & verification (`ch04:t02`)**:
  - Hand-assemble `src/py/vertebra/cache/keys.py` from `cache/_keys.py`[^cache-keys] followed by `resolve_relative_key_prefix` from `cache/_prefix.py`[^cache-prefix], add `"resolve_relative_key_prefix"` to `__all__` in alphabetical order per Ruff `RUF022`, and delete `cache/_keys.py` and `cache/_prefix.py`.
  - Update `src/py/vertebra/utils/serializers/__init__.py`[^serializers-init] to import and export `resolve_uuid_utils_type` from `vertebra.utils.serializers._schema` (in alphabetical order in `__all__`) and point `TYPE_CHECKING` and `_PYDANTIC_MODULE` at `vertebra.utils.serializers.pydantic`.
  - Update `src/rs/vertebra-py/src/msgspec_bridge.rs`[^rust-msgspec-bridge] lines 122, 135, and 149 from `"vertebra.utils.serializers._pydantic"` to `"vertebra.utils.serializers.pydantic"` and rebuild extensions via `make dev`.
  - Update `src/py/vertebra/agent/mcp/_cache_index.py`[^cache-index] line 11 (`from vertebra.cache import AsyncCacheStore`), `src/py/vertebra/cli/ai/models.py`[^cli-ai-models] line 14 (`from vertebra.embeddings import ModelSpec, get_model_spec, list_model_specs`), and `src/py/vertebra/extensions/alchemy/native.py`[^alchemy-native] line 23 (`from vertebra.utils.serializers import resolve_uuid_utils_type`).
  - Run `uv run --no-sync ruff check --fix src/py tools` to merge duplicate `cache.keys` imports, run `rewrite_layout.py --chapter ch04-support --check` (zero remaining old paths, `__file__`-relative depth check, and zero cross-directory underscore leaks in finished packages), and run Ruff, Mypy, `test_import_boundaries.py`, and all touched unit test suites.

### Non-Goals

- Renaming directory-private modules (`storage/_secrets.py`, `cache/_types.py`, `cache/_memory.py`, `cache/_sync.py`, `cache/_async.py`, `embeddings/_*.py`, `utils/serializers/{_json,_msgpack,_numpy,_schema,_zero_copy}.py`, `build/{_bundler,_orchestrator,_vite}.py`, `build/codegen/{_emitter,_extractor,_ir,_json_schema,_manifest}.py`, `build/packaging/_onefile_extract.py`).
- Modifying `extensions/` or `agent/` beyond `extensions/alchemy/native.py` and `agent/mcp/_cache_index.py` (`ch05-extensions-agent` owns `extensions/` and `agent/` reorganization).
- Creating compatibility aliases, re-export shims, or new test files.

### Failure Modes

- **Storage initialization order cycle**: `storage/__init__.py` imports `streaming` while `streaming` imports `SyncObjectStore` and `AsyncObjectStore` at runtime -> avoided by importing `_async` and `_sync` before `streaming` in `storage/__init__.py` and importing from `storage._async`, `storage._sync`, and `storage.config` inside `storage/streaming.py`.
- **`_BaseObjectStore` missing from root**: `storage/signing.py` imports `_BaseObjectStore` under `TYPE_CHECKING`, which is absent from `vertebra.storage` once `storage._store` is deleted -> avoided by importing `_BaseObjectStore` from `vertebra.storage._common`.
- **Mutual `to_async`/`to_sync` cycle & `PLC0415`**: `_sync.py` and `_async.py` cannot import each other at top level without cycling, and Ruff `PLC0415` forbids inline function imports -> avoided by top-level `import vertebra.storage as _storage` plus `if TYPE_CHECKING:` sibling imports.
- **Stale Rust `msgspec_bridge.rs` import**: `get_pydantic_type_adapter` calls from Rust fail at runtime with `ModuleNotFoundError` unless `make dev` runs after editing `msgspec_bridge.rs`.
- **Unsorted `__all__` in `cache/keys.py` or `utils/serializers/__init__.py`**: Ruff `RUF022` fails unless newly added exports keep alphabetical order.

## 3. Documentation & OKF Knowledge Plan

| Artifact | Action | Purpose | Owning Task |
| --- | --- | --- | --- |
| `docs/reference/storage/{io,stores}.md` & `docs/reference/build-and-wasm/{build,codegen}.md` | Automated rewrite | Rewrite `storage._store.*` to `vertebra.storage.*` and update moved `storage` and `build` directives via the Chapter 01 AST rewrite script | `ch04:t01` |
| `.agents/bundles/knowledge/**` | Automated rewrite | Update `storage/_store`, `testing/_base`, `utils/serializers/_pydantic`, and `build/_assets` citations via the Chapter 01 AST rewrite script (`ch06:t02` and `ch06:t03` author final changelog and layout updates) | `ch04:t01` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests | Verification |
| --- | --- | --- | --- |
| `R5` Move map rows, AST rewrite, delete `storage/_store`, update `storage` root, `_sync`/`_async`, `signing`/`streaming`, and `verify_wheels.py` sentinel | `ch04:t01` | `move-map.json`, `storage/{__init__,_sync,_async,signing,streaming}.py`, `tools/scripts/verify_wheels.py` | `ruff check`, `mypy`, `test_import_boundaries.py`, and `tests/unit/storage` |
| `R5`, `R10` Merge `cache/keys.py`, export `resolve_uuid_utils_type`, edit `msgspec_bridge.rs`, run `make dev`, switch outside callers, and pass Chapter 04 verification | `ch04:t02` | `cache/keys.py`, `utils/serializers/__init__.py`, `msgspec_bridge.rs`, `agent/mcp/_cache_index.py`, `cli/ai/models.py`, `extensions/alchemy/native.py` | `make dev`, zero old paths, `ruff check src/py tools`, `mypy src/py/vertebra tools`, `test_import_boundaries.py`, and unit suites for `storage`, `cache`, `testing`, `embeddings`, `utils`, `build` |

## 5. Implementation Plan

- [x] [3af315f] `ch04:t01` — Append Chapter 04 move-map rows, run AST rewrite, delete `storage/_store/__init__.py`, update `storage/{__init__,_sync,_async,signing,streaming}.py`, and update `tools/scripts/verify_wheels.py` sentinel (`tasks/t01-move-map-and-storage-root.md`)
- [x] [3af315f] `ch04:t02` — Merge `cache/keys.py`, update `utils/serializers/__init__.py` exports, update `msgspec_bridge.rs`, rebuild with `make dev`, switch single outside callers to package roots, verify zero old paths, and pass Chapter 04 checks (`tasks/t02-cache-serializers-callers-and-verify.md`)

### Chapter Verification

```bash
make dev
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch04-support --check
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/storage src/py/tests/unit/cache src/py/tests/unit/testing src/py/tests/unit/embeddings src/py/tests/unit/utils src/py/tests/unit/build -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 04 (`ch04-support`) is `state: planned`, waiting on `ch03-data`. Both sequential tasks (`ch04:t01` -> `ch04:t02`) are ready for single-worker execution on `feat/dunder-stuff`.
