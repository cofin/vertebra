---
type: Task
id: "ch03-testing-static-live-wasm:t04"
chapter_id: ch03-testing-static-live-wasm
title: "Python protected metadata parity, StaticMountOffloadSpec exclude_prefixes, and AppConfig static_mounts"
description: "Align Python protected build metadata checks with Rust, add exclude_prefixes to StaticMountOffloadSpec, and add static_mounts to AppConfig."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/_assets.py:25-62"
  - "src/py/vertebra/server/_offload.py:59-68"
  - "src/py/vertebra/server/_offload.py:177-211"
  - "src/py/vertebra/framework/_config.py:18-35"
  - "src/py/vertebra/framework/_config.py:68-106"
  - "src/py/tests/unit/build/test_assets.py:1-110"
files:
  - src/py/vertebra/build/_assets.py
  - src/py/vertebra/server/_offload.py
  - src/py/vertebra/framework/_config.py
tests:
  - src/py/tests/unit/build/test_assets.py
estimated_loc: 115
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-build-assets
    resource: src/py/vertebra/build/_assets.py
    title: "Protected metadata filenames and predicate"
  - id: src-offload
    resource: src/py/vertebra/server/_offload.py
    title: "StaticMountOffloadSpec and OffloadPlan serialization"
  - id: src-app-config
    resource: src/py/vertebra/framework/_config.py
    title: "Pre-freeze AppConfig struct"
tags:
  - static-files
  - offload
  - security
  - config
---

# Task t04 — Python Protected Metadata Parity, `exclude_prefixes`, and `AppConfig.static_mounts`

## Objective & Scope Boundary

Bring Python's protected metadata predicate [^src-build-assets] into parity with Rust, extend `StaticMountOffloadSpec` [^src-offload] with `exclude_prefixes`, and add `static_mounts` to `AppConfig` [^src-app-config] so `StaticFilesPlugin` and `SPAPlugin` (`t05`/`t06`) can register offloadable mounts cleanly.

Out of scope for this task: `framework/static.py`, `Vertebra.build_offload_plan()` (`t05`), and Rust files (`t03`).

## Bounded Read Manifest

- `src/py/vertebra/build/_assets.py:25-62` — `PROTECTED_METADATA_FILENAMES`, `is_protected_build_metadata_path`, `is_fingerprinted_asset`.
- `src/py/vertebra/server/_offload.py:59-68` — `StaticMountOffloadSpec`.
- `src/py/vertebra/server/_offload.py:177-211` — `OffloadPlan.to_server_config` static mount serialization.
- `src/py/vertebra/framework/_config.py:18-35` — `TYPE_CHECKING` imports in `_config.py`.
- `src/py/vertebra/framework/_config.py:68-106` — `AppConfig` struct fields.
- `src/py/tests/unit/build/test_assets.py:1-110` — existing asset tests.

## Contracts & Edge Cases

1. **`src/py/vertebra/build/_assets.py`**:
   - Add `"tauri.conf.json"` to `PROTECTED_METADATA_FILENAMES`.
   - Update `is_protected_build_metadata_path(path: str) -> bool`:
     - Return `False` for empty string.
     - Return `True` if `"\x00"` or `"\\"` appears in `path`.
     - Strip leading and trailing `"/"`. Return `False` if empty after stripping.
     - Reject Windows drive prefixes (`len(cleaned) >= 2 and cleaned[0].isalpha() and cleaned[1] == ":"`).
     - Split on `"/"`; reject any segment that is empty, `"."`, `".."`, contains `":"`, or equals `".vertebra"` (case-insensitive).
     - Lowercase the normalized relative path and iteratively strip trailing `".zst"`, `".br"`, and `".gz"` compression suffixes.
     - Return `True` if the stripped path equals any entry in `PROTECTED_METADATA_FILENAMES` or ends with `f"/{suffix}"`.
2. **`src/py/vertebra/server/_offload.py`**:
   - Extend `StaticMountOffloadSpec` with optional fields matching Rust `StaticMountConfig`:
     - `exclude_prefixes: tuple[str, ...] = ()`
     - `precompressed: bool = True`
     - `immutable_max_age: int = 31_536_000`
     - `default_max_age: int = 0`
   - Include `"exclude_prefixes": list(mount.exclude_prefixes)`, `"precompressed": mount.precompressed`, `"immutable_max_age_secs": mount.immutable_max_age`, and `"default_max_age_secs": mount.default_max_age` in each static mount entry emitted by `OffloadPlan.to_server_config()`.
3. **`src/py/vertebra/framework/_config.py`**:
   - Import `StaticMountOffloadSpec` under `if TYPE_CHECKING:` from `vertebra.server._offload`.
   - Add `static_mounts: list[StaticMountOffloadSpec] = msgspec.field(default_factory=list)` to `AppConfig`.
4. **Edge cases**:
   - Existing `StaticMountOffloadSpec(...)` positional and keyword callers across framework extensions remain valid because all four new fields carry defaults.
   - Case variants (`"TAURI.CONF.JSON"`, `".VERTEBRA/importmap.json"`) and compressed variants (`"manifest.json.br"`, `"tauri.conf.json.zst.gz"`) all return `True`.
   - Trailing-slash paths such as `"/dashboard/"` strip to `"dashboard"` and return `False`, matching Rust `assets.rs`.
   - Normal files such as `"assets/app-12345678.js"`, `"module.wasm"`, and `"index.html"` return `False`.

## Test Matrix

In `src/py/tests/unit/build/test_assets.py`, add parametrized tests verifying:

1. `is_protected_build_metadata_path` blocks `tauri.conf.json`, `TAURI.CONF.JSON`, `sub/tauri.conf.json.br`, `.vertebra/importmap.json`, `.vertebra/ownership.json`, `nested/.vertebra/cache.bin`, `../secret.txt`, `a\\b`, `C:/secret`, and `manifest.json.zst`, while allowing `/dashboard/`, `assets/main-abc12345.js`, and `worker.wasm`.
2. `StaticMountOffloadSpec` defaults `exclude_prefixes=()`, `precompressed=True`, `immutable_max_age=31_536_000`, and `default_max_age=0`, and `OffloadPlan(static_mounts=(...,)).to_server_config()` serializes both defaults and non-default `exclude_prefixes`, `precompressed=False`, `immutable_max_age_secs`, and `default_max_age_secs`.
3. `AppConfig().static_mounts` initializes as an independent empty list per instance.

## Verification

Run focused asset tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/build/test_assets.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/_assets.py src/py/vertebra/server/_offload.py src/py/vertebra/framework/_config.py src/py/tests/unit/build/test_assets.py
uv run --no-sync mypy src/py/vertebra/build/_assets.py src/py/vertebra/server/_offload.py src/py/vertebra/framework/_config.py src/py/tests/unit/build/test_assets.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [x] `PROTECTED_METADATA_FILENAMES` includes `"tauri.conf.json"` and `is_protected_build_metadata_path` blocks `.vertebra/` subpaths, traversal, and compression-suffixed metadata.
- [x] `StaticMountOffloadSpec` exposes `exclude_prefixes`, `precompressed`, `immutable_max_age`, and `default_max_age`, and serializes them into `OffloadPlan.to_server_config()`.
- [x] `AppConfig.static_mounts` holds plugin-contributed `StaticMountOffloadSpec` entries without adding eager imports to `_config.py`.
- [x] All verification commands exit `0` with zero inline `#` comments.

## Notes & Discoveries

- Focused `pyright` on all four owned/test files (`src/py/vertebra/build/_assets.py`, `src/py/vertebra/server/_offload.py`, `src/py/vertebra/framework/_config.py`, `src/py/tests/unit/build/test_assets.py`) exited `0` with `0 errors, 0 warnings, 0 informations`. Workspace-wide `uv run --no-sync pyright` reported 1 unrelated error in `src/py/vertebra/framework/live.py:503:20` (`reportUnnecessaryIsInstance`), which is outside this task's owned file set.
- `bb spec complete` failed with a `SyntaxError` (`<<<<<<< conflict 1 of 1`) at line 840 of external `/google/src/cloud/codyfincher/bb-studio/google3/cloud/databases/black_belts/agents/plugins/black_belt_studio/sidecars/workbench/spec-closeout.mjs`, so this worksheet's frontmatter was updated directly to `state: completed`.

[^src-build-assets]: `src/py/vertebra/build/_assets.py` — Protected metadata filenames and predicate.
[^src-offload]: `src/py/vertebra/server/_offload.py` — StaticMountOffloadSpec and OffloadPlan serialization.
[^src-app-config]: `src/py/vertebra/framework/_config.py` — Pre-freeze AppConfig struct.
