# Python Package Layout Reorganization Chapters

Chapter catalog for [`python-module-layout`](../spec.md). Organizes the single-PR `src/py/vertebra` reorganization on `feat/dunder-stuff` into six sequential chapters executed by one worker so the shared AST rewrite script updates tests, docs, `pyproject.toml`, and `.agents/` after every chapter without leaving stale import paths.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| [`ch01-server`](ch01-server/spec.md) | Move Map, AST Rewrite Script, `server/`, `cli/`, `supervisor/` & Rust Strings | — | complete | completed |
| [`ch02-framework`](ch02-framework/spec.md) | `framework/` Domain Subpackages & Leak Cleanup | `ch01-server` | complete | completed |
| [`ch03-data`](ch03-data/spec.md) | `db/` Driver Consolidation, Adapter Merges & `db/cloud/` | `ch02-framework` | complete | completed |
| [`ch04-support`](ch04-support/spec.md) | `storage/`, `cache/`, `testing/`, `embeddings/`, `utils/` & `build/` | `ch03-data` | complete | completed |
| [`ch05-extensions-agent`](ch05-extensions-agent/spec.md) | `extensions/` & `agent/` Alignment | `ch04-support` | complete | completed |
| [`ch06-checks-docs`](ch06-checks-docs/spec.md) | Import-Boundary Tests, Changelog, Knowledge Chapters & Full Verification | `ch05-extensions-agent` | complete | completed |

## Execution Order Summary

1. **Step 1 (`ch01-server`)**: Create the move map data file in the spec directory and the uncommitted AST rewrite script, reorganize `server/`, `cli/`, and `supervisor/` imports, update Rust module strings in `finalize.rs`, `mount.rs`, and `main.rs`, update `pyproject.toml`, and run `make dev`.
2. **Step 2 (`ch02-framework`)**: Reorganize `framework/` into `routing/`, `frontend/`, `realtime/`, and `queues/backends/`, merge `middleware/pipeline.py`, remove directory-escaping underscores, update `__file__`-relative depths in `vite.py` and `dev.py`, and update `pyproject.toml` and `test_import_boundaries.py`.
3. **Step 3 (`ch03-data`)**: Consolidate `db/driver/` (`resp*`, `sql_queue.py`, split `_gcp.py`), create `db/cloud/` (`_common.py`, `aws.py`, `azure.py`, `gcp.py`) with token provider exports, merge 14 `db/adapters/<engine>/driver.py` modules, and export `apply_dialect_metadata` and `cached_pid`.
4. **Step 4 (`ch04-support`)**: Consolidate `storage/` (`_sync.py`, `_async.py`, `_common.py`), merge `cache/keys.py`, rename `testing/_common.py`, `utils/serializers/pydantic.py` (with `msgspec_bridge.rs` and `make dev`), and `build/` modules, and switch single external callers to package roots.
5. **Step 5 (`ch05-extensions-agent`)**: Remove directory-escaping underscores and align execution-split modules across `extensions/` (`web/`, `storage_common.py`, `sqlspec/`) and `agent/` (`lazy.py`, `core/`, `mcp/`).
6. **Step 6 (`ch06-checks-docs`)**: Add the two permanent AST boundary tests to `src/py/tests/unit/test_import_boundaries.py`, write the old-to-new import table under `## Unreleased` in `CHANGELOG.md` and `docs/changelog/index.md`, update `module-and-class-layout.md` and `areas.toml`, create `unreviewed-limitations.md`, and run the full verification suite.
