---
type: Task
id: "ch07:t04"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Fix build/_import_map.py explicit @vertebra/client/* subpath mappings"
description: "Emit explicit import-map entries for every @vertebra/client subpath derived from package.json exports so @vertebra/client/react maps to /__vertebra/client/react/index.js and relative ../chunk-*.js imports resolve cleanly."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/_import_map.py:15-115"
  - "src/py/vertebra/build/_import_map.py:190-218"
  - "src/py/tests/unit/build/test_import_map.py:125-195"
files:
  - src/py/vertebra/build/_import_map.py
tests:
  - src/py/tests/unit/build/test_import_map.py
estimated_loc: 65
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: import-map
    resource: "repo:src/py/vertebra/build/_import_map.py::ImportMapGenerator"
    title: "Import map generation and client subpath table"
tags:
  - python
  - import-map
  - frontend
  - esm
---

# Task ch07:t04 — Fix build/_import_map.py explicit `@vertebra/client/*` subpath mappings

## Objective & Scope Boundary

Fix the browser import-map subpath 404 in `src/py/vertebra/build/_import_map.py`[^import-map]. Currently `ImportMapGenerator.generate(..., include_client=True)` emits only `"@vertebra/client": "/__vertebra/client/index.js"` and `"@vertebra/client/": "/__vertebra/client/"`, which resolves `import { useQuery } from "@vertebra/client/react"` to `/__vertebra/client/react` (404, or wrong directory depth so internal `../chunk-*.js` resolves to `/__vertebra/chunk-*.js`).

Emit explicit mappings for every subpath entry in `_CLIENT_SUBPATHS` alongside the `@vertebra/client/` trailing-slash prefix so directory-nested subpaths resolve to `/__vertebra/client/<subpath>/index.js` and flat subpaths resolve to `/__vertebra/client/<subpath>.js`. Keep zero inline `#` comments in Python.

## Bounded Read Manifest

- `src/py/vertebra/build/_import_map.py:15-115` — `_FALLBACK_CLIENT_SUBPATHS`, `load_client_subpaths`, and `ImportMapGenerator.generate`.
- `src/py/vertebra/build/_import_map.py:190-218` — `_client_package_json_candidates` and module-level `_CLIENT_SUBPATHS`.
- `src/py/tests/unit/build/test_import_map.py:125-195` — existing `include_client=True` and subpath derivation tests.

## Contracts & Edge Cases

- In `ImportMapGenerator.generate(js_config, *, include_dev=False, include_client=False)`:
  - When `include_client` is `True`, iterate `for subpath, js_rel, _types_rel in _CLIENT_SUBPATHS:`:
    - Normalize `rel_path = js_rel.removeprefix("./")`.
    - Compute `specifier = "@vertebra/client" if subpath == "." else f"@vertebra/client/{subpath.removeprefix('./')}"`.
    - Set `imports[specifier] = f"/__vertebra/client/{rel_path}"`.
  - Keep `imports["@vertebra/client/"] = "/__vertebra/client/"` as the trailing-slash prefix mapping for explicit file paths such as chunk files.
- Resulting mappings include:
  - `"@vertebra/client"` -> `"/__vertebra/client/index.js"`
  - `"@vertebra/client/react"` -> `"/__vertebra/client/react/index.js"` (relative `../chunk-*.js` resolves to `"/__vertebra/client/chunk-*.js"`)
  - `"@vertebra/client/hmr"` -> `"/__vertebra/client/hmr/index.js"`
  - `"@vertebra/client/vue"`, `"@vertebra/client/svelte"`, `"@vertebra/client/angular"`, `"@vertebra/client/htmx"`, `"@vertebra/client/vite"`, `"@vertebra/client/store"`, `"@vertebra/client/live"`, `"@vertebra/client/apex"`, `"@vertebra/client/agent"` -> `"/__vertebra/client/<name>/index.js"`
  - `"@vertebra/client/csrf"`, `"@vertebra/client/wasm"`, `"@vertebra/client/arrow"`, `"@vertebra/client/telemetry"`, `"@vertebra/client/router"`, `"@vertebra/client/webmcp"`, `"@vertebra/client/acp"` -> `"/__vertebra/client/<name>.js"`
  - `"@vertebra/client/"` -> `"/__vertebra/client/"`
- User dependencies in `js_config` continue appending after client entries without altering existing `npm:` formatting.
- When `include_client=False` (default), emit zero `@vertebra/client` entries.

## Test Matrix

Add regression assertions in `src/py/tests/unit/build/test_import_map.py`:

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Explicit directory subpath mapping | `ImportMapGenerator.generate(JsConfig(), include_client=True)` | `imports["@vertebra/client/react"] == "/__vertebra/client/react/index.js"` and `imports["@vertebra/client/hmr"] == "/__vertebra/client/hmr/index.js"` |
| Explicit flat subpath mapping | `ImportMapGenerator.generate(JsConfig(), include_client=True)` | `imports["@vertebra/client/csrf"] == "/__vertebra/client/csrf.js"` and `imports["@vertebra/client/acp"] == "/__vertebra/client/acp.js"` |
| Relative chunk URL resolution | `urllib.parse.urljoin(imports["@vertebra/client/react"], "../chunk-ABC123.js")` | Resolves cleanly to `"/__vertebra/client/chunk-ABC123.js"` (not `"/__vertebra/chunk-ABC123.js"`) |
| Full `_CLIENT_SUBPATHS` parity | Compare all entries in `_CLIENT_SUBPATHS` against generated `imports` | Every subpath in `_CLIENT_SUBPATHS` has an exact entry plus `"@vertebra/client/": "/__vertebra/client/"` |
| Disabled client entries | `ImportMapGenerator.generate(JsConfig(), include_client=False)` | `imports == {}` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/_import_map.py src/py/tests/unit/build/test_import_map.py
uv run --no-sync ruff format --check src/py/vertebra/build/_import_map.py src/py/tests/unit/build/test_import_map.py
uv run --no-sync mypy src/py/vertebra/build/_import_map.py src/py/tests/unit/build/test_import_map.py
uv run --no-sync pytest src/py/tests/unit/build/test_import_map.py -q --tb=short
```

## Acceptance Criteria

- `ImportMapGenerator.generate(..., include_client=True)` maps every `@vertebra/client` subpath from `_CLIENT_SUBPATHS` to its exact `/__vertebra/client/<js_rel>` URL alongside `"@vertebra/client/": "/__vertebra/client/"`.
- Relative `../chunk-*.js` imports from nested subpaths such as `/__vertebra/client/react/index.js` resolve under `/__vertebra/client/`.
- Ruff, Mypy, and `test_import_map.py` pass with zero errors and zero inline `#` comments.
