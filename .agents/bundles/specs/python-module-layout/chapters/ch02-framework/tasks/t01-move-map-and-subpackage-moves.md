---
type: Task
id: "ch02:t01"
chapter_id: ch02-framework
title: "Append framework move-map rows, scaffold subpackages, and run AST rewrite"
description: "Record all Chapter 02 framework/ moves in the Chapter 01 move map, create docstring-only __init__.py files for routing/, frontend/, and realtime/, and run the AST rewrite script across the repository."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/framework/__init__.py:1-50"
  - "src/py/vertebra/framework/di/__init__.py:1-45"
  - "src/py/vertebra/framework/params/__init__.py:1-45"
  - "src/py/vertebra/framework/security/_plugin/__init__.py:1-7"
  - "pyproject.toml:413-426"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
  - src/py/vertebra/framework/routing/__init__.py
  - src/py/vertebra/framework/frontend/__init__.py
  - src/py/vertebra/framework/realtime/__init__.py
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
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Maturin includes and Ruff per-file ignores"
tags:
  - python-layout
  - framework
  - move-map
completed_at: 2026-12-15T04:04:28Z
blocked_reason: null
---

# `ch02:t01` — Append `framework/` move-map rows, scaffold subpackages, and run AST rewrite

## Objective & Scope Boundary

Append every Chapter 02 `vertebra.framework.*` per-file path mapping from the approved layout plan[^ch02-spec] to the Chapter 01 move map and create docstring-only `__init__.py` files for `routing/`, `frontend/`, and `realtime/`. Execute the AST rewrite script to move files per-file via `git mv` and rewrite paths across `src/`, `tools/`, `docs/`, `.agents/`, `.github/`, and `pyproject.toml`[^pyproject]. Leave `framework/assets/` in place, `middleware/pipeline.py` hand-merging to `ch02:t02`, lazy-export updates to `ch02:t03`, and `__file__`-relative depth updates in `vite.py` and `dev.py` to `ch02:t04`.

## Bounded Read Manifest

- `src/py/vertebra/framework/__init__.py:1-50` — Top-level `framework` modules and submodule exports before reorganization.
- `src/py/vertebra/framework/di/__init__.py:1-45` — `di` internal imports (`_core`, `_registry`).
- `src/py/vertebra/framework/params/__init__.py:1-45` — `params` internal imports (`_declaration`, `_markers`, `_request`).
- `src/py/vertebra/framework/security/_plugin/__init__.py:1-7` — `security/_plugin` package imports before per-file move.
- `pyproject.toml:413-426` — `src/py/vertebra/framework/di/_core.py` per-file Ruff ignore.

## Symbol & Signature Contracts

- **Docstring-only new package initializers (zero code or imports)**:
  - `src/py/vertebra/framework/routing/__init__.py` — Single module docstring describing routing, WebSocket options, procedures, content negotiation, and response caching.
  - `src/py/vertebra/framework/frontend/__init__.py` — Single module docstring describing Vite, static/SPA serving, HTMX, fragments, dev HMR, Inertia, and SSR.
  - `src/py/vertebra/framework/realtime/__init__.py` — Single module docstring describing LiveState, channel pub/sub, and realtime ticket auth.
- **Authoritative Chapter 02 per-file move-map rows**:
  - Top-level: `_config` -> `config`, `_exceptions` -> `exceptions`, `_plugins` -> `plugins`, `_store_utils` -> `store_utils`, `_expiry` -> `expiring_store`.
  - Routing: `_router` -> `routing.router`, `_websocket` -> `routing.websocket`, `procedures` -> `routing.procedures`, `_negotiation` -> `routing.negotiation`, `_cache` -> `routing.response_cache`.
  - Frontend: `vite` -> `frontend.vite`, `static` -> `frontend.static`, `htmx` -> `frontend.htmx`, `fragments` -> `frontend.fragments`, `dev` -> `frontend.dev`, plus every `.py` file (including `__init__.py` and `_*.py`) in `inertia/` -> `frontend/inertia/` and `ssr/` -> `frontend/ssr/`. `framework/assets/` does not move.
  - Realtime: `live` -> `realtime.live`, `channels` -> `realtime.channels`, `realtime_auth` -> `realtime.auth`.
  - Subpackages: `di._core` -> `di.core`, `di._registry` -> `di.registry`; `params._declaration` -> `params.declaration`, `params._markers` -> `params.markers`, `params._request` -> `params.request`; `middleware._builtin` -> `middleware.builtin`, `middleware._config` -> `middleware.config`, `middleware._types` -> `middleware.pipeline`, `middleware._pipeline` -> `middleware.pipeline`; `security._config` -> `security.config`, `security._crypto` -> `security.crypto`, `security._policy` -> `security.policy`, `security._principal` -> `security.principal`, `security._surface` -> `security.surface`, plus every `.py` file (including `__init__.py`) in `security/_plugin/` -> `security/plugin/`; `queues.backends` -> `queues.backends.core`, `queues.{memory,oracle,postgres,redis,valkey,spanner,sqlite}` -> `queues.backends.<engine>`, `queues._resp` -> `queues.backends.resp`, `queues._sql` -> `queues.backends.sql`, `queues._shm_ops` -> `queues.backends.shm`, `queues._identity` -> `queues.identity`.

## Edge Cases & Error Semantics

- **Directory-private exclusions**: Do not add `framework/assets/`, `_welcome`, `_openapi_pydantic`, `di._context`, `params._layers`, `params._multipart`, `queues._asgi`, `security._refresh_stores`, `auth._common`, `inertia._*`, `ssr._*`, or `stores` to the move map as renamed targets; `framework/assets/` and directory-private top-level files stay at their current paths, while `inertia/_*.py` and `ssr/_*.py` move per-file into `frontend/inertia/` and `frontend/ssr/` keeping their private filenames.
- **Path matching on `queues.backends`**: The rewrite script matches an old dotted path when not preceded by an identifier character or dot and not followed by an identifier character, keeping a trailing `.Symbol`. It skips a match when the old path plus the next dotted component is a module in the new tree. So `vertebra.framework.queues.backends.memory` is left alone and `vertebra.framework.queues.backends.SharedQueueBackend` becomes `vertebra.framework.queues.backends.core.SharedQueueBackend`.
- **Per-file `git mv`**: Module entries are per file with zero directory-level `git mv`. Move every `.py` file (including `__init__.py`) under `framework/inertia/`, `framework/ssr/`, and `framework/security/_plugin/` individually and remove empty old directories afterwards.
- **String-literal dotted paths**: Ensure `security/plugin/core.py` (`ensure_module("vertebra.framework.security._plugin.token_routes")`), `queues/service/enqueue.py` (`"vertebra.framework.queues.backends.SharedQueueBackend"` etc.), `tools/scripts/verify_wheels.py`, and `pyproject.toml`[^pyproject] (`framework/di/_core.py`, leaving `framework/assets/*` untouched) are rewritten in the same pass.

## Public-Seam Test Blueprint

- Dry-run the AST rewrite script first to confirm longest-path-first matching rewrites every old `framework/` path without prefix corruption, then apply moves and rewrites and inspect `git status --short` for expected `R` entries and the three new docstring-only `__init__.py` files.

## Verification

```bash
uv run --no-sync python -c "import ast, pathlib; [ast.parse(pathlib.Path(p).read_text()) for p in ('src/py/vertebra/framework/routing/__init__.py', 'src/py/vertebra/framework/frontend/__init__.py', 'src/py/vertebra/framework/realtime/__init__.py')]"
uv run --no-sync ruff check src/py/vertebra/framework/routing/__init__.py src/py/vertebra/framework/frontend/__init__.py src/py/vertebra/framework/realtime/__init__.py
```

## Acceptance Criteria

- All Chapter 02 rows are recorded in the move map and applied via the Chapter 01 AST rewrite script.
- `routing/__init__.py`, `frontend/__init__.py`, and `realtime/__init__.py` exist and contain only a single module docstring.
- `pyproject.toml` references `src/py/vertebra/framework/di/core.py` and keeps `src/py/vertebra/framework/assets/*` unchanged.
- `di/__init__.py`, `params/__init__.py`, `security/__init__.py`, and `security/plugin/__init__.py` resolve their renamed submodules with zero syntax errors.

## Notes & Discoveries

- `middleware/_types.py` and `middleware/_pipeline.py` remain on disk until `ch02:t02` hand-assembles `middleware/pipeline.py` and deletes the two source files.
