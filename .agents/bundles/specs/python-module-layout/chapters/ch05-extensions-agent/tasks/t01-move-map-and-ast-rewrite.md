---
type: Task
id: "ch05:t01"
chapter_id: ch05-extensions-agent
title: "Append Chapter 05 rows to move-map.json and execute AST/path rewrite"
description: "Append all 35 extensions/ and agent/ move rows to move-map.json, run rewrite_layout.py --chapter ch05-extensions-agent --apply, remove empty leftover directories, and collapse split imports with ruff."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - ".agents/bundles/specs/python-module-layout/chapters/ch05-extensions-agent/spec.md:70-130"
  - ".agents/bundles/specs/python-module-layout/chapters/ch01-server/tasks/t01-move-map-and-rewrite-script.md:57-82"
  - "src/py/vertebra/extensions/_web/__init__.py:1-3"
  - "src/py/vertebra/extensions/sqlspec/_adk/__init__.py:1-79"
  - "src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-86"
  - "src/py/vertebra/agent/core/_async.py:1-31"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
tests: []
estimated_loc: 110
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9db98521
sources:
  - id: ch05-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch05-extensions-agent/spec.md"
    title: "Chapter 05 specification"
  - id: ch01-t01
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch01-server/tasks/t01-move-map-and-rewrite-script.md"
    title: "Move map JSON schema and AST rewrite script contract"
  - id: web-init
    resource: "repo:src/py/vertebra/extensions/_web/__init__.py"
    title: "Framework-neutral web helper package root"
  - id: agent-core-async
    resource: "repo:src/py/vertebra/agent/core/_async.py"
    title: "Awaitables helper module becoming agent/core/awaitables.py"
tags:
  - python-layout
  - extensions
  - agent
  - ast-rewrite
completed_at: 2026-12-15T05:05:02Z
blocked_reason: null
---

# `ch05:t01` — Append Chapter 05 rows to `move-map.json` and execute AST/path rewrite

## Objective & Scope Boundary

Append all `35` `ch05-extensions-agent` `"move"` rows from the approved layout plan to `.agents/bundles/specs/python-module-layout/move-map.json`[^ch05-spec][^ch01-t01]. Preview with `--dry-run`, apply the `git mv` moves and AST/text rewrites with `.agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --apply`, remove empty `extensions/_web/`, `extensions/sqlspec/_adk/`, and `extensions/sqlspec/_driver/` directories if `__pycache__` remains, and run `ruff check --fix` to merge duplicate import lines.

## Bounded Read Manifest

- `.agents/bundles/specs/python-module-layout/chapters/ch05-extensions-agent/spec.md:70-130` — Full Chapter 05 move table and failure modes.
- `.agents/bundles/specs/python-module-layout/chapters/ch01-server/tasks/t01-move-map-and-rewrite-script.md:57-82` — `move-map.json` `MoveEntry` schema and `rewrite_layout.py` execution order.
- `src/py/vertebra/extensions/_web/__init__.py:1-3`[^web-init], `src/py/vertebra/extensions/sqlspec/_adk/__init__.py:1-79`, `src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-86` — Package roots moving intact with internal imports updated.
- `src/py/vertebra/agent/core/_async.py:1-31`[^agent-core-async] — Module renamed to `agent/core/awaitables.py`.

## Symbol & Signature Contracts

- Append `35` `"chapter": "ch05-extensions-agent"`, `"kind": "move"` entries to `move-map.json`:
  - `extensions/_web/` (10 files: `__init__.py`, `asgi_headers.py`, `docs.py`, `fastpath_base.py`, `host_bind.py`, `offload.py`, `state.py`, `vite.py`, `wsgi_fastpath.py`, `wsgi_shared.py`) -> `extensions/web/`.
  - `extensions/_storage_common.py` -> `extensions/storage_common.py`.
  - `extensions/sqlspec/_adk/` (5 files: `__init__.py`, `_exec.py` -> `_common.py`, `artifact.py`, `memory.py`, `session.py`) -> `extensions/sqlspec/adk/`.
  - `extensions/sqlspec/_driver/` (5 files: `__init__.py`, `base.py`, `config.py`, `contexts.py`, `projection.py`) -> `extensions/sqlspec/driver/`.
  - `extensions/sqlspec/{_leases,_litestar,_reconcile,_statement}.py` -> `extensions/sqlspec/{leases,litestar,reconcile,statement}.py`.
  - `extensions/sqlspec/proxy/{sync,async_driver,base}.py` -> `extensions/sqlspec/proxy/{_sync,_async,_common}.py`.
  - `extensions/sqlspec/provider/_base.py` -> `extensions/sqlspec/provider/_common.py`.
  - `agent/_lazy.py` -> `agent/lazy.py`, `agent/core/_async.py` -> `agent/core/awaitables.py`, `agent/core/{_validation,_stream_host}.py` -> `agent/core/{validation,stream_host}.py`, and `agent/mcp/{_catalog_pages,_sse_text}.py` -> `agent/mcp/{catalog_pages,sse_text}.py`.
- Preserve every symbol name inside every moved file (`maybe_await`, `aclose_quietly`, `agent_lazy_exports`, `_BaseSQLSpecProvider`, `_BaseProxyDriverMixin`, `ProxySyncDriver`, `ProxyAsyncDriver`).

## Edge Cases & Error Semantics

- **Directory moves vs. per-file `git mv`**: List each `.py` file inside `_web/`, `_adk/`, and `_driver/` in `move-map.json` (plus the package entry pointing to `__init__.py`) so `rewrite_layout.py --apply` moves individual tracked files cleanly without colliding with an already-moved parent directory, then delete leftover `__pycache__`-only `_web/`, `_adk/`, and `_driver/` directories.
- **AST `from <pkg> import <_mod>` rewrites**: `src/py/tests/unit/extensions/sqlspec/test_provider.py` (`from vertebra.extensions.sqlspec.provider import _base`) and `test_adk.py` (`from vertebra.extensions.sqlspec._adk import _exec` -> `from vertebra.extensions.sqlspec.adk import _common as _exec` or updated `_common` binding) rely on AST import rewriting before longest-first text substitution.
- **Directory-private `agent/mcp/_core/`**: Leave `src/py/vertebra/agent/mcp/_core/` unchanged because its importers live in `agent/mcp/*.py` and inside `_core/` itself.

## Public-Seam Test Blueprint

- Validate `move-map.json` syntax with `python -m json.tool`, preview with `rewrite_layout.py --chapter ch05-extensions-agent --dry-run`, apply `--apply`, collapse split imports via `ruff check --fix`, and confirm `--check` reports zero remaining old Chapter 05 paths.

## Verification

```bash
uv run --no-sync python -m json.tool .agents/bundles/specs/python-module-layout/move-map.json > /dev/null
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --dry-run
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --apply
uv run --no-sync ruff check --fix src/py tools
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --check
uv run --no-sync ruff check src/py tools
```

## Acceptance Criteria

- All `35` Chapter 05 files reside at their exact target paths under `extensions/` and `agent/` with `git mv` rename history preserved.
- Empty `extensions/_web/`, `extensions/sqlspec/_adk/`, and `extensions/sqlspec/_driver/` directories are removed.
- `rewrite_layout.py --chapter ch05-extensions-agent --check` and `ruff check src/py tools` exit `0`.

## Notes & Discoveries

- `docs/reference/extensions/sqlspec.md` (`::: vertebra.extensions.sqlspec._driver.*`) is automatically rewritten during the `--apply` text pass across `docs/`.
