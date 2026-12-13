---
type: Task
id: "ch08:t04"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in vertebra/build, cli, and embeddings"
description: "Remove from __future__ import annotations across src/py/vertebra/build, src/py/vertebra/cli, and src/py/vertebra/embeddings (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/build/_bundler.py:1-50"
  - "src/py/vertebra/cli/__init__.py:1-50"
  - "src/py/vertebra/embeddings/__init__.py:1-50"
files:
  - src/py/vertebra/build
  - src/py/vertebra/cli
  - src/py/vertebra/embeddings
tests:
  - src/py/tests/unit/build/test_import_map.py
  - src/py/tests/unit/cli/test_cli.py
  - src/py/tests/unit/embeddings/test_embedding_broker.py
estimated_loc: 90
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: build-bundler
    resource: "repo:src/py/vertebra/build/_bundler.py"
    title: "Native bundler wrapper module"
  - id: cli-init
    resource: "repo:src/py/vertebra/cli/__init__.py"
    title: "vtb CLI package entry"
  - id: embeddings-init
    resource: "repo:src/py/vertebra/embeddings/__init__.py"
    title: "Embeddings package entry"
tags:
  - annotations
  - build
  - cli
  - embeddings
---

# ch08:t04 — Remove Future Annotations in `vertebra/build`, `cli`, and `embeddings`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/build/`, `src/py/vertebra/cli/` (including split `cli/_convert/` package from `ch06`), and `src/py/vertebra/embeddings/` (`#355`)[^build-bundler][^cli-init][^embeddings-init].

Out of scope: `src/py/tests/` (owned by `ch08:t28`–`ch08:t30`).

## Bounded Read Manifest

- `src/py/vertebra/build/_bundler.py:1-50` — future import and bundler typing.
- `src/py/vertebra/cli/__init__.py:1-50` — CLI lazy exports and `TYPE_CHECKING` imports.
- `src/py/vertebra/embeddings/__init__.py:1-50` — embeddings imports and optional dependency boundaries.
- Discover all `.py` files carrying `from __future__ import annotations` inside the three owned directories at execution time via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across all modules in `build/`, `cli/`, and `embeddings/`.
- Quote only `TYPE_CHECKING`-only names and genuine forward references; preserve the Google embedder import boundary against `vertebra.storage` (`test_import_boundaries.py`).
- Never hoist optional CLI (`rich_click`) or bundler dependencies out of `if TYPE_CHECKING:` blocks.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/{build,cli,embeddings}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/{build,cli,embeddings}` | All exit `0` |
| Unit suites | `test_import_map.py`, `test_cli.py`, `test_embedding_broker.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/embeddings && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/embeddings
uv run --no-sync mypy src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/embeddings
uv run --no-sync pyright src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/embeddings
uv run --no-sync pytest src/py/tests/unit/build/test_import_map.py src/py/tests/unit/cli/test_cli.py src/py/tests/unit/embeddings/test_embedding_broker.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/vertebra/build`, `src/py/vertebra/cli`, and `src/py/vertebra/embeddings`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical build/CLI/embeddings tests exit `0`.
