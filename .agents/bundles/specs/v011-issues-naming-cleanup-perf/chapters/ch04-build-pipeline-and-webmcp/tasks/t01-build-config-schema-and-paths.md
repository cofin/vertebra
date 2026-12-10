---
type: Task
id: "ch04-build-pipeline-and-webmcp:t01"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Add frontend_root, HTML shell fields, worker target, and path helpers to BuildConfig"
description: "Extend BuildConfig and BuildEntryConfig with frontend_root, title, root_id, html_template, EntryTarget 'worker', TOML parsing, and shared symlink-safe path helpers."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/_config.py:1-353"
  - "src/py/tests/unit/build/test_config.py:148-217"
files:
  - src/py/vertebra/build/_config.py
tests:
  - src/py/tests/unit/build/test_config.py
estimated_loc: 155
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-build-config
    resource: src/py/vertebra/build/_config.py
    title: "BuildConfig and BuildEntryConfig"
  - id: src-test-config
    resource: src/py/tests/unit/build/test_config.py
    title: "BuildConfig unit test suite"
tags:
  - frontend
  - bundler
  - config
completed_at: 2026-12-09T23:00:43Z
blocked_reason: null
---

# Task t01: Add `frontend_root`, HTML Shell Fields, Worker Target, and Path Helpers to `BuildConfig`

## Objective & Scope Boundary

Add the configuration foundation for issues `#314`, `#312`, and `#313` in `src/py/vertebra/build/_config.py` [^src-build-config]. Expose `frontend_root`, `title`, `root_id`, `html_template`, `EntryTarget` with `"worker"`, and shared path-resolution helpers on `BuildConfig`. Do not edit `spa.py`, `_orchestrator.py`, or any Rust files in this task.

## Bounded Read Manifest

- `src/py/vertebra/build/_config.py:1-353`: Inspect `EntryTarget`, `BuildEntryConfig`, `JsConfig`, `BuildConfig`, `BuildConfig.load`, `_normalize_relative_posix`, and `_parse_entry_configs`.
- `src/py/tests/unit/build/test_config.py:148-217`: Inspect multi-entry tests and the negative `target = "worker"` assertion at line 203.

## Symbol & Signature Contracts

Update `src/py/vertebra/build/_config.py` [^src-build-config]:

- `type EntryTarget = Literal["browser", "service-worker", "worker"]`
- `_VALID_ENTRY_TARGETS: frozenset[str] = frozenset({"browser", "service-worker", "worker"})`
- `_ROOT_ID_RE: re.Pattern[str] = re.compile(r"^[A-Za-z][A-Za-z0-9:._-]*$")`
- New frozen fields on `BuildConfig`:
  - `frontend_root: str = "."`
  - `title: str = "Vertebra"`
  - `root_id: str = "app"`
  - `html_template: str | None = None`
- Add private `_normalize_relative_dir(raw: str, *, field_name: str) -> str`:
  - Strip whitespace, reject empty strings, leading `/`, backslashes, `..` traversal, and absolute paths, and normalize `"."` / `"./"` to `"."` and `"./frontend/"` to `"frontend"`.
- `BuildConfig.__post_init__(self) -> None`:
  - Normalize `frontend_root` via `_normalize_relative_dir(self.frontend_root, field_name="frontend_root")` and write back with `msgspec.structs.force_setattr`.
  - Validate `self.title.strip()` is non-empty and strip surrounding whitespace with `force_setattr`.
  - Validate `self.root_id` against `_ROOT_ID_RE`.
  - When `self.html_template is not None`, normalize via `_normalize_relative_posix(self.html_template, field_name="html_template")` and write back with `force_setattr`.
- New public methods on `BuildConfig`:
  - `resolve_frontend_root(self, project_dir: Path | str) -> Path`:
    - Resolve `root = Path(project_dir).resolve()`.
    - Return `root` when `self.frontend_root == "."`.
    - Walk every segment of `self.frontend_root` from `root` and raise `ValueError` if any segment is a symbolic link.
    - Resolve `candidate = (root / self.frontend_root).resolve()`, verify `candidate.is_relative_to(root)`, reject existing non-directory targets, and return `candidate`.
  - `resolve_frontend_path(self, project_dir: Path | str, relative_path: str, *, field_name: str) -> Path`:
    - Normalize `rel = _normalize_relative_posix(relative_path, field_name=field_name)`.
    - Resolve `root = Path(project_dir).resolve()` and `fe_root = self.resolve_frontend_root(root)`.
    - Walk path segments from `fe_root` rejecting symlinks, then verify `(fe_root / rel).resolve().is_relative_to(fe_root)`.
    - If `fe_root != root` and `(fe_root / rel)` does not exist while `(root / rel)` exists, walk segments from `root` rejecting symlinks, verify `(root / rel).resolve().is_relative_to(root)`, and return `(root / rel).resolve()`.
    - Otherwise return `(fe_root / rel).resolve()`.
- `BuildConfig.load(cls, pyproject_path: Path | str) -> BuildConfig`:
  - Accept TOML keys `frontend_root`, `frontend-root`, `js_dir`, and `js-dir` under `[tool.vertebra]` / `[tool.vtb]` (omitting any nested `[tool.vertebra.js].dir` spelling).
  - Accept TOML keys `title`, `root_id` / `root-id`, and `html_template` / `html-template`.
  - Parse `target = "worker"` in `_parse_entry_configs` explicitly alongside `"browser"` and `"service-worker"`.

## Edge Cases & Error Semantics

- Conflicting values across any combination of `frontend_root`, `frontend-root`, `js_dir`, and `js-dir` raise `ValueError`.
- Conflicting values across `root_id` and `root-id`, or across `html_template` and `html-template`, raise `ValueError`.
- Non-string or blank values for `frontend_root`, `title`, `root_id`, or `html_template` raise `ValueError`.
- Leading `/`, backslashes, `..` segments, symlinked path components, or files posing as `frontend_root` raise `ValueError`.
- `"."`, `"./"`, and `"./frontend/"` normalize to `"."`, `"."`, and `"frontend"` respectively.
- `BuildConfig` exposes only `frontend_root` in Python with zero `js_dir` property or attribute alias.
- `BuildEntryConfig.resolved_output` continues rejecting duplicate output paths across mixed `"browser"`, `"service-worker"`, and `"worker"` entries.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/build/test_config.py` [^src-test-config]:

- Replace the line 203 negative assertion (`target = "worker"`) with an invalid target such as `target = "node"`.
- Add parametrized tests verifying `frontend_root`, `frontend-root`, `js_dir`, and `js-dir` populate `BuildConfig.frontend_root`, normalize `./frontend/` to `frontend`, and raise `ValueError` on conflicting keys or escapes.
- Add tests for `BuildConfig.resolve_frontend_root` and `BuildConfig.resolve_frontend_path`, covering `frontend_root` priority, `project_dir` fallback for project-prefixed paths, symlink rejection, and non-directory rejection.
- Add tests for `title`, `root_id` / `root-id`, and `html_template` / `html-template` defaults, parsing, and invalid identifier/path rejection.
- Add tests parsing `[[tool.vertebra.entries]]` with `target = "worker"`, optional `output`, `hash`, and `hmr`, plus duplicate output detection.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/test_config.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/_config.py src/py/tests/unit/build/test_config.py
uv run --no-sync mypy src/py/vertebra/build/_config.py src/py/tests/unit/build/test_config.py
uv run --no-sync pyright src/py/vertebra/build/_config.py
```

## Acceptance Criteria

- [ ] `BuildConfig` exposes `frontend_root`, `title`, `root_id`, `html_template`, `resolve_frontend_root`, and `resolve_frontend_path` with zero Python compatibility aliases.
- [ ] `EntryTarget` accepts `"browser"`, `"service-worker"`, and `"worker"` and rejects unknown targets such as `"node"`.
- [ ] `test_config.py`, Ruff, Mypy, and Pyright pass with zero warnings or errors and zero inline `#` comments in Python.

## Notes & Discoveries

Keep helper methods on `BuildConfig` or private module helpers cleanly organized with Google-style docstrings and PEP 585/604/695 annotations.

[^src-build-config]: `src/py/vertebra/build/_config.py` — BuildConfig and BuildEntryConfig.
[^src-test-config]: `src/py/tests/unit/build/test_config.py` — BuildConfig unit test suite.
