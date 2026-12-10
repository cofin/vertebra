---
type: Task
id: "ch04-build-pipeline-and-webmcp:t03"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Support frontend_root and customizable HTML shell rendering in spa.py"
description: "Anchor entries, public/, and Bun cwd at BuildConfig.frontend_root while keeping outdir at project_dir, and render custom html_template or escaped title and root_id in export_static_spa."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04-build-pipeline-and-webmcp:t01"
read_set:
  - "src/py/vertebra/build/_config.py:119-270"
  - "src/py/vertebra/build/spa.py:87-355"
  - "src/py/vertebra/build/spa.py:446-510"
  - "src/py/tests/unit/build/test_spa_export.py:27-90"
files:
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/build/test_spa_export.py
estimated_loc: 170
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-build-spa
    resource: src/py/vertebra/build/spa.py
    title: "Static SPA export pipeline"
  - id: src-build-config
    resource: src/py/vertebra/build/_config.py
    title: "BuildConfig and BuildEntryConfig"
  - id: src-test-spa
    resource: src/py/tests/unit/build/test_spa_export.py
    title: "Static SPA export unit test suite"
tags:
  - frontend
  - spa
  - html-shell
---

# Task t03: Support `frontend_root` and Customizable HTML Shell Rendering in `spa.py`

## Objective & Scope Boundary

Wire `BuildConfig` [^src-build-config] `frontend_root` (`#314`) and HTML shell customization (`#312`: `title`, `root_id`, `html_template`) into `src/py/vertebra/build/spa.py` [^src-build-spa]. Leave dedicated `"worker"` target bundling for `t04` and leave `_orchestrator.py` and `tauri.py` untouched.

## Bounded Read Manifest

- `src/py/vertebra/build/_config.py:119-270`: Inspect `BuildConfig` fields (`frontend_root`, `title`, `root_id`, `html_template`) and `resolve_frontend_root` / `resolve_frontend_path`.
- `src/py/vertebra/build/spa.py:87-355`: Inspect `export_static_spa`, `_select_entries`, `_output_directory`, `_bundle`, and `_bundle_service_worker`.
- `src/py/vertebra/build/spa.py:446-510`: Inspect `_write_document` HTML rendering and runtime script generation.
- `src/py/tests/unit/build/test_spa_export.py:27-90`: Inspect project fixture helper and static export assertions.

## Symbol & Signature Contracts

Update `src/py/vertebra/build/spa.py` [^src-build-spa]:

- Add `_HEAD_CLOSE_RE = re.compile(r"</head\s*>", re.IGNORECASE)`.
- In `export_static_spa(...)`:
  - Resolve `frontend_root = config.resolve_frontend_root(project)`.
  - Resolve `resolved_public = public_dir if public_dir is not None else (frontend_root / "public")`.
  - Resolve `template_path: Path | None = None` via `config.resolve_frontend_path(project, config.html_template, field_name="html_template")` when `config.html_template is not None`; raise `ValueError` if missing or not a file.
  - Pass `frontend_root` into `_select_entries`, `_output_directory`, `_bundle`, and `_bundle_service_worker` (running Bun with `cwd=frontend_root` so `frontend_root/node_modules` resolves packages).
  - Include `template_path` (when set) in `protected` paths passed to `_output_directory`, and reject `output == frontend_root` or `output` colliding with `frontend_root / "node_modules"`.
- In `_select_entries(project, config, selected, *, frontend_root)`:
  - Resolve each configured entry's `src` and explicit `selected` entry via `config.resolve_frontend_path(project, ..., field_name="entry src")`.
  - Verify every resolved entry is inside `project`, is an existing file, and has a `_JAVASCRIPT` suffix.
- Add `_render_index_html(template_html: str | None, *, title: str, root_id: str, runtime_href: str, asset_tags: str, hmr_href: str | None) -> str`:
  - When `template_html is None`: render the default HTML5 shell with `html.escape(title, quote=False)` inside `<title>` and `html.escape(root_id, quote=True)` inside `<div id="..."></div>`, keeping byte-identical output for default `title="Vertebra"` and `root_id="app"`.
  - When `template_html is not None`: find the first match of `_HEAD_CLOSE_RE.search(template_html)` and raise `ValueError("HTML template must contain a closing </head> tag")` when absent. Insert `<script src="{runtime_href}"></script>`, the SRI `asset_tags`, and optional `<script type="module" src="{hmr_href}"></script>` immediately before `match.start()`.
- Update `_write_document(...)` to accept `title: str`, `root_id: str`, and `template_html: str | None = None` and delegate `index.html` generation to `_render_index_html`.

## Edge Cases & Error Semantics

- Custom `html_template` preserves custom `<title>`, `<meta>`, `<link>`, fonts, body attributes, and custom mount markup verbatim while injecting `vertebra-config.js` before SRI asset tags and optional dev HMR after asset tags.
- Case-insensitive closing tags such as `</HEAD>` and `</Head >` match `_HEAD_CLOSE_RE`.
- Missing `</head>`, missing template file, symlinked template path, or escaping template path raise `ValueError` before publishing, leaving any previous `outdir` intact.
- Default shell escapes HTML metacharacters in `title` (for example `<script>&"`) so markup cannot break out of `<title>`.
- When `frontend_root = "frontend"`, `outdir = "dist"` writes to `<project>/dist` while resolving `src/main.ts`, `public/`, `html_template`, and `node_modules/` under `<project>/frontend/`.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/build/test_spa_export.py` [^src-test-spa]:

- Add a test exporting a project with `frontend_root = "frontend"`, `frontend/src/main.ts`, `frontend/public/logo.txt`, and `frontend/node_modules/pkg` into `<project>/dist`, asserting `outdir` anchors at `project` and `public/` + packages resolve from `frontend/`.
- Add tests for custom `title` (including HTML-escaped `<script>&` characters) and custom `root_id` (`"root"`) in the default shell.
- Add tests for custom `html_template` (including uppercase `</HEAD>`), verifying `vertebra-config.js` precedes SRI entry tags, dev mode appends `vertebra-hmr.js`, and custom body/meta tags survive intact.
- Add negative tests verifying missing `</head>`, missing template file, and `outdir` colliding with `frontend_root` raise `ValueError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync mypy src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync pyright src/py/vertebra/build/spa.py
```

## Acceptance Criteria

- [ ] `export_static_spa` resolves entries, `public/`, `html_template`, and Bun `cwd` via `frontend_root` while anchoring `outdir` at `project_dir`.
- [ ] Default HTML shell escapes `title` and renders `root_id`, preserving exact existing output for defaults.
- [ ] Custom `html_template` injects `vertebra-config.js`, SRI asset tags, and optional dev HMR before case-insensitive `</head>` and raises `ValueError` when absent.
- [ ] All existing and new `test_spa_export.py` tests plus Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

Do not alter `_publish` or ownership verification format `"vertebra-static-spa-v1"`.

[^src-build-spa]: `src/py/vertebra/build/spa.py` — Static SPA export pipeline.
[^src-build-config]: `src/py/vertebra/build/_config.py` — BuildConfig and BuildEntryConfig.
[^src-test-spa]: `src/py/tests/unit/build/test_spa_export.py` — Static SPA export unit test suite.
