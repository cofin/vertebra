---
type: Task
id: "spa-build-config:ch02:t01"
chapter_id: ch02-html-shell
title: Template entry-script removal, public skip, and comment-safe head
description: Remove template scripts that load the selected entry source, skip a template that lives in the public directory, and ignore commented </head> tags, with static and Tauri tests.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/spa-build-config/chapters/ch02-html-shell/spec.md
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/tauri.py
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
files:
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
estimated_loc: 230
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 21214988ac30479b159592eeda3487e72732b09f
last_verified_at: "2026-12-11T01:51:54Z"
last_verified_commit: 8e02c21057aac487c638cc0b571ba10f5fad76fe
verification_evidence: "ruff check/format + mypy + pyright spa.py clean; pytest test_spa_export.py test_tauri_target_and_executor.py 99 passed, 2 skipped; 4 SDK-client tests need the gitignored server/_js/bundle, absent in this worktree"
sources:
  - id: static-export
    resource: repo:src/py/vertebra/build/spa.py::export_static_spa
    title: "Static SPA export pipeline"
  - id: render-index
    resource: repo:src/py/vertebra/build/spa.py::_render_index_html
    title: "Default shell and template injection"
  - id: copy-public
    resource: repo:src/py/vertebra/build/spa.py::_copy_public
    title: "Public directory copy"
  - id: template-test
    resource: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_custom_html_template_injects_scripts_before_closing_head
    title: "Existing template injection test"
  - id: tauri-test
    resource: repo:src/py/tests/unit/build/test_tauri_target_and_executor.py::test_export_tauri_spa_with_frontend_root_exports_sources_and_public
    title: "Existing Tauri frontend_root export test"
tags: [build, frontend, html, tauri]
---

## Objective & Scope Boundary

Implement `_head_close_match`, `_strip_entry_scripts`, and the `exclude` parameter of `_copy_public` exactly as the chapter spec section 2.2 defines them.
Wire them into `export_static_spa`[^static-export] and `_render_index_html`[^render-index].
Out of scope: the `title` and `root_id` semantics, the default shell markup, and `tauri.py`, which stays unchanged.
The task has no in-chapter dependency. The chapter itself starts only after ch01 closes.

## Bounded Read Manifest

- `src/py/vertebra/build/spa.py`: `export_static_spa` (template block), `_render_index_html`, `_write_document`, `_copy_public`[^copy-public], and `_HEAD_CLOSE_RE`.
- `src/py/tests/unit/build/test_spa_export.py`: template tests[^template-test] and `_project`.
- `src/py/tests/unit/build/test_tauri_target_and_executor.py`: the Tauri frontend_root export test[^tauri-test] and `_write_tauri_project`.

## Contracts & Edge Cases

- Add module constants `_COMMENT_OR_RAW_TEXT_RE` (script and style bodies or `<!--.*?-->` comments, `DOTALL` and case-insensitive) and `_SCRIPT_SRC_RE` as written in chapter spec section 2.2.
- `_head_close_match` collects comment spans outside script and style bodies once and returns the first `_HEAD_CLOSE_RE` match whose start is outside every span.
- `_SCRIPT_SRC_RE` requires whitespace before `src` and a double- or single-quoted value that cannot cross its closing quote, with a lazy attribute prefix, so `data-src=`, `x-src=`, and `@src=` never match, the first real `src` wins, and a neighboring script on the same line stays intact.
- `_strip_entry_scripts` skips matches inside comment spans. It also skips `src` values containing `:` before the first `/`, starting with `//`, or containing `?` or `#`. After `unquote`, it skips values where `_has_control(...)` is true, so `%00` never reaches `Path.resolve()`.
- A `src` starting with `/` resolves as `frontend_root / unquote(src.lstrip("/"))`. Any other value resolves as `template_dir / unquote(src)`. A match is removed when `.resolve()` equals `entry_source`.
- Removal deletes the element only. Leave surrounding whitespace in place.
- In `export_static_spa`, replace both `_HEAD_CLOSE_RE.search` uses with `_head_close_match`, then call `_strip_entry_scripts(..., entry_source=source)`.
- Pass `exclude=template_path` to `_copy_public`. Compare `file.resolve() == exclude` before the collision check.
- Every validation error raises before `_output_directory` publishes anything and before any Bun subprocess.

## Test Matrix

| Test (file) | Cases | Assertions |
| --- | --- | --- |
| `test_static_export_template_drops_entry_source_script_and_keeps_others` (`test_spa_export.py`, skip without Bun) | Parametrize the entry script attributes over `src="/src/main.ts"`, `src="./src/main.ts"`, `src="src/main.ts"`, and `src="/src/main.ts" data-src="x"`. The template is `frontend/index.html` with the entry script in `<body>`. It also has `<script src="https://cdn.example.test/x.js"></script>`, a commented entry script, `<script type="module" src="/src/other.ts"></script>`, `<script data-src="/src/main.ts"></script>`, and `<script src="/src/main%00.ts"></script>`. | The uncommented entry script is gone in every case. The CDN, commented, `other.ts`, `data-src`-only, and `%00` scripts remain verbatim, with no `ValueError`. Exactly one `<script type="module" src="./main-<hash>.js" integrity="sha384-...">` exists, before `</head>`. |
| `test_static_export_template_inside_public_dir_is_not_copied` (`test_spa_export.py`, skip without Bun) | `frontend_root = "frontend"`, `html_template = "public/index.html"` containing `<div id="root"></div>`, `root_id = "root"`, `frontend/public/favicon.ico`, and `frontend/public/manifest.webmanifest`. Export twice into the same `outdir`. Then add `frontend/public/manifest.json` and export again. | The first two exports succeed. `index.html` contains the template body and the injected config script. `favicon.ico` and `manifest.webmanifest` are copied. The ownership record lists `index.html` once. The third export raises `ValueError` matching `collides with a generated output: manifest.json`, and the previous `index.html` bytes are unchanged. |
| `test_static_export_template_head_lookup_ignores_comments` (`test_spa_export.py`, skip without Bun) | A template with `<!-- </head> -->` before the real `</head>`, and a template whose only `</head>` is commented | Case 1: the injected block sits after the comment and before the real `</head>`. Case 2: `ValueError` matching `closing </head> tag`, and the previous `index.html` bytes are unchanged. |
| `test_export_tauri_spa_vite_template_uses_relative_bundle_tags` (`test_tauri_target_and_executor.py`, skip without Bun) | A Tauri project with `frontend_root = "frontend"` and `html_template = "index.html"` whose body script is `/src/main.ts` | `native-dist/index.html` has `./vertebra-config.js` and `./main-<hash>.js` with `integrity`, and no `src/main.ts`. |

The existing template tests stay green, including the case-variant `</HEAD>` and `</Head >` parametrization.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync ruff format --check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync mypy src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py -q --tb=short
```

## Acceptance Criteria

- The three static tests fail on the current code and pass after the change.
- The default shell output is unchanged when `html_template` is unset.
- No new public symbol is added.

[^static-export]: repo:src/py/vertebra/build/spa.py::export_static_spa
[^render-index]: repo:src/py/vertebra/build/spa.py::_render_index_html
[^copy-public]: repo:src/py/vertebra/build/spa.py::_copy_public
[^template-test]: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_custom_html_template_injects_scripts_before_closing_head
[^tauri-test]: repo:src/py/tests/unit/build/test_tauri_target_and_executor.py::test_export_tauri_spa_with_frontend_root_exports_sources_and_public
