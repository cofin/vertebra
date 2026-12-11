---
type: Spec
flow_id: spa-build-config
title: HTML Shell Templates
description: Vite index.html files work as html_template without edits, and a Create React App public/index.html works as the shell once %PUBLIC_URL% is replaced and the PWA manifest is renamed.
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
parent_flow: spa-build-config
chapter_id: ch02-html-shell
planning_status: complete
depends_on_chapters: [ch01-frontend-root]
replan_trigger: null
current_task: null
plan_revision: 2
plan_commit: 06acb8fb6
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-312
    resource: https://github.com/cofin/vertebra/issues/312
    title: "Configurable HTML shell template, title, and root mount ID"
  - id: static-export
    resource: repo:src/py/vertebra/build/spa.py::export_static_spa
    title: "Static SPA export pipeline"
  - id: render-index
    resource: repo:src/py/vertebra/build/spa.py::_render_index_html
    title: "Default shell and template injection"
  - id: copy-public
    resource: repo:src/py/vertebra/build/spa.py::_copy_public
    title: "Public directory copy with collision checks"
  - id: tauri-export
    resource: repo:src/py/vertebra/build/tauri.py::export_tauri_spa
    title: "Tauri export delegating to export_static_spa"
  - id: vite-index
    resource: https://vite.dev/guide/#index-html-and-project-root
    title: "Vite index.html and project root convention"
tags: [build, frontend, spa, html, tauri]
---

<!-- truth: start -->
- `title`, `root_id`, and `html_template` already exist. The template gets `vertebra-config.js`, SRI entry and CSS tags, and dev HMR injected before `</head>`.
- A template owns its `<title>` and mount element. `title` and `root_id` shape only the default shell.
- Gap: a Vite `index.html` keeps `<script type="module" src="/src/main.tsx">`. The export then requests a source file that does not exist in the output.
- Fix: before rendering, remove every template `<script ... src=...></script>` element whose `src` resolves to the selected browser entry.
- A `src` starting with `/` resolves against `frontend_root`, the Vite project root. Other relative values resolve against the template directory.
- `src` values with a scheme, `//`, `?`, `#`, or control characters after decoding are never touched. Scripts inside HTML comments are left alone. `data-src`, `x-src`, `@src`, `srcset`, and unquoted `src` values never match.
- Gap: a template inside the public directory (Create React App `public/index.html`) collides with the generated `index.html` during the public copy.
- Fix: `_copy_public` skips the resolved template file. A stock Create React App `public/manifest.json` still collides with the generated `manifest.json`, and `%PUBLIC_URL%` stays a non-goal.
- Gap: the `</head>` lookup matches inside `<!-- -->`. Fix: `_head_close_match` ignores matches inside comments, in both validation and rendering.
- Errors raise before Bun runs, so the previous output stays published.
- `export_tauri_spa` delegates to `export_static_spa`, so it gets every fix without its own template tests.
- Check: Ruff and Mypy on `spa.py`, plus `test_spa_export.py` and `test_tauri_target_and_executor.py`. It runs in under 5 seconds.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue 312[^issue-312] asks for an application-owned `index.html` such as `src/js/index.html`.
In Vite projects that file is the dev entry and loads the source module directly[^vite-index].
Create React App keeps it at `public/index.html` with `<div id="root">`.
Both layouts break today, so users still keep a second shell or post-process the output.
After this chapter, a Vite `index.html` works unchanged. A Create React App `public/index.html` works once `%PUBLIC_URL%` is replaced and `public/manifest.json` is renamed, for example to `manifest.webmanifest`.

### 1.2 Upstream Execution Baseline

- `export_static_spa`[^static-export] reads the template, checks for `</head>`, and passes the HTML to `_write_document`.
- `_render_index_html`[^render-index] injects one block before the first `_HEAD_CLOSE_RE` match.
- `_copy_public`[^copy-public] raises `Static public file collides with a generated output: index.html` for `public/index.html`.
- `export_tauri_spa`[^tauri-export] passes the same `BuildConfig`, so templates already apply to Tauri.
- `index.html` is written into the stage before precompression and before the ownership record. Both already cover the rendered shell.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Interface & Dependency Category | Affected Docs |
| --- | --- | --- | --- |
| Template handling | `src/py/vertebra/build/spa.py::export_static_spa`, `::_render_index_html` | Public behavior of `html_template`. Private helpers. | `docs/usage/frontend-and-ssr.md` |
| Public copy | `src/py/vertebra/build/spa.py::_copy_public` | Private helper | `docs/usage/frontend-and-ssr.md` |
| Tauri | `src/py/vertebra/build/tauri.py::export_tauri_spa` | Unchanged. Delegates to `export_static_spa`. | none |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` (Static SPA export).
- `.agents/skills/python-framework/SKILL.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R5**: Remove template scripts that load the selected browser entry source.
- **R6**: Do not copy a template that lives inside the public directory.
- **R7**: Ignore `</head>` inside HTML comments. Reject a template whose only `</head>` is commented.

### 2.2 Contracts

```python
def _head_close_match(template_html: str) -> re.Match[str] | None:
    """Return the first ``</head>`` match outside HTML comments.

    Args:
        template_html: Raw template markup.

    Returns:
        The match for the injection point, or ``None`` when every ``</head>`` sits inside a comment.
    """


def _strip_entry_scripts(
    template_html: str,
    *,
    template_dir: Path,
    frontend_root: Path,
    entry_source: Path,
) -> str:
    """Remove template script elements that load the selected entry source.

    Args:
        template_html: Raw template markup.
        template_dir: Directory containing the template file.
        frontend_root: Resolved frontend root, used for ``src`` values that start with ``/``.
        entry_source: Resolved path of the browser entry being built.

    Returns:
        The markup without matching ``<script>`` elements. Everything else is unchanged.
    """


def _copy_public(public: Path, stage: Path, *, exclude: Path | None) -> None:
    """Copy public files into *stage*, skipping the resolved *exclude* file."""
```

- A script element matches `<script\b[^>]*?\ssrc\s*=\s*(?:"([^"]*)"|'([^']*)')[^>]*>\s*</script\s*>`, case-insensitive. Requiring whitespace before `src` keeps `data-src=`, `x-src=`, and `@src=` from matching, `srcset=` never matches `src\s*=`, and the lazy prefix binds to the first real `src`. A quoted value cannot cross its closing quote, so a script on the same line as the entry script is never swallowed. Only quoted `src` values are recognized. Matches that start inside a comment span are skipped.
- Comment spans come from `<!--.*?-->` matches found outside `<script>` and `<style>` bodies, so a comment opener inside inline script does not hide `</head>`.
- `src` is percent-decoded once before resolving. A decoded value for which `_has_control` is true, such as one containing `%00`, is left untouched. The resolved path is compared with `entry_source`.
- `export_static_spa` runs `_strip_entry_scripts` right after the `</head>` check, before `_output_directory` and before Bun.
- `export_static_spa` passes `exclude=template_path` to `_copy_public`.
- `_render_index_html` and the validation in `export_static_spa` both use `_head_close_match`.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| `vtb js build --target static` / `vtb dev` static flow | `export_static_spa` -> `_strip_entry_scripts` -> `_write_document` -> `_render_index_html` | Template file under `frontend_root` |
| `vtb js build --target tauri` | `export_tauri_spa` -> `export_static_spa` | Same |
| `export_static_spa` | `_copy_public(exclude=template_path)` | Public directory |

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Behavior |
| --- | --- |
| `<script type="module" src="/src/main.tsx"></script>` and the entry is `<frontend_root>/src/main.tsx` | Removed |
| `src="./src/main.tsx"` in `<frontend_root>/index.html` | Removed |
| `src="src/main.tsx"` in `<frontend_root>/web/index.html` | Resolves to `web/src/main.tsx`. Kept unless that is the entry. |
| `src="/src/other.ts"` (a configured entry that this export does not build) | Kept |
| `src="https://cdn.example.test/x.js"`, `src="//cdn/x.js"`, or `src="/src/main.tsx?v=1"` | Kept |
| `<script type="module" src="/src/main.tsx" data-src="x"></script>` | The `src` value is `/src/main.tsx`, so the element is removed. |
| `<script data-src="/src/main.tsx"></script>` with no `src` | Kept |
| `src='/src/main.tsx'` or `SRC="/src/main.tsx"` | Removed |
| `srcset=`, `x-src=`, or `@src=` naming the entry | Kept |
| `<script src="/analytics.js">init()</script><script type="module" src="/src/main.tsx"></script>` on one line | Only the entry script is removed. |
| `src="../src/main.tsx"` in `<frontend_root>/web/index.html` | Removed |
| `<script>const m="<!--";</script>` in `<head>` with a later `<!-- note -->` | The real `</head>` is still found. |
| `src="/src/main%00.tsx"` | Kept. No `ValueError` from path resolution. |
| Entry script inside `<!-- -->` | Kept |
| Template at `<public>/index.html` or `<public>/shell.html` | Used as the shell and not copied. Other public files are still copied. |
| `<public>/manifest.json` (stock Create React App) | Still raises `Static public file collides with a generated output: manifest.json`. Rename it, for example to `manifest.webmanifest`. |
| Re-export into the same `outdir` | The ownership record matches, so publishing succeeds. |
| `<!-- </head> -->` before the real `</head>` | Injection lands before the real `</head>`. |
| Only a commented `</head>` | `ValueError("HTML template must contain a closing </head> tag")`. The previous output is unchanged. |

### 2.5 Acceptance Scenarios

1. A Vite layout (`frontend_root = "frontend"`, `html_template = "index.html"`, body script `/src/main.ts`) exports an `index.html` that has no `src/main.ts` reference and has one hashed module script with `integrity`.
2. A Create React App layout (`html_template = "public/index.html"` with `%PUBLIC_URL%` replaced, `root_id = "root"`, `public/favicon.ico`, and the PWA manifest renamed to `public/manifest.webmanifest`) exports twice into the same `outdir` without errors. `favicon.ico` and `manifest.webmanifest` are copied.
3. `export_tauri_spa` with the Vite template writes `./main-<hash>.js` tags into `native-dist/index.html`.

### 2.6 Alternatives Considered

- Rejecting templates that load the entry source was rejected because users would need separate dev and build shells.
- Replacing the script in place was rejected because it would put module tags in `<body>` and need a second injection point.
- Template placeholders for `title` and `root_id` (for example `%VERTEBRA_TITLE%`) were rejected as a new template language with little gain.
- A full HTML parser was rejected. A comment-aware regex covers the conventional shells, and the stdlib parser does not preserve the original markup.

### 2.7 Non-Goals / Out-of-Scope

- Create React App `%PUBLIC_URL%` and other placeholders.
- Allowing a public `manifest.json` next to the generated asset manifest.
- Rewriting other absolute URLs in the template, such as `/favicon.svg`, for the Tauri `./` base.
- `SPAConfig` runtime shell defaults.
- Validating that the template contains an element with `id="<root_id>"`.

### 2.8 Failure Modes / Invariants

- Template markup outside removed script elements and the injected block is byte-for-byte preserved.
- With no `html_template`, the default shell output is unchanged.
- Build-time only.

## 3. Documentation & OKF Knowledge Plan

`[4/4 files documented]`, owned by `spa-build-config:ch02:t02`:

- [x] `docs/usage/frontend-and-ssr.md`: template rules (entry-script removal, `public/` templates, renaming `public/manifest.json`, the template owns title and mount element).
- [x] `docs/changelog/index.md`: fixes for Vite and Create React App templates.
- [x] `CHANGELOG.md`: the same bullets with identical text.
- [x] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: Static SPA export paragraph.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R5, R6, R7 | `spa-build-config:ch02:t01` |
| Docs | `spa-build-config:ch02:t02` |

## 5. Implementation Plan

- [x] [21214988a] spa-build-config:ch02:t01 — Template entry-script removal, public skip, comment-safe head (tasks/t01-template-compat.md)
- [x] [030a9cb91] spa-build-config:ch02:t02 — HTML shell docs and knowledge (tasks/t02-docs-html-shell.md)

**Chapter Recovery Checkpoint** (`< 60s`):

```bash
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync ruff format --check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync mypy src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- State: completed. Both tasks are implemented and verified; the chapter awaits independent review.
- Next: ch03-worker-entries.

[^issue-312]: https://github.com/cofin/vertebra/issues/312
[^static-export]: repo:src/py/vertebra/build/spa.py::export_static_spa
[^render-index]: repo:src/py/vertebra/build/spa.py::_render_index_html
[^copy-public]: repo:src/py/vertebra/build/spa.py::_copy_public
[^tauri-export]: repo:src/py/vertebra/build/tauri.py::export_tauri_spa
[^vite-index]: https://vite.dev/guide/#index-html-and-project-root
