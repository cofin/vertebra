---
type: Task
id: "spa-build-config:ch01:t03"
chapter_id: ch01-frontend-root
title: Path resolution docs and knowledge
description: Document the frontend-first and project-root path rules, the internal NODE_PATH handling, and the Tauri public_dir rule in the user guide, changelog, and frontend knowledge chapters.
status: stable
state: completed
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["spa-build-config:ch01:t01", "spa-build-config:ch01:t02"]
read_set:
  - .agents/bundles/specs/spa-build-config/spec.md
  - .agents/bundles/specs/spa-build-config/chapters/ch01-frontend-root/spec.md
  - docs/usage/frontend-and-ssr.md
  - docs/usage/native-webview.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
files:
  - docs/usage/frontend-and-ssr.md
  - docs/usage/native-webview.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
tests: []
estimated_loc: 70
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 90b5a538868a20fee870909aa981b3640e2a0090
last_verified_at: "2026-12-11T01:48:48Z"
last_verified_commit: 9de67be758b515c68e96c9c792b9b5ed6fe42b43
verification_evidence: "flow okf validate .agents/bundles 0 errors; changelog 0.12.0 section diff empty"
sources:
  - id: frontend-docs
    resource: repo:docs/usage/frontend-and-ssr.md
    title: "Frontend, SSR, and static export user guide"
  - id: webview-docs
    resource: repo:docs/usage/native-webview.md
    title: "Native webview and Tauri target guide"
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "User-facing changelog"
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: "Repository root changelog, a hand-maintained copy of docs/changelog/index.md"
  - id: bundler-knowledge
    resource: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "Frontend bundler knowledge chapter"
  - id: limitations-knowledge
    resource: repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
    title: "Client, bundler, WASM, and packaging limitations"
tags: [docs, okf, frontend]
---

## Objective & Scope Boundary

Bring user docs and OKF chapters in line with ch01 behavior, in present tense.
Out of scope: template and worker docs, which ch02 and ch03 own.

## Bounded Read Manifest

- `docs/usage/frontend-and-ssr.md`[^frontend-docs], section "Frontend root & HTML shell customization".
- `docs/usage/native-webview.md`[^webview-docs], section "Tauri target configuration and diagnostics".
- `docs/changelog/index.md`[^changelog], top section.
- `CHANGELOG.md`[^root-changelog], the same section. Nothing syncs it with `docs/changelog/index.md`.
- `bundler-and-client-sdk.md`[^bundler-knowledge], "Static SPA export" and the `vertebra.build` table.
- `client-and-packaging-limitations.md`[^limitations-knowledge], "Operational Boundaries".

## Contracts & Edge Cases

- User guide: replace the one-sentence resolution note with a short table. Frontend-first with a project-prefixed fallback applies to `entry`, `[[tool.vertebra.entries]].src`, `html_template`, and `[tool.vertebra.tauri].public_dir`; these reject absolute paths, `..`, and symlinks. `js.tsconfig` uses the same lookup order and also accepts an absolute path. Project root applies to `outdir`, `codegen_output`, `conf_path`, and `frontend_dist`.
- User guide: one sentence saying static and Tauri builds resolve packages from `<frontend_root>/node_modules` for every source, including generated code, with no `NODE_PATH`.
- Native webview guide: state that `public_dir` resolves from `frontend_root` first, must not contain `frontend_root` or overlap its `src/` or `node_modules/`, and link the path table in `frontend-and-ssr.md`.
- Changelog: add two `### Fixed` bullets under the top unreleased heading in both `docs/changelog/index.md` and `CHANGELOG.md`, with identical text. The Tauri bullet says that `public_dir` values with `..` segments or backslashes, such as `"assets/../desktop"`, now raise an error. Create `## Unreleased` above `## 0.12.0` in both files if it is missing. Do not mention planning, tasks, or internal tooling.
- Knowledge: update the Static SPA export paragraph. Add a limitation bullet saying the native `--target assets` bundler, `vtb js typecheck`, and `vtb js test` do not add `<frontend_root>/node_modules` for sources outside `frontend_root`.
- Keep OKF frontmatter valid. Add `sources` entries and footnotes only for newly cited files. Use no standalone `---` body rules.
- Follow `docs/` rules: conceptual prose and no contributor `make` commands.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `diff <(awk '/^## /{n++} n==1' CHANGELOG.md) <(awk '/^## /{n++} n==1' docs/changelog/index.md)` | No output. The top section of both changelogs is identical. |
| `flow okf validate .agents/bundles` | No new errors or warnings in the two knowledge chapters. |
| Manual read | Every documented rule matches chapter spec section 2. |

## Verification

```bash
flow okf validate .agents/bundles
diff <(awk '/^## /{n++} n==1' CHANGELOG.md) <(awk '/^## /{n++} n==1' docs/changelog/index.md)
```

## Acceptance Criteria

- Every changelog bullet this task adds appears with identical text in `docs/changelog/index.md` and `CHANGELOG.md`, and the `diff` check prints nothing.
- `[6/6]` ch01 documentation targets are updated, and the chapter spec section 3 counter reads `[6/6 files documented]`.
- No doc text describes past behavior or uses history framing.

[^frontend-docs]: repo:docs/usage/frontend-and-ssr.md
[^webview-docs]: repo:docs/usage/native-webview.md
[^changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
[^bundler-knowledge]: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
[^limitations-knowledge]: repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
