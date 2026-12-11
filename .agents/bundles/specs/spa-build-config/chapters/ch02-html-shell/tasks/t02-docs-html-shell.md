---
type: Task
id: "spa-build-config:ch02:t02"
chapter_id: ch02-html-shell
title: HTML shell docs and knowledge
description: Document template entry-script removal, public-directory templates, comment-safe injection, and template ownership of title and mount element.
status: stable
state: completed
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["spa-build-config:ch02:t01"]
read_set:
  - .agents/bundles/specs/spa-build-config/chapters/ch02-html-shell/spec.md
  - docs/usage/frontend-and-ssr.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
files:
  - docs/usage/frontend-and-ssr.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
tests: []
estimated_loc: 35
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 030a9cb91f6bf0c79e2a916e59762fb1023e92a6
last_verified_at: "2026-12-11T01:51:54Z"
last_verified_commit: dab67796d396f125d7aafc7e595acb2ee92b3da1
verification_evidence: "flow okf validate .agents/bundles 0 errors; changelog 0.12.0 section diff empty"
sources:
  - id: frontend-docs
    resource: repo:docs/usage/frontend-and-ssr.md
    title: "Frontend, SSR, and static export user guide"
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "User-facing changelog"
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: "Repository root changelog, a hand-maintained copy of docs/changelog/index.md"
  - id: bundler-knowledge
    resource: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "Frontend bundler knowledge chapter"
tags: [docs, okf, frontend, html]
---

## Objective & Scope Boundary

Describe the ch02 template behavior in present tense.
Out of scope: path rules (ch01) and worker docs (ch03).

## Bounded Read Manifest

- `docs/usage/frontend-and-ssr.md`[^frontend-docs], the `html_template` bullet list.
- `docs/changelog/index.md`[^changelog], the top unreleased section that ch01 created.
- `CHANGELOG.md`[^root-changelog], the same section. Nothing syncs it with `docs/changelog/index.md`.
- `bundler-and-client-sdk.md`[^bundler-knowledge], the Static SPA export paragraph.

## Contracts & Edge Cases

- User guide: say that a Vite-style `index.html` works unchanged. The script that loads the configured entry source is dropped and replaced by the hashed bundle tags.
- User guide: say that `src="/..."` resolves from `frontend_root` and other relative values resolve from the template directory.
- User guide: say that a template under `public/` is used as the shell and is not copied as a static file.
- User guide: say that a Create React App `public/index.html` needs `%PUBLIC_URL%` replaced. Say that `public/manifest.json` must be renamed, for example to `manifest.webmanifest` with an updated `<link rel="manifest">`, because the build writes its own `manifest.json`.
- User guide: say the template keeps its own `<title>` and mount element. `title` and `root_id` apply to the generated default shell.
- Changelog: add the same text in `docs/changelog/index.md` and `CHANGELOG.md`: one `### Fixed` bullet for Vite templates and templates stored in `public/`.
- Knowledge: add the same facts to the Static SPA export paragraph in one or two sentences.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `diff <(awk '/^## /{n++} n==1' CHANGELOG.md) <(awk '/^## /{n++} n==1' docs/changelog/index.md)` | No output. The top section of both changelogs is identical. |
| `flow okf validate .agents/bundles` | No new findings in `bundler-and-client-sdk.md`. |

## Verification

```bash
flow okf validate .agents/bundles
diff <(awk '/^## /{n++} n==1' CHANGELOG.md) <(awk '/^## /{n++} n==1' docs/changelog/index.md)
```

## Acceptance Criteria

- Every changelog bullet this task adds appears with identical text in `docs/changelog/index.md` and `CHANGELOG.md`, and the `diff` check prints nothing.
- The chapter spec section 3 counter reads `[4/4 files documented]`.
- The docs describe only current behavior.

[^frontend-docs]: repo:docs/usage/frontend-and-ssr.md
[^changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
[^bundler-knowledge]: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
