---
type: Task
id: "spa-build-config:ch03:t03"
chapter_id: ch03-worker-entries
title: Worker docs and knowledge
description: Document the manifest target field, the AssetManifest.worker_paths lookup for CrossOriginIsolationPolicy, and .js worker specifier mapping.
status: stable
state: completed
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["spa-build-config:ch03:t01", "spa-build-config:ch03:t02"]
read_set:
  - .agents/bundles/specs/spa-build-config/spec.md
  - .agents/bundles/specs/spa-build-config/chapters/ch03-worker-entries/spec.md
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
estimated_loc: 55
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 62616f14d961fb3ccaa8716287041696d5e59899
last_verified_at: "2026-12-11T01:34:11Z"
last_verified_commit: 62616f14d961fb3ccaa8716287041696d5e59899
verification_evidence: "flow okf validate .agents/bundles 0 errors; changelog top-section diff empty"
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
tags: [docs, okf, workers, isolation]
---

## Objective & Scope Boundary

Describe the ch03 worker manifest and isolation behavior in present tense.
Out of scope: path rules (ch01) and template docs (ch02).

## Bounded Read Manifest

- `docs/usage/frontend-and-ssr.md`[^frontend-docs], the "Threaded WebAssembly" section and its worker paragraph.
- `docs/changelog/index.md`[^changelog], the top unreleased section.
- `CHANGELOG.md`[^root-changelog], the same section. Nothing syncs it with `docs/changelog/index.md`.
- `bundler-and-client-sdk.md`[^bundler-knowledge], the `vertebra.build` table and the Static SPA export paragraph.

## Contracts & Edge Cases

- User guide: after the fixed-`output` sentence, add the hashed alternative with the `AssetManifest.from_file(...).worker_paths("/lab/")` example from root spec section 2.4.
- User guide: say that browsers sending `Sec-Fetch-Dest: worker` already get the embedder header for any worker script, and that `worker_paths` lists workers explicitly.
- User guide: say that `new URL("./worker.js", import.meta.url)` also matches a configured `worker.ts` entry.
- Changelog: in both `docs/changelog/index.md` and `CHANGELOG.md`, with identical text, under `### Added`, `ManifestEntry.target` and `AssetManifest.worker_paths()`. Under `### Fixed`, the `.js` specifier mapping.
- Knowledge: add an `AssetManifest`, `ManifestEntry`, and `ManifestTarget` row to the `vertebra.build` table that links `build/_assets.py` and names `ManifestEntry.target` (`ManifestTarget`) and `AssetManifest.worker_paths(prefix)`. Add a matching `sources` entry with `id: src-build-assets-py` and `resource: repo:src/py/vertebra/build/_assets.py::AssetManifest`, plus a `[^src-build-assets-py]` footnote in the chapter's `` `path` — description`` form. This follows the chapter's `src-build-<file>-py` convention. Add one sentence to the Static SPA export paragraph.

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
- The chapter spec section 3 counter reads `[4/4 files documented]`, and the root spec section 3 counter reads `[6/6 files documented]`.
- The docs example runs as written against a real build output.

[^frontend-docs]: repo:docs/usage/frontend-and-ssr.md
[^changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
[^bundler-knowledge]: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
