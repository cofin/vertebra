---
type: Task
id: static-files-plugin:t04
chapter_id: null
title: Document static and SPA serving and sync knowledge chapters
description: Add a usage guide section for StaticFilesPlugin and SPAPlugin, link it from the static SPA export guide, update the framework reference and changelog line, and sync three knowledge chapters to current behavior.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [static-files-plugin:t01, static-files-plugin:t02, static-files-plugin:t03]
read_set:
  - docs/usage/frontend-and-ssr.md
  - docs/usage/native-webview.md
  - docs/reference/framework.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
  - src/py/vertebra/framework/static.py
files:
  - docs/usage/frontend-and-ssr.md
  - docs/usage/native-webview.md
  - docs/reference/framework.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
tests: []
estimated_loc: 140
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: static-plugin
    resource: repo:src/py/vertebra/framework/static.py::StaticFilesPlugin
    title: "Native static files plugin"
  - id: spa-config
    resource: repo:src/py/vertebra/framework/static.py::SPAConfig
    title: "Native SPA configuration"
  - id: usage-guide
    resource: repo:docs/usage/frontend-and-ssr.md
    title: "Frontend, bundler, and SSR usage guide"
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: "Hand-maintained root changelog that mirrors docs/changelog/index.md"
  - id: routing-chapter
    resource: repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md
    title: "Framework routing and static serving knowledge chapter"
tags: [static-files, spa, docs, knowledge]
---

# t04 — Docs and Knowledge Sync

## Objective & Scope Boundary

Document the plugins for application authors and record current behavior in the knowledge bundle (spec R8, section 3).
Edit only the eight files listed. Public docs carry no task ids, planning labels, or internal paths.

## Bounded Read Manifest

- `docs/usage/frontend-and-ssr.md` [^usage-guide] — the static SPA export text near "Static SPA exports" and the threaded WebAssembly section.
- `docs/usage/native-webview.md` — the `vtb js build --target static` instructions; `docs/usage/index.md` sends "Static SPAs" readers here.
- `docs/reference/framework.md` — the static paragraph above the `vertebra.framework.static` API entries.
- `docs/changelog/index.md` — the 0.12.0 `#308` line.
- `CHANGELOG.md` — the same 0.12.0 `#308` line in the hand-maintained root copy; nothing syncs it from the docs page [^root-changelog].
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md` — section 2, "Static Files & SPA Serving" [^routing-chapter].
- `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` — the offload bullet list.
- `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` — "Operational Boundaries".
- `src/py/vertebra/framework/static.py` — confirm field names and defaults before writing examples [^static-plugin] [^spa-config].

## Contracts & Edge Cases

- Usage guide section "Serving static files and SPAs":
  - A `StaticFilesPlugin(StaticFilesConfig(path="/assets", directories=("static/dist",)))` example.
  - An `SPAPlugin(SPAConfig(directory="dist", exclude_prefixes=("/api", "/ws", "/mcp", "/.well-known")))` example serving a static build, plus `ProblemDetailsPlugin` so excluded misses return Problem Details.
  - A manifest shell example with `manifest`, `csp_nonce` as a callable, and Early Hints.
  - One short paragraph each on precompressed sidecars and `Vary`, fingerprinted immutable caching, `.wasm` as `application/wasm`, and blocked metadata files.
  - Say that HTML fallback needs `Accept: text/html` or `Sec-Fetch-Dest: document`, so JSON clients get 404.
- `native-webview.md`: after the static build instructions, add one sentence linking to the frontend-and-ssr "Serving static files and SPAs" section for serving the build from a `Vertebra` app.
- Reference paragraph: add that fallback 404s use the app's exception handlers, that both runtimes share one extension table, and that Windows device names are blocked.
- Changelog: amend the existing 0.12.0 `#308` line in place in both `docs/changelog/index.md` and `CHANGELOG.md`. The two bullets are byte-identical. Do not add a second entry.
- Knowledge chapters: present tense, keep `sources:` and `[^id]:` footnotes 1:1, add the extension table once in `routing-and-app.md`, link to it from the other chapters, and append a `verified:` entry only at closeout.
- `plugin-limitations.md`: whole-file reads and no `Range` in the Python fallback, the HTML charset difference, and unlisted extensions served as `application/octet-stream`. Add one line saying protected names (metadata files, `.vertebra/`, Windows device names such as `lpt1` or `aux`) shadow native routes under a plugin mounted at `/` in both runtimes, and recommend listing route prefixes such as `/api` in `exclude_prefixes`.
- `protocol-and-offload-modules.md`: protected paths return an empty 404 from the asset manager, parent segments fall through to routing, and `mime_for_path` mirrors the Python table.

## Test Matrix

| Check | Command | Expectation |
| --- | --- | --- |
| Changelog copies match | `diff <(grep -F '#308' CHANGELOG.md) <(grep -F '#308' docs/changelog/index.md)` | No output, exit 0 |
| OKF bundle | `make review-check` | Exit 0 |
| OKF validator | `flow okf validate .agents/bundles` | No findings in the three edited chapters |
| Docs build | `make docs` (at `/flow:finish`) | Builds without broken references |

## Verification

```bash
diff <(grep -F '#308' CHANGELOG.md) <(grep -F '#308' docs/changelog/index.md)
make review-check
flow okf validate .agents/bundles
```

## Acceptance Criteria

- Section 3 of the spec reads `[8/8 files documented]` after sync.
- Usage examples use only public imports (`vertebra`, `vertebra.framework.static`, `vertebra.framework.problem_details`).
- No public page mentions task ids, planning labels, or internal tooling.

[^static-plugin]: repo:src/py/vertebra/framework/static.py::StaticFilesPlugin
[^spa-config]: repo:src/py/vertebra/framework/static.py::SPAConfig
[^usage-guide]: repo:docs/usage/frontend-and-ssr.md
[^root-changelog]: repo:CHANGELOG.md
[^routing-chapter]: repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md
