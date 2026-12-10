---
type: Task
id: "ch04-build-pipeline-and-webmcp:t10"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Update frontend guides, TypeScript SDK reference, and OKF bundler knowledge chapter"
description: "Document frontend_root, HTML shell template options, dedicated worker targets, and WebMCP server confirmation options across user docs and the OKF frontend domain chapter."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch04-build-pipeline-and-webmcp:t04"
  - "ch04-build-pipeline-and-webmcp:t07"
  - "ch04-build-pipeline-and-webmcp:t09"
read_set:
  - "docs/usage/frontend-and-ssr.md:29-185"
  - "docs/reference/typescript-client.md:215-268"
  - ".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:97-170"
files:
  - docs/usage/frontend-and-ssr.md
  - docs/reference/typescript-client.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
tests: []
estimated_loc: 110
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-docs-frontend
    resource: docs/usage/frontend-and-ssr.md
    title: "Frontend bundler, SSR, and cross-origin isolation user guide"
  - id: src-docs-ts-ref
    resource: docs/reference/typescript-client.md
    title: "TypeScript SDK reference"
  - id: src-okf-frontend
    resource: .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "OKF frontend bundler and client SDK domain chapter"
tags:
  - docs
  - okf
  - frontend
  - webmcp
completed_at: 2026-12-09T23:30:01Z
blocked_reason: null
---

# Task t10: Update Frontend Guides, TypeScript SDK Reference, and OKF Bundler Knowledge Chapter

## Objective & Scope Boundary

Synchronize user documentation and the OKF frontend domain chapter after `t04`, `t07`, and `t09` land. Write user docs for new readers without contributor `make` commands, and keep OKF truth blocks under 40 lines with zero standalone `---` body rules.

## Bounded Read Manifest

- `docs/usage/frontend-and-ssr.md:29-185`: Inspect multi-entry TOML examples, static build commands, `CrossOriginIsolationPolicy` guidance, and lines 130-180 (`public/worker.js` and `new Worker("/lab/worker.js")` examples superseded by `target = "worker"`).
- `docs/reference/typescript-client.md:215-268`: Inspect `MCPClient` and `registerWebMCPTools` export tables and cancellation notes.
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:97-170`: Inspect the truth block, `vertebra.build` table, WebMCP row, and Static SPA export section.

## Contracts & Edge Cases

- `docs/usage/frontend-and-ssr.md` [^src-docs-frontend]:
  - Document `frontend_root` (and `frontend-root`, `js_dir`, `js-dir` spellings) in `[tool.vertebra]` showing `frontend/` anchoring `package.json`, `node_modules/`, `public/`, `tsconfig.json`, and JS tests while `outdir` and `.vertebra/` stay at project root.
  - Document `title`, `root_id`, and `html_template` (`</head>` injection point) for static SPA exports.
  - Update the Threaded WebAssembly worker section (lines 130-180) to document `target = "worker"` under `[[tool.vertebra.entries]]` alongside `new Worker(new URL(..., import.meta.url), { type: "module" })` and `CrossOriginIsolationPolicy.worker_paths`, replacing the plain `public/worker.js` instructions.
- `docs/reference/typescript-client.md` [^src-docs-ts-ref]:
  - Update `MCPCallOptions` to document `meta` (`_meta` forwarding).
  - Update `RegisterWebMCPOptions` and add `WebMCPConfirmationHandler`, `WebMCPConfirmationMode`, `WebMCPConfirmationRequest`, `WebMCPConfirmationDecisionContext`, and `WebMCPConfirmationApprover` documenting `confirmationEndpoint`, `confirmationMode`, `csrf`, `approveConfirmation`, and the single-retry `-32003` flow.
  - Use post-`ch01` `MCPClient`/`A2AClient` names consistently.
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` [^src-okf-frontend]:
  - Update truth block and tables for `frontend_root`, HTML shell customization, `"worker"` target, `./csrf` fallback parity, and WebMCP `-32003` confirmation loop.
  - Preserve valid `sources[]` and matching `[^id]:` footnotes.

## Test Matrix

- Verify Zensical documentation build, link integrity, and CLI/docstring checks via `make docs`.
- Verify OKF bundle formatting and link integrity via `make review-check`.

## Verification

```bash
make docs
make review-check
```

## Acceptance Criteria

- [ ] `docs/usage/frontend-and-ssr.md` documents `frontend_root`, `title`/`root_id`/`html_template`, and `target = "worker"` with `CrossOriginIsolationPolicy.worker_paths` and zero contributor `make` commands.
- [ ] `docs/reference/typescript-client.md` documents `MCPCallOptions.meta` and all new `RegisterWebMCPOptions` confirmation options using final `MCP*` names.
- [ ] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` reflects all `ch04` changes with intact truth block, links, and footnotes.
- [ ] `make docs` and `make review-check` exit cleanly.

[^src-docs-frontend]: `docs/usage/frontend-and-ssr.md` — Frontend bundler, SSR, and cross-origin isolation user guide.
[^src-docs-ts-ref]: `docs/reference/typescript-client.md` — TypeScript SDK reference.
[^src-okf-frontend]: `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` — OKF frontend bundler and client SDK domain chapter.
