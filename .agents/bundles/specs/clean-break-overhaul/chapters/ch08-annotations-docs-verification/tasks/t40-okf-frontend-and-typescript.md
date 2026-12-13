---
type: Task
id: "ch08:t40"
chapter_id: ch08-annotations-docs-verification
title: "Curate frontend bundler/HMR, client SDK domain, and TypeScript pattern chapters"
description: "Update bundler-hmr-and-ssr.md, bundler-and-client-sdk.md, and client-and-adapter-subpaths.md for unified Rust hmr.rs + /__vertebra/hmr-boot.js, ImportMapGenerator subpath mappings, minified @vertebra/client without wheel sourcemaps, split src/acp and src/agent/a2ui, and preserved 18 root exports."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md:85-177"
  - ".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:90-215"
  - ".agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md:90-201"
files:
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
tests: []
estimated_loc: 170
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: frontend-arch
    resource: "repo:.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md"
    title: "Bundler, HMR, and SSR architecture chapter"
  - id: frontend-domain
    resource: "repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md"
    title: "Frontend bundler and client SDK domain chapter"
  - id: ts-patterns
    resource: "repo:.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md"
    title: "TypeScript client SDK pattern chapter"
tags:
  - okf-docs
  - frontend
  - hmr
  - typescript
---

# ch08:t40 — Curate Frontend Bundler/HMR, Client SDK Domain, and TypeScript Pattern Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md`, `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`, and `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md` to document shipped `ch07` HMR, import-map, and `@vertebra/client` contracts[^frontend-arch][^frontend-domain][^ts-patterns].

## Bounded Read Manifest

- `.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md:85-177` — `ImportMapGenerator`, `BuildOrchestrator`, and dev watcher wiring.
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:90-215` — HMR channels, `DevMiddleware`, and client SDK runtime features.
- `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md:90-201` — root barrel exports, `tsup.config.ts`, and framework adapter optimizations.

## Contracts & Edge Cases

- **`bundler-hmr-and-ssr.md`**: Document `ImportMapGenerator` explicit subpath mapping (`@vertebra/client/react` -> `/__vertebra/client/react/index.js` and `../chunk-*.js` resolution), `vtb dev` `hmr_base_url` wiring, and `BuildOrchestrator` `CodegenWatcher` + `HmrNotifier` dev loop.
- **`bundler-and-client-sdk.md`**: Document unified Rust `hmr.rs` (`/__vertebra/hmr`, `/__vertebra/hmr/signal`, `/__vertebra/hmr-boot.js`, 20 s keepalive), CSP-safe external script injection with recalculated `content-length`, removal of `DevMiddleware` `/__vertebra/ws`, `QueryCache.versionOf(key)`, lazy `HttpClient.subscribe()`, copy-on-write A2UI pointer updates, and synchronous ACP dispatch.
- **`client-and-adapter-subpaths.md`**: Document `minify: true`, `sourcemap: false` (no wheel sourcemaps), split `src/acp/` and `src/agent/a2ui/` modules, shared `src/internal/abort.ts` and `src/agent/json.ts`, removal of dead `computeBackoffDelay` re-export in `src/client/types.ts`, plain `Injectable(...)(ClientService)`, Vue `shallowRef`, stable React hook identities, Svelte `selectField`, lazy `SessionStore` `localStorage` read, and preservation of all 18 root exports in `src/ts/vertebra-client/src/index.ts`.
- Update all `sources[].resource` paths (keeping thin barrels `src/acp.ts` and `src/agent/a2ui.ts` plus new split submodules), keep truth blocks `<= 40` lines, and stamp `verified[0].at >= generated.at` (OKF section 5.3 trust currency).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 3 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
```

## Acceptance Criteria

- [x] All three frontend and TypeScript chapters match shipped `ch07` code and paths with `verified[0].at >= generated.at`.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero errors.
