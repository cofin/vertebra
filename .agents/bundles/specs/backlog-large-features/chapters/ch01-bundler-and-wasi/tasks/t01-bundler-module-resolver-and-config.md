---
type: Task
id: "ch01:t01"
chapter_id: ch01-bundler-and-wasi
title: "Issue #397 (part 1): Add ModuleResolver and ModuleGraph"
description: "Implement relative, tsconfig.json paths/baseUrl, explicit alias, external pass-through, and node_modules ESM/CJS resolution with Oxc import scanning in resolver.rs."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-bundler/src/lib.rs:1-32"
  - "src/rs/vertebra-bundler/src/test_runner.rs:923-1060"
files:
  - src/rs/vertebra-bundler/src/resolver.rs
  - src/rs/vertebra-bundler/src/lib.rs
tests:
  - src/rs/vertebra-bundler/src/resolver.rs
estimated_loc: 205
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b606452c4
sources:
  - id: bundler-lib
    resource: "repo:src/rs/vertebra-bundler/src/lib.rs::_bundler"
    title: "vertebra._bundler module declarations"
  - id: test-runner-resolver
    resource: "repo:src/rs/vertebra-bundler/src/test_runner.rs::resolve_package_entry"
    title: "Reference probe and package.json entry resolution"
tags:
  - bundler
  - resolver
  - rust
completed_at: 2026-12-17T15:02:17Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement the module resolution and graph discovery layer for GitHub issue `#397` inside `src/rs/vertebra-bundler/src/resolver.rs` and declare `pub mod resolver;` in `src/rs/vertebra-bundler/src/lib.rs`. Do not edit `config.rs`, `bundler.rs`, `test_runner.rs`, or Python files in this task (`BundleConfig` expansion is owned by `ch01:t02` alongside `bundler.rs` so `cargo clippy --all-targets` and `cargo test` stay green in every task).

## Bounded Read Manifest

- `src/rs/vertebra-bundler/src/lib.rs:1-32` — crate module declarations and re-exports.
- `src/rs/vertebra-bundler/src/test_runner.rs:923-1060` — existing file extension probing, `package.json` `exports`/`module`/`main` lookup, and scoped specifier splitting conventions.

## Symbol & Signature Contracts

- **`src/rs/vertebra-bundler/src/resolver.rs`**:
  - `pub(crate) enum ModuleFormat { Esm, Cjs, Json }`
  - `pub(crate) struct ResolvedEdge { pub specifier: String, pub target: Option<usize> }` (`None` when marked external)
  - `pub(crate) struct ModuleNode { pub id: usize, pub path: PathBuf, pub source: String, pub format: ModuleFormat, pub imports: Vec<ResolvedEdge> }`
  - `pub(crate) struct ModuleGraph { pub entry_id: usize, pub modules: Vec<ModuleNode> }` (ordered dependency-first in DFS post-order with `entry_id` index)
  - `pub(crate) struct ModuleResolver`:
    - `pub(crate) fn new(project_root: Option<&Path>, aliases: &BTreeMap<String, String>, external: &[String]) -> Self`
    - `pub(crate) fn resolve_specifier(&self, importer: &Path, specifier: &str) -> Result<Option<PathBuf>>` (`Ok(None)` for configured `external` matches)
    - `pub(crate) fn build_graph(&self, entry: &Path) -> Result<ModuleGraph>`
  - Register `pub mod resolver;` in `src/rs/vertebra-bundler/src/lib.rs`.

## Edge Cases & Error Semantics

- **Resolution order**: (1) `external` exact or `<pkg>/*` prefix match -> `Ok(None)`; (2) explicit `aliases` (longest key first, exact or `<prefix>/*`); (3) `tsconfig.json` `compilerOptions.paths` and `baseUrl` discovered by walking upward from the importer (or `project_root`), supporting JSONC `//` line comments, `/* ... */` block comments, and trailing commas, plus exact and single-`*` wildcard patterns; (4) relative `./` / `../` / `.` / `..` paths with TS ESM `.js` -> `.ts`/`.tsx`/`.mts` remapping and `.ts`, `.tsx`, `.mts`, `.js`, `.jsx`, `.mjs`, `.cjs`, `.json`, and `index.*` directory probing; (5) upward `node_modules/` traversal resolving `package.json` `exports` (string, `"."` / `"./sub"` / `"./*"` wildcards, recursive `"import"` -> `"browser"` -> `"module"` -> `"require"` -> `"default"` condition resolution), then `module`, string `browser`, `main`, and `index.*`.
- **Format classification**: `.json` -> `ModuleFormat::Json`; `.cjs` -> `ModuleFormat::Cjs`; `.mjs`/`.mts`/`.ts`/`.tsx`/`.jsx` -> `ModuleFormat::Esm`; `.js` inspects nearest `package.json` `"type"` (`"module"` -> `Esm`, otherwise `Esm` if static `import`/`export` syntax is present and `Cjs` when `module.exports`/`exports.`/`require(` is used without ESM syntax).
- **Import extraction**: Use `oxc_parser::Parser` on each parsed module to collect static `ImportDeclaration`, `ExportNamedDeclaration` (`source`), `ExportAllDeclaration`, dynamic `ImportExpression` with string literal source, and CJS `require("...")` string literal calls. Ignore type-only `import type` / `export type` declarations as well as any `ImportDeclaration` or `ExportNamedDeclaration` whose specifier list is non-empty and consists solely of inline type-only specifiers (`import { type Foo } from "./mod"`, `export { type Bar } from "./mod"`).
- **Cycle and missing-module handling**: Track visited canonical `PathBuf -> usize` IDs before recursing so circular imports do not loop infinitely. Unresolved non-external specifiers fail loudly with `BundlerError::Transform(format!("Cannot resolve module '{specifier}' imported from '{}'", importer.display()))`.
- **Canonicalization**: Canonicalize resolved paths so `./sub/../util` and `./util.ts` deduplicate to one `ModuleNode`.

## Public-Seam Test Blueprint

- In `src/rs/vertebra-bundler/src/resolver.rs` (`mod tests`):
  - Relative `.ts`/`.tsx`/`.jsx`/`.js`->`.ts`/directory `index.ts` imports, `import type` omission, and inline type-only `import { type Foo } from "./mod"` / `export { type Bar } from "./mod"` omission.
  - `tsconfig.json` with comments, `baseUrl`, and `"@/*": ["src/*"]` wildcard alias resolution.
  - Explicit `aliases` override ahead of `tsconfig.json`.
  - External pass-through matching exact (`"react"`) and subpath prefix (`"react/jsx-runtime"`) returning `Ok(None)` from `resolve_specifier` and recording `ResolvedEdge { target: None, .. }` in `build_graph` without filesystem resolution.
  - Nested `node_modules` `package.json` conditional `exports` (`import` vs `default`) and `main` fallback.
  - Cycle handling (`a.ts` <-> `b.ts`) producing two distinct nodes without infinite recursion.
  - Missing specifier returning `Err(BundlerError::Transform(_))` naming both the missing specifier and importer path.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-bundler --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler resolver::tests
```

## Acceptance Criteria

- [x] `ModuleResolver` resolves relative, `tsconfig.json` path-alias, explicit alias, `external` pass-through, and `node_modules` ESM/CJS specifiers and extracts `ModuleGraph` nodes via `oxc_parser`.
- [x] `.jsx` files classify as `ModuleFormat::Esm` and inline type-only import/export specifiers are skipped without creating runtime edges.
- [x] `cargo clippy -p vertebra-bundler --all-targets -- -D warnings` and `resolver::tests` pass with zero errors or warnings.

## Notes & Discoveries

`oxc_parser` and `serde_json` are already in `src/rs/vertebra-bundler/Cargo.toml`; no new external crates are required for `resolver.rs`.
