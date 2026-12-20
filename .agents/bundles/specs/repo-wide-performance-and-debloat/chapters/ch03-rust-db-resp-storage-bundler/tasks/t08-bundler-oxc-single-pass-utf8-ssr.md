---
type: Task
id: "ch03:t08"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Optimize vertebra-bundler Oxc single-pass, UTF-8/CSS safety, and SSR pool"
description: "Fix O(N^2) bundle newline scan, adopt single-pass Oxc parsing with oxc_ast_visit (-900-1,050 LOC), cache tsconfig/package reads, fix declarations UTF-8 panic and css UTF-8/calc() corruption, and upgrade SSRPool cache to RwLock."
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-bundler/Cargo.toml
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/css.rs
  - src/rs/vertebra-bundler/src/declarations.rs
  - src/rs/vertebra-bundler/src/linker/live_bindings.rs
  - src/rs/vertebra-bundler/src/linker/mod.rs
  - src/rs/vertebra-bundler/src/linker/rewrite.rs
  - src/rs/vertebra-bundler/src/linker/visit.rs
  - src/rs/vertebra-bundler/src/resolver/mod.rs
  - src/rs/vertebra-bundler/src/resolver/package.rs
  - src/rs/vertebra-bundler/src/resolver/scanner.rs
  - src/rs/vertebra-bundler/src/resolver/tsconfig.rs
  - src/rs/vertebra-bundler/src/ssr.rs
files:
  - src/rs/vertebra-bundler/Cargo.toml
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/css.rs
  - src/rs/vertebra-bundler/src/declarations.rs
  - src/rs/vertebra-bundler/src/linker/live_bindings.rs
  - src/rs/vertebra-bundler/src/linker/mod.rs
  - src/rs/vertebra-bundler/src/linker/rewrite.rs
  - src/rs/vertebra-bundler/src/linker/visit.rs
  - src/rs/vertebra-bundler/src/resolver/mod.rs
  - src/rs/vertebra-bundler/src/resolver/package.rs
  - src/rs/vertebra-bundler/src/resolver/scanner.rs
  - src/rs/vertebra-bundler/src/resolver/tsconfig.rs
  - src/rs/vertebra-bundler/src/ssr.rs
tests:
  - src/rs/vertebra-bundler/src/linker/tests.rs
  - src/rs/vertebra-bundler/src/resolver/tests.rs
estimated_loc: 1750
plan_revision: 3
plan_commit: f9db7db3
commit: 8562c156
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Bundler Oxc single-pass, UTF-8/CSS fixes, and SSR pool audit"
  - id: rs-bundler-linker
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs
    title: "Oxc linker O(N^2) newline scan and second Oxc parse"
  - id: rs-bundler-visit
    resource: repo:src/rs/vertebra-bundler/src/linker/visit.rs
    title: "Manual 592-line MutAstVisitor AST walker"
  - id: rs-bundler-scanner
    resource: repo:src/rs/vertebra-bundler/src/resolver/scanner.rs
    title: "Manual 666-line ImportScanner AST walker"
  - id: rs-bundler-decl
    resource: repo:src/rs/vertebra-bundler/src/declarations.rs
    title: "TypeDeclarationGenerator unsafe UTF-8 prefix slice"
  - id: rs-bundler-css
    resource: repo:src/rs/vertebra-bundler/src/css.rs
    title: "minify_css byte-cast UTF-8 and calc() operator corruption"
  - id: rs-bundler-ssr
    resource: repo:src/rs/vertebra-bundler/src/ssr.rs
    title: "QuickJS SSRPool Mutex render cache"
tags:
  - rust
  - bundler
  - oxc
  - ssr
  - performance
  - debloat
---

# Optimize vertebra-bundler Oxc single-pass, UTF-8/CSS safety, and SSR pool

## Objective & Scope Boundary

1. **Linear bundle line-offset tracking (`src/rs/vertebra-bundler/src/linker/mod.rs::link_module_graph`)**[^rs-bundler-linker]: Maintain a running `line_offset: u32` counter incremented only over each appended chunk instead of rescanning `code.bytes().filter(|&b| b == b'\n').count()` per module.
2. **Single-pass Oxc parse + `oxc_ast_visit` (`Cargo.toml`, `resolver/{mod,scanner}.rs`, `linker/{mod,visit,rewrite,live_bindings}.rs`)**[^rs-bundler-visit][^rs-bundler-scanner]: Add already-locked `oxc_ast_visit = "0.155"` to `vertebra-bundler/Cargo.toml`; replace manual `MutAstVisitor` and `ImportScanner` walkers with `oxc_ast_visit::{Visit, VisitMut}` (`-900` to `-1,050` LOC) and eliminate double Oxc parsing of every module between resolution and linking (`2–4x` build speedup)[^repo-audit].
3. **Config read caching (`resolver/{mod,tsconfig,package}.rs`)**: Cache parsed `tsconfig.json` and `package.json` structures per build inside the resolver state so repeated module probes do not re-read and re-parse JSON files from disk.
4. **UTF-8 & CSS safety fixes (`src/rs/vertebra-bundler/src/declarations.rs::TypeDeclarationGenerator::emit_dts`, `src/rs/vertebra-bundler/src/css.rs::minify_css`)**[^rs-bundler-decl][^rs-bundler-css]: Clamp `prefix_start` to a valid UTF-8 char boundary in `TypeDeclarationGenerator::emit_dts` (preventing panics on multi-byte characters near interface members); rewrite `minify_css` to iterate UTF-8 characters safely, preserve string literals (`"..."`/`'...'`), and preserve spaces around `+`/`-` inside CSS math functions (`calc()`, `min()`, `max()`, `clamp()`).
5. **QuickJS `SSRPool` optimization (`ssr.rs`, `bundler.rs`)**[^rs-bundler-ssr]: Upgrade `SSRPool.cache` from `Mutex<BoundedRenderCache>` to `RwLock<BoundedRenderCache>` (preserving `ch01`'s full-key equality and GIL-free I/O) so concurrent cache hits acquire shared read locks, and trim redundant clones/helpers (`-1,550` to `-1,950` total bundler prod LOC).

Out of scope: modifying `SSRPool`'s `ch01` P0 GIL detachment or changing exported PyO3 signatures.

## Bounded Read Manifest

- `src/rs/vertebra-bundler/Cargo.toml` — existing `oxc_* = "0.155"` dependency pins.
- `src/rs/vertebra-bundler/src/linker/{mod,visit,rewrite,live_bindings}.rs` and `src/rs/vertebra-bundler/src/resolver/{mod,scanner,tsconfig,package}.rs` — AST traversal, parsing, and JSON config resolution.
- `src/rs/vertebra-bundler/src/{declarations,css,ssr,bundler}.rs` — `.d.ts` slicing, CSS minifier, and QuickJS pool cache.

## Contracts & Edge Cases

- Combined source maps produced by `link_module_graph` must have byte-identical line offsets before and after replacing the O(N^2) newline scan.
- Single-pass Oxc lowering must produce identical ESM/CJS live bindings, re-export summaries, and parse error diagnostics (`BundlerError::Parse`) while parsing each JS/TS file once per build.
- Per-build `tsconfig.json`/`package.json` caches must be scoped to a single graph build (or invalidated on HMR file change) so edited config files are never stale across rebuilds.
- `minify_css` must preserve multi-byte UTF-8 (`content: "✓ café"`), quoted strings containing `/* */` or spaces, and `calc(100% - 16px)` / `calc(1rem + 2px)` while still collapsing selector/property whitespace.
- `SSRPool` cache read-hit path takes only a `RwLock::read()` without mutating eviction structures; expired entries or misses promote cleanly under `RwLock::write()`.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| Source-map line offsets & single-pass linking | `linker/tests.rs`, `resolver/tests.rs` | Multi-module ESM/CJS/JSON bundle code and source-map tokens match expected line offsets; `tsconfig`/`package` caches resolve identical targets |
| Multi-byte UTF-8 `.d.ts` emission | `declarations::tests` | Interface members preceded by multi-byte UTF-8 comments (e.g. `/** 日本語 @internal */`) never panic and respect `strip_internal` |
| UTF-8, strings, and `calc()` CSS minification | `css::tests` | Preserves UTF-8 text, `"/* keep */"` strings, and `calc(100% - 16px)` / `clamp(1rem, 2vw + 1rem, 3rem)` |
| Concurrent `SSRPool` `RwLock` cache hits | `ssr::tests` | Concurrent threads read cached renders without blocking each other; `invalidate()` clears stale generation entries |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-bundler --all-targets -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler --lib -- --quiet
```

## Acceptance Criteria

1. `vertebra-bundler` uses incremental `line_offset`, single-pass Oxc parsing with `oxc_ast_visit`, and per-build `tsconfig.json`/`package.json` caches.
2. `declarations.rs` UTF-8 slice panic and `css.rs` UTF-8/string/`calc()` corruption bugs are fixed with regression tests.
3. `SSRPool` cache serves concurrent hits under `RwLock` and total bundler prod LOC drops by 1,550–1,950 lines with Clippy and all tests passing.

[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^rs-bundler-linker]: `src/rs/vertebra-bundler/src/linker/mod.rs`
[^rs-bundler-visit]: `src/rs/vertebra-bundler/src/linker/visit.rs`
[^rs-bundler-scanner]: `src/rs/vertebra-bundler/src/resolver/scanner.rs`
[^rs-bundler-decl]: `src/rs/vertebra-bundler/src/declarations.rs`
[^rs-bundler-css]: `src/rs/vertebra-bundler/src/css.rs`
[^rs-bundler-ssr]: `src/rs/vertebra-bundler/src/ssr.rs`
