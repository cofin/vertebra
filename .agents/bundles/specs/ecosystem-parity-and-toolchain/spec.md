---
okf_version: "0.2"
kind: spec
flow_id: ecosystem-parity-and-toolchain
title: Ecosystem Parity (litestar-mcp 0.22.0, litestar-vite 0.35.0), Litestar Converter, and JS Toolchain
description: Delivers native litestar-mcp 0.22.0 parity (DI in @mcp_tool, frozen AgentContext.meta, shared async Redis/Cache MRTRStore and confirm_tool_call, async request-aware SkillSource and Skill.from_content, docstring section stripping and HTTP method ToolAnnotations inference, direct agent/MCP/A2A bridges, X-A2A-Tenant routing, and vtb ai a2a CLI), native litestar-vite 0.35.0 parity (Inertia v3 share/flash/error/303/sessionless PRG/TypeGen, AsyncAPI 3.0 and channels.ts, SSRCircuitBreaker, StdioIPCTransport, FragmentEngine, TauriConfig and vtb doctor, pnpm/yarn executor, and @vertebra/client csrfFetch), the Litestar-to-Vertebra converter, guide, and async fixture loader (#277), and JS toolchain commands (#255-#258).
state: in_progress
has_chapters: false
branch: feat/ecosystem-parity-and-toolchain
base_commit: f498bb89
tags:
  - mcp
  - a2a
  - inertia
  - vite
  - asyncapi
  - bundler
  - toolchain
  - converter
  - fixtures
  - tauri
sources:
  - id: mcp_tools
    path: ../../../../src/py/vertebra/agent/mcp/_core/tools.py
  - id: inertia
    path: ../../../../src/py/vertebra/framework/inertia/__init__.py
  - id: bundler_rs
    path: ../../../../src/rs/vertebra-bundler/src/bundler.rs
  - id: cli_js
    path: ../../../../src/py/vertebra/cli/js.py
  - id: client_sdk
    path: ../../../../src/ts/vertebra-client/src/index.ts
---

# Ecosystem Parity (`litestar-mcp 0.22.0`, `litestar-vite 0.35.0`), Litestar Converter, and JS Toolchain

## Summary

Completes Vertebra's native ecosystem parity across `litestar-mcp 0.22.0` and `litestar-vite 0.35.0`, delivers the Litestar-to-Vertebra converter, migration guide, and framework-neutral async JSON/YAML fixture loader (`#277`), and ships the Rust-backed JS toolchain (`#255`–`#258`)[^mcp_tools][^inertia][^bundler_rs][^cli_js][^client_sdk]:

1. **`litestar-mcp 0.22.0` Native Parity (`t02`, `t07`, `t09`)**: Native DI in `@mcp_tool` and `MCPCore` (including promoted background tool tasks), deeply frozen `AgentContext.meta` (`params._meta`), shared async `RedisMRTRStore` / `CacheMRTRStore` + `confirm_tool_call()`, async request-aware `AsyncSkillSource` + `Skill.from_content()` / `SkillFile.from_content()`, `strip_docstring_sections` + HTTP-method `ToolAnnotations` inference, direct `agent_to_a2a`/`agent_to_mcp`/`mcp_to_tools`/`discover_mcp_tools` bridges, `X-A2A-Tenant` fallback routing + `A2AConfig.agent_card_route_opt`, and `vtb ai a2a` (`card`, `send`) CLI.
2. **`litestar-vite 0.35.0` Native Parity (`t03`, `t04`, `t05`, `t06`, `t09`)**: Inertia v3 `share()`/`flash()`/`error()`/`clear_history()`, bounded session & signed-cookie sessionless PRG handoff, `InertiaRedirect`/`InertiaBack`/`InertiaExternalRedirect` + 303 redirect rewrite, `msgspec.Struct` prop alias preservation, Inertia TypeGen (`inertia-pages.json`, `page-props.ts`, `inertia.d.ts`), route codegen filters + CSRF constants in `routes.ts`, AsyncAPI 3.0 `servers`/`operations`/bindings + `channels.ts`, `SSRCircuitBreaker`, `StdioIPCTransport`, `FragmentEngine`/`ComponentResponse`/`vite_fragment`, `TauriConfig`/`validate_tauri_dev_url`/`export_tauri_spa`, `vtb doctor`, lockfile-aware `pnpm`/`yarn`/`bun`/`deno`/`npm` executor, and `@vertebra/client` `csrfFetch`/`getCsrfToken`/`isTrustedOrigin`/`createCsrfFetch` + HTMX auto-CSRF.
3. **Litestar-to-Vertebra Converter, Guide & Fixture Loader (`#277`, `t04`, `t08`, `t09`, `t10`)**: Framework-neutral sync/async JSON/JSONL/YAML fixture loader (`vertebra.testing.fixtures`), pure-stdlib source-span-preserving AST codemod engine (`vtb convert litestar` with `--dry-run`, `--diff`, `--in-place`, `--output`, `--json`, `--strict`, `--exclude`), and `docs/usage/litestar-migration.md`.
4. **JS Toolchain & Rust Bundler (`#255`–`#258`, `t01`, `t05`, `t09`)**: Multi-entry `[[tool.vertebra.entries]]` / `service-worker` target in `vertebra-bundler` and `spa.py` (`#256`), managed SHA-256-verified `tsgo` `vtb js typecheck` (`#258`), native Rust npm registry resolver, SRI-verified cache, and lockfile reader/writer (`vertebra-js.lock`/`package-lock.json`/`bun.lock`) for `vtb js install` (`#255`), and embedded Oxc + QuickJS `vtb js test` runner (`#257`).

## Task Checklist

- [x] [3d80b4c8] [t01: Rust vertebra-bundler Multi-Entry Service Worker, Native npm Resolver/Lockfile, and Oxc+QuickJS JS Test Runner](tasks/t01-rust-bundler-multi-entry-npm-and-test-runner.md)
- [x] [5937eccf] [t02: litestar-mcp 0.22.0 Core Parity (DI in @mcp_tool, Frozen AgentContext.meta, Async MRTRStore, Async SkillSource, Annotations)](tasks/t02-mcp-di-meta-mrtr-skills-annotations.md)
- [x] [a74ffdba] [t03: litestar-vite 0.35.0 Runtime Parity (Inertia State/303/PRG, SSRCircuitBreaker, StdioIPCTransport, FragmentEngine, AsyncAPI 3.0)](tasks/t03-inertia-ssr-fragments-asyncapi.md)
- [x] [5ef5e034] [t04: TypeScript SDK CSRF Helpers and Framework-Neutral Async JSON/YAML Fixture Loader](tasks/t04-ts-csrf-sdk-and-fixture-loader.md)
- [x] [90dd0b0e] [t05: Python Build Toolchain (Multi-Entry SPA, Managed tsgo Typecheck, Native npm, JS Test Dispatcher, Tauri Target, pnpm/yarn Executor)](tasks/t05-python-build-toolchain-tauri-executor.md)
- [x] [ba04166d] [t06: Inertia TypeGen, Route Filters, CSRF Constants in routes.ts, and AsyncAPI channels.ts Codegen](tasks/t06-codegen-inertia-routes-asyncapi-channels.md)
- [x] [ba6caa61] [t07: Direct Agent Bridges (agent_to_a2a, agent_to_mcp, mcp_to_tools) and A2A X-A2A-Tenant / agent_card_route_opt](tasks/t07-agent-bridges-and-a2a-tenant-routing.md)
- [x] [490a7130] [t08: Litestar-to-Vertebra Source-Preserving AST Codemod Engine](tasks/t08-litestar-ast-codemod-engine.md)
- [x] [0e16cefb] [t09: Unified CLI Wiring (vtb js, vtb convert litestar, vtb doctor, vtb ai a2a)](tasks/t09-cli-wiring-js-convert-doctor-ai-a2a.md)
- [x] [1ea4b752] [t10: Litestar Migration Guide, Feature Docs, CLI Reference Sync, and Changelogs](tasks/t10-spec5-docs-and-changelog.md)

## Verification Gate

- `make dev-ext EXT=bundler`, `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler`, `gmake lint-rs`, `gmake stubtest` (13/13)
- `gmake lint-py`, `gmake lint-ts`, `gmake ts-test`, `gmake docs`
- Full Python unit suite (`uv run --no-sync pytest src/py/tests/unit -n 8 --dist loadfile -q --tb=short`)
- Dual independent read-only review (`code-reviewer` + `quality-reviewer`) and remediation before archive.

[^mcp_tools]: `src/py/vertebra/agent/mcp/_core/tools.py`
[^inertia]: `src/py/vertebra/framework/inertia/__init__.py`
[^bundler_rs]: `src/rs/vertebra-bundler/src/bundler.rs`
[^cli_js]: `src/py/vertebra/cli/js.py`
[^client_sdk]: `src/ts/vertebra-client/src/index.ts`
