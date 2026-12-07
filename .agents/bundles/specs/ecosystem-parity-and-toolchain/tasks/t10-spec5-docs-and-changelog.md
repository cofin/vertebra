---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t10
title: Litestar Migration Guide, Feature Docs, CLI Reference Sync, and Changelogs
state: completed
commit: 1ea4b752
---

# t10: Litestar Migration Guide, Feature Docs, CLI Reference Sync, and Changelogs

## Read List

- `docs/usage/{index.md,testing.md}`
- `docs/reference/cli.md`
- `zensical.toml`
- `CHANGELOG.md`
- `docs/changelog/index.md`

## Scope

1. Author `docs/usage/litestar-migration.md` (`<= 14` H2/H3 headings, `<= 84` char fenced code lines, zero `make` commands, real verified imports) covering `vtb convert litestar`, complete API equivalence table, testing/fixtures, and behavioral differences/gaps; wire into `zensical.toml` and `docs/usage/index.md`.
2. Add a concise fixture-loading subsection to `docs/usage/testing.md` (`<= 14` H2/H3 headings) and update frontend/agent usage guides concisely for Inertia PRG/TypeGen, AsyncAPI/`channels.ts`, `FragmentEngine`/`SSRCircuitBreaker`, Tauri target/`vtb doctor`, `vtb js` toolchain, and `litestar-mcp 0.22.0` parity features.
3. Regenerate `docs/reference/cli.md` via `uv run --no-sync python -m tools.docs.generate_cli_docs`.
4. Sync `CHANGELOG.md` and `docs/changelog/index.md` under `Unreleased -> Added` covering `#255`–`#258`, `#277`, `litestar-mcp 0.22.0`, and `litestar-vite 0.35.0` parity.

## Verification

- `gmake docs`
- `uv run --no-sync pytest src/py/tests/unit/docs -v`
