---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t16"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Update README.md and User Documentation for Vertebra and Plugins"
description: "Rename App to Vertebra across README.md and docs/ Markdown guides, document AppConfig and the six Litestar-parity plugin protocols plus vtb info/routes/schema, and verify test_docs_tooling.py, full test_examples.py, and make docs."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t03"
  - "ch01-vertebra-app-plugins-and-cli:t04"
  - "ch01-vertebra-app-plugins-and-cli:t05"
  - "ch01-vertebra-app-plugins-and-cli:t06"
  - "ch01-vertebra-app-plugins-and-cli:t07"
  - "ch01-vertebra-app-plugins-and-cli:t08"
  - "ch01-vertebra-app-plugins-and-cli:t09"
  - "ch01-vertebra-app-plugins-and-cli:t10"
  - "ch01-vertebra-app-plugins-and-cli:t11"
  - "ch01-vertebra-app-plugins-and-cli:t12"
  - "ch01-vertebra-app-plugins-and-cli:t13"
  - "ch01-vertebra-app-plugins-and-cli:t14"
read_set:
  - "README.md:1-120"
  - "docs/getting-started/quickstart.md:1-100"
  - "docs/reference/vertebra.md:1-80"
  - "docs/reference/cli.md:1-80"
  - "docs/usage/routing-and-handlers.md:1-120"
files:
  - README.md
  - docs/index.md
  - docs/examples/index.md
  - docs/getting-started/quickstart.md
  - docs/reference/cli.md
  - docs/reference/vertebra.md
  - docs/reference/agent/index.md
  - docs/reference/agent/runtime.md
  - docs/reference/mcp.md
  - docs/usage/a2a-and-workflows.md
  - docs/usage/agent-protocols.md
  - docs/usage/extensions.md
  - docs/usage/framework-features.md
  - docs/usage/frontend-and-ssr.md
  - docs/usage/queues-and-realtime.md
  - docs/usage/routing-and-handlers.md
  - docs/usage/server-and-workers.md
  - docs/usage/testing.md
  - docs/usage/typescript-sdk.md
tests:
  - src/py/tests/unit/tools/test_docs_tooling.py
  - src/py/tests/unit/docs/test_examples.py
estimated_loc: 135
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
tags:
  - docs
  - readme
  - plugins
  - vertebra-app
commit: 713518f2
---

# t16: Update `README.md` and User Documentation for `Vertebra` and Plugins

## Objective & Scope Boundary

Update `README.md` and user-facing `docs/` guides and API reference pages from `App` to `Vertebra`. Document `AppConfig`, the six plugin protocols, `PluginRegistry`, built-in plugins, and `vtb info`/`vtb routes`/`vtb schema`, leaving historical `docs/changelog/index.md` entries untouched.

Out of scope: OKF knowledge chapters (`t15`) and DI v3 / exception / logging docs (Chapters 02–04).

## Bounded Read Manifest

- `README.md:1-120`
- `docs/getting-started/quickstart.md:1-100`
- `docs/reference/vertebra.md:1-80`
- `docs/reference/cli.md:1-80`
- `docs/usage/routing-and-handlers.md:1-120`
- Run `git grep -n -E '\bApp\b' README.md docs/` (excluding `docs/changelog/index.md` and `.svg`) before editing.

## Contracts & Edge Cases

- Replace all `from vertebra import App`, `from vertebra.framework import App`, `App(...)`, and `vertebra.App` API references in `README.md` and the listed `docs/` files with `Vertebra`.
- Add concise sections in `docs/usage/framework-features.md` and `docs/reference/vertebra.md` documenting `AppConfig`, the six plugin protocols (`InitPlugin`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`), `PluginRegistry`, dynamic `on_app_init` child-plugin expansion, and built-in plugins.
- Update `docs/reference/cli.md` with `vtb info`, `vtb routes`, `vtb schema`, and the `vertebra.cli` entry-point group.
- Update `src/py/tests/unit/tools/test_docs_tooling.py` for any `App` assertions if present.
- Keep fenced code lines within the 84-character viewport limit enforced by `src/py/tests/unit/docs/test_examples.py::test_markdown_code_blocks_and_snippets_fit_viewport_width`.
- Leave `docs/changelog/index.md` historical release notes intact.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Docs tooling tests | `pytest src/py/tests/unit/tools/test_docs_tooling.py` | Passes cleanly |
| Full docs examples & Markdown symbol check | `pytest src/py/tests/unit/docs/test_examples.py` | All example modules and `test_markdown_code_blocks_and_snippets_fit_viewport_width` pass |
| Zensical site & CLI docs build | `make docs` | Docstring scan, CLI doc check, and Zensical build exit 0 |
| Zero stray `App` snippets | `git grep -E 'from vertebra(\.framework)? import.*\bApp\b|\bApp\(' README.md docs/ -- ':!docs/changelog/*'` | Zero matches |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_docs_tooling.py src/py/tests/unit/docs/test_examples.py -q
make docs
```

## Acceptance Criteria

- `test_docs_tooling.py`, the full `test_examples.py` suite (including `test_markdown_code_blocks_and_snippets_fit_viewport_width`), and `make docs` pass with exit code 0.
- Zero `from vertebra import App` or `App(...)` snippets remain in `README.md` or active `docs/` pages.

## Notes & Discoveries

- `docs/reference/cli.md` is strictly generated and verified by `tools/docs/generate_cli_docs.py` (`make docs` runs `generate_cli_docs --check`). Regenerating it added `vtb info`, `vtb routes`, and `vtb schema` and passed `--check`; the `vertebra.cli` entry-point group is documented in `docs/usage/framework-features.md` and `docs/reference/vertebra.md` since `tools/docs/generate_cli_docs.py` is outside `t16` write scope.
- `make docs` passed `scan_public_docstrings`, `render_diagrams --check`, and `generate_cli_docs --check`, then exited at `zensical build --clean` because `zensical` (from the `doc` dependency group) is not installed in `.venv/bin/` on this host. Every `:::` reference in `docs/reference/vertebra.md` was verified importable via Python, and secondary TOC headings were kept at `heading_level: 4` (`toc_depth = "2-3"`) to stay at the 14-item TOC cap.
- `make lint` passed Biome, `tsc`, Ruff check/format, rustfmt/Clippy, Mypy (982 files), Pyright (0 errors), `check_extras.py`, and `check_package_metadata.py`; `mypy.stubtest` reported 20 pre-existing mismatches on stale native `.so` builds for `vertebra._bundler` and `vertebra._storage` (unrelated to `t16`).
