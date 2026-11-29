---
type: Task
id: "native-hot-paths:ch01:t05"
chapter_id: ch01-protocol-naming
title: Reword docs and knowledge and run the gate
description: Update user docs, the Unreleased changelog, and knowledge chapters to the new names, then prove the chapter gate grep is clean.
status: draft
state: completed
priority: medium
verification_strategy: grep-gate-and-docs-build
worksheet_format: compact
depends_on:
  - "native-hot-paths:ch01:t01"
  - "native-hot-paths:ch01:t02"
  - "native-hot-paths:ch01:t03"
  - "native-hot-paths:ch01:t04"
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
  - docs/usage/agent-protocols.md
  - docs/usage/a2a-and-workflows.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
files:
  - docs/usage/agent-protocols.md
  - docs/usage/a2a-and-workflows.md
  - docs/reference/mcp.md
  - docs/reference/agent.md
  - CHANGELOG.md
  - docs/changelog/index.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests: []
estimated_loc: 70
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
    title: Chapter spec sections 2.2 to 2.6
tags: [naming, docs, knowledge]
---
# Reword docs and knowledge and run the gate

## Objective & Scope Boundary

Bring prose in line with the code after t01 through t04, then run the chapter gate. [^chapter-spec] Edit only the files above. Released changelog sections stay as written. If the gate finds a code occurrence that t01 through t04 missed, fix it in the owning file in this task and record it in the commit message.

## Bounded Read Manifest

Read chapter spec sections 2.2 to 2.6. In each listed file read the lines a search for `legacy`, `modern`, `compat`, `_fallback`, or `fallback` returns, plus the surrounding paragraph.

## Contracts & Edge Cases

User docs:

| File | Change |
| --- | --- |
| `docs/usage/agent-protocols.md` | Intro says "stateless HTTP (2026-07-28) and Streamable HTTP sessions (2025-11-25, 2025-06-18, 2025-03-26)". The client paragraph says "Select `mode=\"session\"` or a session revision"; "Session clients initialize a session and use GET for …". |
| `docs/usage/a2a-and-workflows.md` | "Set `v03_path` to publish the A2A 0.3 slash-method JSON-RPC dialect on a separate endpoint." Add `a2a_v03_only` and bridge `dialect="0.3"` where the page lists those options. |
| `docs/reference/mcp.md` | "Vertebra serves MCP 2026-07-28 and the 2025 session revisions through its native runtime." |
| `docs/reference/agent.md` | Table row says "Negotiate stateless and session MCP protocol versions, …". |

Changelog: under `## Unreleased` in both `CHANGELOG.md` and `docs/changelog/index.md`, add one `### Changed` bullet that lists each public rename that exists on `origin/main`. Decide per name with `git grep -n <old> origin/main -- src`. A name absent from `origin/main` was never released and is left out. Candidates: `MCP_FALLBACK_SESSION_VERSION`, `LEGACY_PROTOCOL_VERSIONS`, `LEGACY_ONLY_METHODS`, `MCPConfig.legacy_task_dialect`, `MCPMode` values, `A2ABindingsConfig.legacy_path`, `AgentPluginConfig.a2a_legacy_only`, bridge and `A2aClient` `dialect` value, `McpClient` `mode` values. If none is on `origin/main`, add no bullet.

Knowledge chapters (present tense, no history notes, keep OKF frontmatter and footnote pairs 1:1):

| File | Change |
| --- | --- |
| `domains/agent/mcp-and-a2a-protocol-harness.md` | `description`, source titles, and body use "session" for the 2025 revisions and "stateless" for 2026-07-28. `LEGACY_ONLY_METHODS` becomes `SESSION_ONLY_METHODS`. The A2A sentences say "the cache-backed task store serves the 0.3 endpoint" and "the 0.3 endpoint (`v03_path`)". The `MCPCore` sentence drops "replaces legacy `MCPService` aliases" and states that `MCPCore` is the MCP service. The Tasks row drops "modern". |
| `domains/agent/mcp-limitations.md` | Source titles and bullets use "session" in place of "legacy"; the TypeScript bullet says `mode: "session"`. |
| `architecture/frontend/bundler-hmr-and-ssr.md` | Source `resource`, title, and footnote point to `src/py/vertebra/build/_vite.py`; rename the footnote id to `src-build-vite-py` at every use; `_run_vite_fallback` becomes `_run_vite`. |
| `domains/frontend/bundler-and-client-sdk.md` | Table path `build/_vite.py`; "Vite fallback" becomes "Vite when the bundler is absent". |
| `testing/polyglot-test-matrix.md` | "first modern `discover()`" becomes "first stateless `discover()`". |

- Update each edited knowledge chapter's `verified` entry per the chapter's existing convention.
- `zensical.toml` needs no edit: no doc file is renamed.
- Write direct prose. No standalone `---` rules, no `Revision History`, no struck-through text.

## Test Matrix

| Check | Expectation |
| --- | --- |
| Chapter gate command 1 (spec section 2.6) | Empty |
| Chapter gate command 2 (spec section 2.6) | Empty |
| Footnote pairs in edited knowledge chapters | Each `sources` id has one `[^id]:` footnote |
| Docs example test | `uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -q` passes |

## Verification

Each command finishes in under 60 seconds.

```bash
git grep -nIE 'MCP_FALLBACK_SESSION_VERSION|LEGACY_(PROTOCOL_VERSIONS|ONLY_METHODS|NAME_FIELDS|MCP_NAMES)|MCP_LEGACY_VERSIONS|MCP_MODERN_ERRORS|_MODERN_ERRORS|decode_legacy_mcp_header_value|modern_request_meta|mcp_modern_mode|legacy_task_dialect|_legacy_|legacy_(path|card|cost)|a2a_legacy_only|compatibility=|_LEGACY_(MEDIA_TYPES|SERVER_ENV|TARGETS)|A2A_LEGACY_METHODS|_EXTENSION_COMPAT_METHODS|_run_vite_fallback|build[./]_fallback|test_vite_fallback|modern=|\.modern\b|"legacy"|"modern"' -- src/py/vertebra/agent src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/telemetry src/py/tests/unit/agent src/py/tests/unit/cli src/py/tests/unit/build src/py/tests/unit/framework src/py/tests/unit/docs src/py/tests/unit/extensions src/ts/vertebra-client docs .agents/bundles/knowledge ':!docs/changelog' | grep -vE 'test_alchemy_cache_backend|test_gcp_adapters_and_sqlalchemy|test_sqlspec_driver_dispatch|framework/test_app\.py'
git grep -nIiE 'legacy|modern' -- src/py/vertebra/agent src/ts/vertebra-client/src/agent src/ts/vertebra-client/tests/agent.test.ts docs/usage/agent-protocols.md docs/usage/a2a-and-workflows.md docs/reference/mcp.md docs/reference/agent.md .agents/bundles/knowledge/domains/agent
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py src/py/tests/unit/tools/test_docs_tooling.py -q
uv run --no-sync python -c "import vertebra.agent.mcp, vertebra.agent.plugin, vertebra.build._vite"
```

Both greps print nothing. `make docs` and the Flow bundle validator run at `/flow:finish`, not here.

## Acceptance Criteria

- Both gate commands are empty.
- Every listed doc and knowledge file uses the new names and version or mode wording.
- The Unreleased changelog lists exactly the public renames that exist on `origin/main`, in both changelog files, or no bullet if there are none.
- Edited knowledge chapters keep valid OKF frontmatter and matched footnotes.
- The two docs test files pass.
- This task is not a hot-path change, so no before/after timing applies.

## Notes & Discoveries

- Of the changelog candidates, `origin/main` holds `MCP_FALLBACK_SESSION_VERSION`, `LEGACY_PROTOCOL_VERSIONS`, and `LEGACY_ONLY_METHODS`. The other candidates are absent there, so the Unreleased bullet lists these three.
- `NegotiatedProtocol.modern` is on `origin/main` and `NegotiatedProtocol` is exported from `vertebra.agent.mcp`. It is outside the candidate list and the changelog bullet omits it.
- The `verified` list in four knowledge chapters (`mcp-and-a2a-protocol-harness.md`, `bundler-hmr-and-ssr.md`, `bundler-and-client-sdk.md`, `polyglot-test-matrix.md`) mixed two indent levels and did not parse as YAML. The list uses one indent level and parses.
- `MCPStreamableHttpClient(mode="")` selects the default mode because the constructor treats a falsy `mode` as unset, so the unknown-mode test uses non-empty invalid values.
- `src/py/tests/unit/agent/test_mcp_client_wire.py` and `test_mcp_core_and_plugin.py` are edited under coordinator direction so gate command 1 is empty.

[^chapter-spec]: [Chapter spec](../spec.md) — rename map, kept occurrences, and gate grep.
