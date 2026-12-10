---
type: Task
id: "ch03-a2ui-and-aistudio-export:t04"
chapter_id: ch03-a2ui-and-aistudio-export
title: "Add vtb ai export aistudio supporting native Python 3.12+ and Node 22 web runtimes"
description: "Implement vertebra.agent.aistudio exporter and vtb ai export aistudio CLI generating Google AI Studio Build projects (directory or ZIP) for --runtime python (Python 3.12+ app.py, requirements.txt, metadata.json, port 3000) and --runtime web (Node 22 + React + Vite + Tailwind port 3000 with Interactions API mcp_server proxy, @vertebra/client, and schema-derived mock fixtures)."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch03-a2ui-and-aistudio-export:t02
  - ch03-a2ui-and-aistudio-export:t03
read_set:
  - "src/py/vertebra/cli/ai/__init__.py:1-60"
  - "src/py/vertebra/agent/providers/google.py:1-120"
  - "src/py/vertebra/agent/mcp/registry.py:1-120"
files:
  - src/py/vertebra/agent/aistudio/__init__.py
  - src/py/vertebra/agent/aistudio/exporter.py
  - src/py/vertebra/cli/ai/export.py
  - src/py/vertebra/cli/ai/__init__.py
tests:
  - src/py/tests/unit/agent/test_aistudio_export.py
estimated_loc: 300
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-research
    resource: .agents/bundles/research/aistudio-a2ui-and-mcp-dx_20261210.md
    title: "AI Studio Build Integration Research"
tags:
  - ai-studio
  - cli
  - python
  - typescript
---

# Task t04: Add vtb ai export aistudio supporting native Python 3.12+ and Node 22 web runtimes

## Objective & Scope Boundary

Implement `vertebra.agent.aistudio.export_aistudio_app` and `vtb ai export aistudio APP --runtime python|web --out <dir|zip>` producing turnkey Google AI Studio Build projects ready for ZIP upload, GitHub import, iframe preview, and Cloud Run deployment.

## Bounded Read Manifest

- `src/py/vertebra/cli/ai/__init__.py:1-60`: `vtb ai` command group registration.
- `src/py/vertebra/agent/providers/google.py:1-120`: Native `GoogleGenAIProvider` configuration for `GEMINI_API_KEY`.
- `src/py/vertebra/agent/mcp/registry.py:1-120`: Introspecting live `ToolSpec` JSON Schemas for mock fixture synthesis.

## Symbol & Signature Contracts

- Add `export_aistudio_app(app, output_path, *, runtime: Literal["python", "web"] = "web", include_mocks: bool = True)` in `src/py/vertebra/agent/aistudio/exporter.py`.
- Both modes emit `metadata.json` (`majorCapabilities: ["MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API"]`, `requestFramePermissions`) and `.env.example` (empty variable declarations, zero hardcoded secrets, zero custom API-key UI forms).
- `--runtime python` targets Python 3.12+ AI Studio `pythonRuntime`: emits `app.py` binding `0.0.0.0:3000` (`PORT` env) in under `100ms` with `GoogleGenAIProvider`, `requirements.txt`, `static/index.html`, and zero `package.json` npm deps.
- `--runtime web` emits a Node 22 + React + Vite + Tailwind (`@import "tailwindcss";`) port-3000 workspace with server-side `/api/*` proxies (`@google/genai` Interactions API remote `mcp_server`, `/api/acp`, `/api/mcp`), `@vertebra/client` (`ACPClient`, A2UI v1.0, WebMCP), and schema-derived mock fixtures.

## Edge Cases & Error Semantics

- Reject output paths inside existing non-empty directories unless `--force` is passed.
- Synthesize deterministic mock responses for complex JSON Schema types (`object`, `array`, `enum`, `anyOf`, `$ref`) without crashing on recursive schemas.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/test_aistudio_export.py` testing directory and `.zip` outputs for both `--runtime python` and `--runtime web`, validating `metadata.json`, `.env.example`, port-3000 bindings, mock fixture synthesis, and `compile()` syntax check of generated `app.py`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_aistudio_export.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/aistudio src/py/vertebra/cli/ai/export.py
```

## Acceptance Criteria

- [ ] Both `--runtime python` (Python 3.12+) and `--runtime web` (Node 22) exports generate valid directory and `.zip` bundles passing all assertions.

## Notes & Discoveries

- Prepares native Python 3.12+ AI Studio `pythonRuntime` support while shipping immediate Node 22 companion compatibility.
