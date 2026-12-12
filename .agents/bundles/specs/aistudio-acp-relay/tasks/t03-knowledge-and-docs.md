---
type: Task
id: aistudio-acp-relay:t03
chapter_id: null
title: Update knowledge and usage docs and remove the limitation note
description: Describe the AI Studio web export's ACP WebSocket relay and streaming MCP proxy in knowledge and usage docs, and delete the resolved limitation bullet.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [aistudio-acp-relay:t01, aistudio-acp-relay:t02]
read_set:
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md
  - docs/usage/agent-protocols.md
  - src/py/vertebra/agent/aistudio/exporter.py
files:
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md
  - docs/usage/agent-protocols.md
tests: []
estimated_loc: 30
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: mcp-limitations
    resource: repo:.agents/bundles/knowledge/domains/agent/mcp-limitations.md
    title: Limitations chapter holding the AI Studio relay bullet
  - id: aistudio-knowledge
    resource: repo:.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md
    title: AI Studio exporter knowledge chapter
  - id: web-server-ts
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts
    title: Generated server.ts after t01 and t02
tags: [docs, knowledge, ai-studio]
---

# Task: Update knowledge and usage docs and remove the limitation note

## Objective & Scope Boundary

Bring the three files in spec Section 3 in line with the generated `server.ts` after `t01` and `t02` [^web-server-ts].
This task covers requirement R9 and edits only documentation.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` — truth bullet starting "The `--runtime web` AI Studio export's frontend opens an `ACPClient` WebSocket", the `aistudio-exporter` entry in `sources:`, and the `[^aistudio-exporter]` footnote [^mcp-limitations].
- `.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md` — truth bullet for `export_aistudio_app` and the `--runtime web` bullet in Section 3 [^aistudio-knowledge].
- `docs/usage/agent-protocols.md` — "Google AI Studio Build Export" bullet.
- `src/py/vertebra/agent/aistudio/exporter.py` — final template text, to describe it accurately.

## Contracts & Edge Cases

- `mcp-limitations.md`: delete the bullet, the `aistudio-exporter` source entry, and its footnote together, so `sources:` and footnotes stay 1:1. Add a `verified:` entry.
- `a2ui-aistudio-and-gemini-live.md`: state that `server.ts` relays `/api/acp` WebSocket upgrades to `VERTEBRA_URL` plus the source ACP path. Say it forwards the handshake headers, the browser `Origin`, and the query string unchanged and drops `Cookie`, so operators list the AI Studio app origin in `ACPConfig.allowed_origins` or `ws_security.allowed_origins`. List the status codes: `503` unset, `502` invalid or unreachable, `504` timeout, upstream status passed through. Say `/api/mcp` and `GET /api/acp` stream through with session headers, WebMCP targets `/api/mcp`, and mocks apply when `VERTEBRA_URL` is unset. Keep the truth block at 40 lines or fewer and add a `verified:` entry.
- `docs/usage/agent-protocols.md`: one or two sentences for readers saying that setting `VERTEBRA_URL` connects the web export's ACP WebSocket and MCP calls to a running Vertebra app, and that the app's origin goes in `ACPConfig.allowed_origins`. Use no internal planning words.
- Present tense only; no history notes, no standalone `---` rules.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `flow okf validate .agents/bundles` | No findings in the two edited knowledge chapters |
| `make review-check` | Passes, including OKF source path checks |
| `grep -n "plain HTTP \`fetch\`" .agents/bundles/knowledge/domains/agent/mcp-limitations.md` | No match |

## Verification

```bash
flow okf validate .agents/bundles
make review-check
```

## Acceptance Criteria

- The AI Studio relay limitation no longer appears in `mcp-limitations.md`, and its source and footnote are gone.
- The AI Studio knowledge chapter and the usage doc describe the relay and the streaming MCP proxy as they ship.
- Section 3 of the spec reads `[3/3 files documented]` after this task.

[^mcp-limitations]: `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` — Limitation bullet, source entry, and footnote to remove.
[^aistudio-knowledge]: `.agents/bundles/knowledge/domains/agent/a2ui-aistudio-and-gemini-live.md` — Web runtime description to rewrite.
[^web-server-ts]: `src/py/vertebra/agent/aistudio/exporter.py::_render_web_server_ts` — Source of truth for the relay and proxy behavior.
