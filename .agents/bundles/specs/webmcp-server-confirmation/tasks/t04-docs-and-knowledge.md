---
type: Task
id: webmcp-server-confirmation:t04
chapter_id: null
title: Docs and knowledge chapters for the confirmation loop
description: Describe the onConfirm handler context, WebMCPConfirmationDeclinedError, and manifest-advertised confirmation endpoints in user docs and OKF knowledge chapters.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [webmcp-server-confirmation:t01, webmcp-server-confirmation:t02, webmcp-server-confirmation:t03]
read_set:
  - .agents/bundles/specs/webmcp-server-confirmation/spec.md
  - docs/reference/typescript-client.md
  - docs/usage/a2a-and-workflows.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
files:
  - docs/reference/typescript-client.md
  - docs/usage/a2a-and-workflows.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests: []
estimated_loc: 60
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: Browser WebMCP registration and confirmation loop
  - id: py-webmcp
    resource: repo:src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig
    title: WebMCP manifest configuration
  - id: kb-agent
    resource: repo:.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
    title: MCP and A2A protocol harness chapter
tags: [docs, okf, webmcp, confirmation]
---

# t04: Docs and knowledge chapters

## Objective & Scope Boundary

Implement spec requirement R8 and tick the six entries in spec section 3.
Describe shipped behavior from `webmcp.ts`[^ts-webmcp] and `webmcp.py`[^py-webmcp] in present tense.
No source or test edits.

## Bounded Read Manifest

- `spec.md` sections 2.2, 2.3, 2.5, and 3.
- The six files in `files:`, read only around their existing WebMCP and confirmation passages.

## Contracts & Edge Cases

- `docs/reference/typescript-client.md`:
  - Add `WebMCPConfirmationDeclinedError` to the import block and the symbol table.
  - Extend the `WebMCPConfirmationRequest` row with `signal` and `requestUserInteraction`, and the `WebMCPManifest` row with `confirmationEndpoint`.
  - In "Streaming, cancellation & WebMCP confirmation", state the endpoint precedence (option, manifest, default) and that declines throw `WebMCPConfirmationDeclinedError`.
  - State that `csrfFetch` sends `x-csrf-token` only to the page origin or `csrf.trustedOrigins`, so a cross-origin confirmation endpoint needs `csrf: { trustedOrigins: [...] }`.
- `docs/usage/a2a-and-workflows.md`: in the Browser WebMCP bullet, add that `AgentPlugin` advertises `{agent_base_path}/confirmations/{token}` and that `WebMCPConfig(confirmation_endpoint=...)` overrides it. Keep contributor `make` commands out of user docs.
- Knowledge chapters (`kb-agent`[^kb-agent] and siblings):
  - Update the WebMCP rows and bullets in present tense.
  - Keep each truth block within 40 lines, and add a `sources:` entry plus `[^id]:` footnote for any newly cited file.
  - In `testing/polyglot-test-matrix.md`, record the per-file `// @vitest-environment jsdom` convention and `tests/webmcp.jsdom.test.ts`.
  - In `client-and-packaging-limitations.md`, replace the plain `Error(...)` wording with `WebMCPConfirmationDeclinedError` and keep the message text.
- Use no standalone `---` rules and no history notes.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `flow okf validate .agents/bundles` | No errors from touched chapters |
| `make review-check` | Passes |
| Manual read | Every new symbol name matches the shipped export exactly |

## Verification

```bash
flow okf validate .agents/bundles
make review-check
```

## Acceptance Criteria

- Spec section 3 reads `[6/6 files documented]`.
- Docs name `WebMCPConfirmationDeclinedError`, `confirmationEndpoint`, and `WebMCPConfig.confirmation_endpoint` exactly as shipped.
- OKF validation and `make review-check` pass for the touched chapters.

[^ts-webmcp]: repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools
[^py-webmcp]: repo:src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig
[^kb-agent]: repo:.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
