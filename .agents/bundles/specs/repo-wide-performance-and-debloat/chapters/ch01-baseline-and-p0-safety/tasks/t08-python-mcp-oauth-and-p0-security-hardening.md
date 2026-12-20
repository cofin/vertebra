---
type: Task
id: "ch01:t08"
chapter_id: ch01-baseline-and-p0-safety
title: "Fix MCP SQLSpec rollback, OAuth refresh burn order, and P0 security flaws"
description: "Roll back SQLSpec sessions on MCP ToolCallOutput(isError=True) and outputSchema errors, fix OAuthProxy refresh-token burn order, sanitize Mailgun MIME parts, enforce path containment, and enforce address_policy='public'."
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
  - src/py/vertebra/agent/mcp/openapi.py
  - src/py/vertebra/framework/email/providers.py
  - src/py/vertebra/cli/ai/models.py
  - src/py/vertebra/agent/aistudio/exporter.py
  - src/py/vertebra/agent/bridges/a2a.py
  - src/py/vertebra/agent/acp/service.py
files:
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
  - src/py/vertebra/agent/mcp/openapi.py
  - src/py/vertebra/framework/email/providers.py
  - src/py/vertebra/cli/ai/models.py
  - src/py/vertebra/agent/aistudio/exporter.py
  - src/py/vertebra/agent/bridges/a2a.py
  - src/py/vertebra/agent/acp/service.py
tests:
  - src/py/tests/unit/agent/mcp/core/test_tools.py
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
  - src/py/tests/unit/agent/mcp/test_composition_and_openapi.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/cli/test_ai_cli.py
  - src/py/tests/unit/agent/test_aistudio_export.py
  - src/py/tests/unit/agent/bridges/test_a2a.py
  - src/py/tests/unit/agent/acp/test_service.py
estimated_loc: 340
plan_revision: 3
plan_commit: f9db7db3
commit: 84abff76
last_verified_at: "2026-12-20T01:41:30Z"
last_verified_commit: 84abff76
verification_evidence: "ruff check 16 files, mypy 8 prod files clean, pytest 339 + 51 passed"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: py-mcp-tools
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py
    title: "MCP tool execution exiting DIContext before isError and outputSchema checks"
  - id: py-mcp-oauth
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
    title: "OAuthProxy burning refresh token before client auth and upstream refresh"
  - id: py-mcp-openapi
    resource: repo:src/py/vertebra/agent/mcp/openapi.py
    title: "OpenAPI path parameter dot-segment traversal"
  - id: py-email
    resource: repo:src/py/vertebra/framework/email/providers.py::MailgunEmailTransport
    title: "Mailgun MIME header and filename injection"
  - id: py-cli-models
    resource: repo:src/py/vertebra/cli/ai/models.py
    title: "Path traversal in vtb ai models manifest extraction"
  - id: py-aistudio
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py
    title: "Exported AI Studio server.ts static path traversal"
  - id: py-a2a-bridge
    resource: repo:src/py/vertebra/agent/bridges/a2a.py
    title: "A2A bridge AsyncHttpClient missing address_policy='public'"
  - id: py-acp-service
    resource: repo:src/py/vertebra/agent/acp/service.py
    title: "ACP MCP attachment AsyncHttpClient missing address_policy='public'"
tags:
  - python
  - security
  - mcp
  - oauth
  - ssrf
  - safety
---

# Fix MCP SQLSpec rollback, OAuth refresh burn order, and P0 security flaws

## Objective & Scope Boundary

Fix P0 transaction-integrity, token-revocation, injection, path-traversal, and SSRF security bugs across MCP tools, OAuthProxy, Mailgun email transport, AI model pulls, AI Studio export, OpenAPI tool calls, A2A bridge, and ACP service[^ch01-spec]. Do not apply MCP hot-path caching or stream-limit fixes reserved for `ch08`.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/_core/tools.py` — `_handle_tools_call` and `_invoke_tool_with_di`[^py-mcp-tools].
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py` — `OAuthProxy._exchange_refresh_token`[^py-mcp-oauth].
- `src/py/vertebra/framework/email/providers.py` — `MailgunEmailTransport._build_multipart`[^py-email].
- `src/py/vertebra/cli/ai/models.py` — `_pull_bundle_to_cache` remote manifest and default file extraction[^py-cli-models].
- `src/py/vertebra/agent/aistudio/exporter.py` — generated `serveStatic` function[^py-aistudio].
- `src/py/vertebra/agent/mcp/openapi.py` — `_invoke_operation` path parameter interpolation[^py-mcp-openapi].
- `src/py/vertebra/agent/bridges/a2a.py` (`a2a_to_tools`, `_validate_a2a_endpoint_url`) and `src/py/vertebra/agent/acp/service.py` (`_attach_mcp_servers`) — outbound `AsyncHttpClient` construction[^py-a2a-bridge][^py-acp-service].

## Contracts & Edge Cases

1. **MCP `ToolCallOutput(isError=True)` & `outputSchema` SQLSpec rollback (`src/py/vertebra/agent/mcp/_core/tools.py::_handle_tools_call`, `_invoke_tool_with_di`)**:
   - Format `raw_result` and run declared object `outputSchema` validation **before** the request `DIContext` exits (pass a validation/formatting callback or return `(formatted_result, is_error)` while `request_ctx` is still active)[^py-mcp-tools].
   - When the formatted result carries `isError: True` (from `ToolCallOutput(isError=True)` or `outputSchema` mismatch), set `request_ctx.response_status = 500` before `DIContext.__aexit__` runs so SQLSpec `_ActiveSessionHandle` rolls back instead of committing.
   - Preserve confirmation/continuation flows (do not set status `500` on `MCPInputRequired` continuations).
2. **`OAuthProxy._exchange_refresh_token` burn order (`src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthProxy._exchange_refresh_token`)**:
   - Look up (read without deleting) the refresh token record first, check expiration, authenticate the client (`_authenticate_token_client`), validate requested `scope`, and perform upstream token refresh BEFORE atomically consuming/burning the refresh token[^py-mcp-oauth].
   - If client authentication, scope validation, or upstream refresh fails, the valid refresh token remains intact; on concurrent replay at consumption time, only the single winning consume issues replacement tokens and the losing caller receives `400 invalid_grant`.
3. **Mailgun MIME header & multipart sanitization (`src/py/vertebra/framework/email/providers.py::MailgunEmailTransport._build_multipart`)**:
   - Reject or strip `\r`, `\n`, and `\x00` in field names, header keys (`h:{k}`), metadata keys (`v:{k}`), `att.filename`, and `att.content_type` (raising `ValueError` on header/content-type CRLF injection, escaping `"` and `\` in `Content-Disposition` `name`/`filename` parameters per RFC 7578)[^py-email].
4. **Strict path containment (3 surfaces)**:
   - **`src/py/vertebra/cli/ai/models.py::_pull_bundle_to_cache`**: Add `_resolve_contained_path(target_dir, rel_path)` verifying `rel_path` is relative, contains zero NULs/`..` segments, and `(target_dir / rel_path).resolve().is_relative_to(target_dir.resolve())`; raise `click.ClickException` before creating parent directories or writing bytes[^py-cli-models].
   - **`src/py/vertebra/agent/aistudio/exporter.py` (`serveStatic`)**: In generated `server.ts` `serveStatic`, normalize with `resolve(DIST_DIR, safePath.replace(/^\/+/, ""))` and verify `const rel = relative(DIST_DIR, candidate); if (rel.startsWith("..") || isAbsolute(rel))` returns HTTP `403` before `existsSync`/`readFileSync`[^py-aistudio].
   - **`src/py/vertebra/agent/mcp/openapi.py::_invoke_operation`**: Reject path parameter values equal to `"."` or `".."` (or decoding to dot-segments / containing `/` or `\`) with `ToolArgumentError`, and verify `posixpath.normpath(normalized_path)` introduces no parent-directory traversal before `validate_outbound_url`[^py-mcp-openapi].
5. **Outbound SSRF `address_policy="public"` (`src/py/vertebra/agent/bridges/a2a.py::a2a_to_tools`, `src/py/vertebra/agent/acp/service.py::_attach_mcp_servers`)**:
   - In `src/py/vertebra/agent/bridges/a2a.py::a2a_to_tools` (`_get_client`), construct `AsyncHttpClient(follow_redirects=False, address_policy="any" if allow_private_endpoints else "public")` (closing DNS-rebinding bypasses of `_validate_a2a_endpoint_url`)[^py-a2a-bridge].
   - In `src/py/vertebra/agent/acp/service.py::_attach_mcp_servers`, pass `address_policy="any" if policy.allow_private_addresses else "public"` (defaulting to `"public"`) when constructing `AsyncHttpClient` for remote MCP server attachment[^py-acp-service].

## Test Matrix

| Defect / Area | Test File | Assertion |
|---|---|---|
| MCP error & `outputSchema` rollback | `src/py/tests/unit/agent/mcp/core/test_tools.py` | Tool returning `ToolCallOutput(isError=True)` or violating object `outputSchema` sets `request_ctx.response_status = 500` inside `DIContext` and rolls back an attached SQLSpec session. |
| OAuth refresh-token burn order | `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` | Wrong client credentials, invalid scope, or failed upstream refresh leaves the refresh token valid for a subsequent legitimate exchange; replay after success returns `400 invalid_grant`. |
| Mailgun MIME sanitization | `src/py/tests/unit/framework/test_email_providers.py` | `\r\n` in custom header key, `att.filename`, or `att.content_type` raises `ValueError`; quotes in filenames are safely escaped without injecting extra MIME headers. |
| Model pull path traversal | `src/py/tests/unit/cli/test_ai_cli.py` | Remote manifest with `../evil.txt` or `/tmp/evil.txt` fails with `ClickException` and writes zero files outside `target_dir`. |
| AI Studio `server.ts` traversal | `src/py/tests/unit/agent/test_aistudio_export.py` | Exported `serveStatic` enforces `resolve`/`relative` containment against `DIST_DIR` and returns `403` on traversal paths. |
| OpenAPI dot-segment traversal | `src/py/tests/unit/agent/mcp/test_composition_and_openapi.py` | Path param `".."` or `"."` raises `ToolArgumentError` before outbound dispatch. |
| A2A & ACP SSRF policy | `test_a2a.py`, `test_service.py` | Default `AsyncHttpClient` receives `address_policy="public"`; explicit private opt-in sets `address_policy="any"`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/vertebra/agent/mcp/openapi.py src/py/vertebra/framework/email/providers.py src/py/vertebra/cli/ai/models.py src/py/vertebra/agent/aistudio/exporter.py src/py/vertebra/agent/bridges/a2a.py src/py/vertebra/agent/acp/service.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/vertebra/agent/mcp/openapi.py src/py/vertebra/framework/email/providers.py src/py/vertebra/cli/ai/models.py src/py/vertebra/agent/aistudio/exporter.py src/py/vertebra/agent/bridges/a2a.py src/py/vertebra/agent/acp/service.py
uv run --no-sync pytest src/py/tests/unit/agent/mcp/core/test_tools.py src/py/tests/unit/agent/mcp/test_oauth_proxy.py src/py/tests/unit/agent/mcp/test_composition_and_openapi.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/cli/test_ai_cli.py src/py/tests/unit/agent/test_aistudio_export.py src/py/tests/unit/agent/bridges/test_a2a.py src/py/tests/unit/agent/acp/test_service.py -q --tb=short
```

## Acceptance Criteria

- [ ] MCP tools returning `ToolCallOutput(isError=True)` or failing `outputSchema` validation set `request_ctx.response_status = 500` inside `DIContext` so SQLSpec rolls back.
- [ ] `OAuthProxy._exchange_refresh_token` validates client auth, scopes, and upstream refresh before burning the refresh token.
- [ ] Mailgun MIME headers/filenames, `vtb ai models`, AI Studio `serveStatic`, OpenAPI path parameters, A2A bridge, and ACP service reject all targeted injection, traversal, and private-address SSRF inputs.

[^ch01-spec]: `../spec.md`
[^py-mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py`
[^py-mcp-oauth]: `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py`
[^py-mcp-openapi]: `src/py/vertebra/agent/mcp/openapi.py`
[^py-email]: `src/py/vertebra/framework/email/providers.py::MailgunEmailTransport`
[^py-cli-models]: `src/py/vertebra/cli/ai/models.py`
[^py-aistudio]: `src/py/vertebra/agent/aistudio/exporter.py`
[^py-a2a-bridge]: `src/py/vertebra/agent/bridges/a2a.py`
[^py-acp-service]: `src/py/vertebra/agent/acp/service.py`
