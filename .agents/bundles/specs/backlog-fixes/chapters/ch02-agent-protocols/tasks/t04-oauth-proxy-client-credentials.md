---
type: Task
id: "ch02:t04"
chapter_id: ch02-agent-protocols
title: "Add client_credentials grant in OAuthProxy (#445)"
description: "Support OAuth 2.0 client_credentials token issuance for confidential clients with allowed scope validation in OAuthProxy."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t03"
read_set:
  - "src/py/vertebra/agent/mcp/oauth_proxy/models.py:86-160"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:183-213"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:796-808"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:910-1017"
  - "src/py/tests/unit/agent/mcp/test_oauth_proxy.py::test_proxy_rejects_disabled_dcr_duplicate_params_and_wrong_client_secret"
files:
  - src/py/vertebra/agent/mcp/oauth_proxy/models.py
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
estimated_loc: 130
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: oauth-models
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/models.py::RegisteredOAuthClient
    title: "Registered OAuth client metadata and grant types"
  - id: oauth-token
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthProxy._handle_token
    title: "OAuthProxy token grant dispatcher"
tags:
  - mcp
  - oauth
  - client-credentials
completed_at: 2026-12-16T00:57:18Z
blocked_reason: null
---

# Task ch02:t04 — Add client_credentials grant in OAuthProxy (#445)

## Objective & Scope Boundary

Add RFC 6749 §4.4 `grant_type=client_credentials` support to `OAuthProxy`[^oauth-token] for confidential machine-to-machine MCP clients, validating client credentials, grant-type authorization, and allowed scopes without issuing a refresh token. Covers GitHub issue `#445` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/oauth_proxy/models.py:86-160` (`_SUPPORTED_GRANT_TYPES`, `RegisteredOAuthClient`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:183-213` (`metadata_document`, `server_metadata`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:796-808` (`_handle_token`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:910-1017` (`_authenticate_token_client`, `_issue_proxy_tokens`)
- `src/py/tests/unit/agent/mcp/test_oauth_proxy.py::test_proxy_rejects_disabled_dcr_duplicate_params_and_wrong_client_secret`

## Contracts & Edge Cases

- In `models.py`[^oauth-models]:
  - Add `"client_credentials"` to `_SUPPORTED_GRANT_TYPES`.
  - Add `allowed_scopes: tuple[str, ...] | None = None` on `RegisteredOAuthClient` (when `None`, fall back to `config.default_scopes` or requested scopes; when set, restrict requested scopes to a subset).
  - Allow preregistered or DCR clients whose `grant_types` is `("client_credentials",)` (without interactive `authorization_code`) to omit `redirect_uris` when `token_endpoint_auth_method != "none"`.
- In `proxy.py`[^oauth-token]:
  - Update `metadata_document()` and `server_metadata()` to include `"client_credentials"` in `grant_types_supported` / `grant_types`.
  - Route `grant_type == "client_credentials"` in `_handle_token` to `self._exchange_client_credentials(headers, form)`:
    - Authenticate client via `client_secret_basic` or `client_secret_post` (`_authenticate_token_client`); reject public clients (`token_endpoint_auth_method == "none"`) and bad secrets with `401 invalid_client`.
    - Reject clients lacking `"client_credentials"` in `client.grant_types` with `400 unauthorized_client`.
    - Validate requested `scope` via `_normalize_scopes`, reject unknown/disallowed scopes against `client.allowed_scopes` (or `self._config.default_scopes` when `allowed_scopes is None` and `default_scopes` is non-empty) with `400 invalid_scope`.
    - Validate optional `resource` indicator against `self._config.resource`.
    - Issue access token (`include_refresh_token=False` so `refresh_token` is omitted per RFC 6749 §4.4.3) with `subject=client.client_id`.

## Test Matrix

- Extend `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` with parameterized tests covering:
  - Valid `client_credentials` token issuance (`client_secret_basic` and `client_secret_post`) with no `refresh_token` in JSON response and valid bearer verification.
  - Rejection of wrong secret (`401 invalid_client`), public `none` client (`401 invalid_client`), client lacking `client_credentials` grant (`400 unauthorized_client`), and disallowed scopes (`400 invalid_scope`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/oauth_proxy/models.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/tests/unit/agent/mcp/test_oauth_proxy.py && uv run --no-sync mypy src/py/vertebra/agent/mcp/oauth_proxy/models.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/tests/unit/agent/mcp/test_oauth_proxy.py && uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short
```

## Acceptance Criteria

- Issue `#445` criteria pass: confidential clients obtain scoped access tokens via `grant_type=client_credentials` without interactive auth, and invalid secrets/public clients/disallowed scopes are rejected.
- `ruff`, `mypy`, and `test_oauth_proxy.py` pass with zero errors.
