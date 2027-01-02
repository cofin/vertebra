---
type: Task
id: "ch15:t03"
chapter_id: ch15-ords-clean-break-and-api
title: "Complete ORDS client auth providers, canonical Duality View CRUD, multi-verb gateway, and ORDSError"
description: "Add OAuth2 client-credentials, Bearer, and custom-header auth providers, canonical /ords/<schema>/<view>/ full CRUD with QBE/pagination/If-Match on DualityViewMCPHandler, all HTTP verbs on ApexGateway.execute_ords_rest, and structured ORDSError."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch15:t01"
read_set:
  - python/vertebra/extensions/apex/openapi.py
  - python/vertebra/extensions/apex/gateway.py
  - python/vertebra/utils/http_client.py
  - tests/unit/extensions/apex/test_apex_ords.py
  - tests/unit/extensions/apex/test_apex_gateway.py
files:
  - python/vertebra/extensions/ords/client.py
  - python/vertebra/extensions/ords/duality.py
  - python/vertebra/extensions/ords/apex/gateway.py
tests:
  - tests/unit/extensions/ords/test_ords_client.py
  - tests/unit/extensions/ords/test_ords_gateway.py
estimated_loc: 720
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:10:00Z"
commit: "ae546338e"
last_verified_at: "2027-01-02T04:16:00Z"
last_verified_commit: "ae546338e"
verification_evidence: "ORDS auth providers (OAuth2, Bearer, custom headers), structured ORDSError, canonical /ords/<schema>/<view>/ Duality View CRUD with If-Match, and multi-verb ApexGateway verified via ruff, mypy, pyright, make review-check, and live WireServer + ORDS client/gateway pytest suites."
sources:
  - id: apex-openapi
    resource: repo:python/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer
    title: "Current ORDS synthesizer and DualityViewMCPHandler lacking auth, CRUD, and typed errors"
  - id: apex-gateway
    resource: repo:python/vertebra/extensions/apex/gateway.py::ApexGateway
    title: "Current ApexGateway with hardcoded POST in execute_ords_rest"
  - id: http-client
    resource: repo:python/vertebra/utils/http_client.py::AsyncHttpRequester
    title: "Native async HTTP requester protocol for OAuth2 token exchange and ORDS requests"
tags:
  - ords
  - duality-views
  - oauth2
  - mcp
  - gateway
---

# `ch15:t03` — Complete ORDS Client Auth, Canonical Duality View CRUD, Multi-Verb Gateway & `ORDSError`

## Objective & Scope Boundary

Complete the outbound ORDS HTTP client stack (`#730`) across `python/vertebra/extensions/ords/client.py`, `duality.py`, and `apex/gateway.py`. Replace bare `RuntimeError` failures with a structured `ORDSError`, wire pluggable auth providers (OAuth2 client-credentials, Bearer, custom headers), switch `DualityViewMCPHandler` to canonical `/ords/<schema>/<view>/` URL paths with full CRUD (`list`, `get`, `create`, `put` with ETag `If-Match`, `delete`), and support all HTTP verbs (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`) in `ApexGateway.execute_ords_rest`.

Out of scope: server-side ORDS QBE route handlers (`ch15:t02`) and TypeScript/wheel/docs updates (`ch15:t04`).

## Bounded Read Manifest

- `python/vertebra/extensions/apex/openapi.py` and `gateway.py` — Baseline OpenAPI `$ref`/`allOf`, trace propagation, and confirmation gate behavior to preserve [^apex-openapi] [^apex-gateway].
- `python/vertebra/utils/http_client.py` — `AsyncHttpClient` and `AsyncHttpRequester` contract [^http-client].
- `tests/unit/extensions/apex/test_apex_ords.py` and `test_apex_gateway.py` — Existing path-encoding, `$ref`, policy, and confirmation tests to migrate and extend.
- `python/vertebra/extensions/ords/{client.py,duality.py,apex/gateway.py}` (created by `ch15:t01`) — Target modules to complete. Final `python/vertebra/extensions/ords/__init__.py` re-exports are consolidated in `ch15:t04` to avoid parallel write-set overlap with `ch15:t02`.

## Symbol & Signature Contracts

Reference `chapters/ch15-ords-clean-break-and-api/spec.md` Section 2.2:

- **`ORDSError(Exception)`** (`ords/client.py`):
  - Attributes: `status_code: int`, `method: str`, `url: str`, `payload: dict[str, Any] | list[Any] | str | None`, `headers: dict[str, str]`, `error_code: str | None` (extracted from ORDS JSON `code` or `o:errorCode` when present).
  - Raised on every non-2xx HTTP status across `ORDSMCPSynthesizer`, `DualityViewMCPHandler`, `ORDSOAuth2ClientCredentialsAuth`, and `ApexGateway.execute_ords_rest`.
- **Auth Providers (`ords/client.py`)**:
  - `ORDSAuthProvider(Protocol)`: `async def get_headers(self) -> dict[str, str]` and `async def on_unauthorized(self) -> bool` (returns `True` when a refreshed credential warrants one retry).
  - `ORDSBearerAuth(token: str | Callable[[], str | Awaitable[str]])` — validates non-blank header value free of `\r`/`\n`.
  - `ORDSCustomHeaderAuth(headers: Mapping[str, str])` — validates header names/values free of `\r`/`\n`.
  - `ORDSOAuth2ClientCredentialsAuth(token_url: str, client_id: str, client_secret: str, *, scope: str | None = None, http_client: AsyncHttpRequester | None = None, expiry_leeway_seconds: float = 30.0, clock: Callable[[], float] = time.monotonic)` — RFC 6749 `grant_type=client_credentials` with HTTP Basic auth, single-flight `asyncio.Lock` caching, expiry refresh, one `401` retry via `on_unauthorized()`, and owned-client `aclose()`.
- **`DualityViewSpec` & `DualityViewMCPHandler` (`ords/duality.py`)**:
  - `DualityViewSpec`: adds `schema_name: str | None = None`.
  - Canonical collection URL: `{base_url}/ords/{encoded_schema}/{encoded_view}/` when `schema_name` is set, or `{base_url}/{encoded_view}/` when `base_url` already terminates at `/ords/<schema>` (no synthetic `/duality/` path segment).
  - Methods on `DualityViewMCPHandler(..., auth_provider: ORDSAuthProvider | None = None, default_headers: Mapping[str, str] | None = None)`:
    - `list_documents(*, q: Mapping[str, Any] | str | None = None, limit: int | None = None, offset: int | None = None, order_by: str | None = None, context: Any = None) -> dict[str, Any]` (`GET <collection_url>`)
    - `get_document(id: str | int, context: Any = None) -> dict[str, Any]` (`GET <collection_url>{encoded_id}`)
    - `create_document(document: dict[str, Any], context: Any = None) -> dict[str, Any]` (`POST <collection_url>`)
    - `put_document(id: str | int, document: dict[str, Any], etag: str | None = None, context: Any = None) -> dict[str, Any]` (`PUT <collection_url>{encoded_id}` with required non-blank non-wildcard `If-Match` when `etag_checked=True`)
    - `delete_document(id: str | int, *, etag: str | None = None, context: Any = None) -> dict[str, Any]` (`DELETE <collection_url>{encoded_id}` with `If-Match` when `etag_checked=True` or `etag` supplied)
- **`ORDSMCPSynthesizer` & `ORDSOpenAPIGenerator` (`ords/client.py`)**:
  - Accept `auth_provider: ORDSAuthProvider | None = None` and `default_headers: Mapping[str, str] | None = None`; inject auth headers on every request, retry once on `401` if `await auth_provider.on_unauthorized()` returns `True`, and raise `ORDSError` on non-2xx responses.
  - Synthesized duality view MCP tool supports `operation: Literal["list", "get", "create", "update", "delete"]` (with shorthand inference when `id`/`document` are passed) plus `q`, `limit`, `offset`, `order_by`, and `etag`.
- **`ApexGateway` (`ords/apex/gateway.py`)**:
  - `execute_ords_rest(..., method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "POST", query_params: Mapping[str, Any] | None = None, etag: str | None = None, auth_provider: ORDSAuthProvider | None = None)` and matching `method` parameter on `register_ords_tool(...)`.
  - Default transport dispatches the requested HTTP verb, encodes `query_params` into the URL, sends JSON body only for `POST`/`PUT`/`PATCH`, attaches `If-Match` when `etag` is set, merges auth headers, and raises `ORDSError` on HTTP >= 400.

## Edge Cases & Error Semantics

| Scenario | Required Behavior |
| --- | --- |
| ORDS returns HTTP `404`/`409`/`412`/`500` with JSON Problem Details or plain text body | Raise `ORDSError` populated with `status_code`, `method`, `url`, parsed JSON `payload` (or raw text), `headers`, and `error_code`. |
| `ORDSOAuth2ClientCredentialsAuth` concurrent first-request stampede | Single-flight `asyncio.Lock` performs one token POST; subsequent callers reuse cached token until `expires_at - expiry_leeway_seconds`. |
| ORDS returns HTTP `401` with expired cached OAuth2 token | Call `auth_provider.on_unauthorized()`, refresh token once, retry request once; if retry returns `401`, raise `ORDSError(status_code=401, ...)`. |
| `DualityViewMCPHandler.put_document` or `delete_document` with `etag_checked=True` and missing/blank/`*` ETag | Raise `ValueError` before sending HTTP I/O. |
| `DualityViewSpec(view_name="ORDERS_DV", schema_name="hr")` vs `base_url="https://db.example.com/ords/hr"` with `schema_name=None` | Both resolve to `https://db.example.com/ords/hr/ORDERS_DV/` (avoiding double `/ords/hr/ords/hr/`). |
| `ApexGateway.execute_ords_rest(..., method="TRACE")` | Reject unsupported HTTP verb with `ValueError` before transport invocation. |
| `GET` or `DELETE` on `ApexGateway.execute_ords_rest` with `payload={"limit": 10}` and no `query_params` | Encode parameters into query string and send `body=None` (no `Content-Type: application/json` body on `GET`/`DELETE`). |
| CR/LF injection inside `ORDSBearerAuth` or `ORDSCustomHeaderAuth` | Reject with `ValueError`. |

## Public-Seam Test Blueprint

- `tests/unit/extensions/ords/test_ords_client.py`:
  - Migrate all OpenAPI `$ref`/`allOf`, path-encoding, W3C trace propagation, and owned-client `aclose()` tests from `test_apex_ords.py`.
  - Test `ORDSBearerAuth`, `ORDSCustomHeaderAuth` (including CR/LF rejection), and `ORDSOAuth2ClientCredentialsAuth` (token exchange Basic auth header, single-flight caching, monotonic expiry refresh, single `401` retry, non-2xx token failure -> `ORDSError`).
  - Test full `DualityViewMCPHandler` CRUD (`list_documents` with `?q=...&limit=...&offset=...`, `get_document`, `create_document`, `put_document` with `If-Match`, `delete_document` with `If-Match`, canonical `/ords/<schema>/<view>/` URL construction, and `ORDSError` on HTTP 412/404).
- `tests/unit/extensions/ords/test_ords_gateway.py`:
  - Migrate all policy, page-binding, and confirmation-gate tests from `test_apex_gateway.py`.
  - Test all 5 HTTP verbs (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`) on `ApexGateway.execute_ords_rest` and `register_ords_tool`, `If-Match` ETag forwarding, auth provider header merging, unsupported verb rejection, and structured `ORDSError` responses.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/extensions/ords tests/unit/extensions/ords && uv run --no-sync pytest tests/unit/extensions/ords/test_ords_client.py tests/unit/extensions/ords/test_ords_gateway.py -q --tb=short
```

## Acceptance Criteria

1. Zero bare `RuntimeError` HTTP error raises remain in `python/vertebra/extensions/ords/`; all non-2xx ORDS responses raise structured `ORDSError`.
2. `ORDSMCPSynthesizer`, `DualityViewMCPHandler`, and `ApexGateway` inject headers from `ORDSOAuth2ClientCredentialsAuth`, `ORDSBearerAuth`, and `ORDSCustomHeaderAuth`.
3. `DualityViewMCPHandler` targets canonical `/ords/<schema>/<view>/` paths and implements `list_documents`, `get_document`, `create_document`, `put_document`, and `delete_document`.
4. `ApexGateway.execute_ords_rest` supports `GET`, `POST`, `PUT`, `PATCH`, and `DELETE` with policy and confirmation checks intact.

## Notes & Discoveries

- Ensure `DualityViewMCPHandler._collection_url()` avoids duplicating `/ords/<schema>` if a caller passes both `base_url="https://host/ords/hr"` and `schema_name=None`, while building `https://host/ords/hr/VIEW/` when `base_url="https://host"` and `schema_name="hr"`.

[^apex-openapi]: `python/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer`
[^apex-gateway]: `python/vertebra/extensions/apex/gateway.py::ApexGateway`
[^http-client]: `python/vertebra/utils/http_client.py::AsyncHttpRequester`
