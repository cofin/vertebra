---
type: Task
id: "ch03:t07"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #463: Built-in AsyncHttpClient default transport for ORDS REST and Duality Views"
description: "Wire Vertebra's AsyncHttpClient as the default ORDS HTTP transport in ApexGateway, DualityViewMCPHandler, and ORDSMCPSynthesizer while preserving custom transport overrides."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/_vertebra.pyi:2524-2534"
  - "src/py/vertebra/_vertebra.pyi:2690-2698"
  - "src/py/vertebra/utils/http_client.py:60-91"
  - "src/py/vertebra/extensions/apex/gateway.py:144-175"
  - "src/py/vertebra/extensions/apex/gateway.py:380-425"
  - "src/py/vertebra/extensions/apex/openapi.py:26-117"
  - "src/py/vertebra/extensions/apex/openapi.py:118-177"
  - "src/py/tests/unit/extensions/apex/test_apex.py:380-391"
files:
  - src/py/vertebra/extensions/apex/gateway.py
  - src/py/vertebra/extensions/apex/openapi.py
tests:
  - src/py/tests/unit/extensions/apex/test_apex.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: apex-gateway
    resource: repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_ords_rest
    title: "ApexGateway ORDS REST executor"
  - id: apex-openapi
    resource: repo:src/py/vertebra/extensions/apex/openapi.py::DualityViewMCPHandler
    title: "Duality View and ORDS MCP synthesizer"
  - id: http-client
    resource: repo:src/py/vertebra/utils/http_client.py::AsyncHttpClient
    title: "Pooled native AsyncHttpClient and AsyncHttpRequester protocol"
tags:
  - apex
  - ords
  - http-client
completed_at: 2026-12-16T01:02:32Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#463` across `src/py/vertebra/extensions/apex/gateway.py` and `src/py/vertebra/extensions/apex/openapi.py`, with unit tests in `src/py/tests/unit/extensions/apex/test_apex.py`. Provide a default `AsyncHttpClient`-backed transport for `ApexGateway.execute_ords_rest`, `DualityViewMCPHandler`, and `ORDSMCPSynthesizer` when no custom transport is supplied, removing synthetic placeholder dict fallbacks.

## Bounded Read Manifest

- `src/py/vertebra/_vertebra.pyi:2524-2534` — `HttpResponse` properties (`status: int`, `headers: list[tuple[str, str]]`, `content: bytes`).
- `src/py/vertebra/_vertebra.pyi:2690-2698` — synchronous `AsyncHttpClient.close(self) -> None`.
- `src/py/vertebra/utils/http_client.py:60-91` — `AsyncHttpRequester` protocol (`request(method, url, *, headers=..., body=..., timeout_s=...) -> HttpResponse`).
- `src/py/vertebra/extensions/apex/gateway.py:144-175` — `ApexGateway.__init__`.
- `src/py/vertebra/extensions/apex/gateway.py:380-425` — `ApexGateway.execute_ords_rest`.
- `src/py/vertebra/extensions/apex/openapi.py:26-117` — `ORDSTransportProtocol` and `DualityViewMCPHandler`.
- `src/py/vertebra/extensions/apex/openapi.py:118-177` — `ORDSMCPSynthesizer`.
- `src/py/tests/unit/extensions/apex/test_apex.py:380-391` — existing `UnsupportedBackendError` test to update.

## Symbol & Signature Contracts

- `src/py/vertebra/extensions/apex/openapi.py`:
  - Add a private `_DefaultAsyncHttpORDSTransport` class implementing `ORDSTransportProtocol` over `AsyncHttpRequester`:
    - Constructor accepts `client: AsyncHttpRequester | None = None, *, timeout_s: float = 30.0`, lazily creating `AsyncHttpClient(follow_redirects=False)` on first use when `client is None`.
    - `send_request(method, url, headers, body=None)` awaits `client.request(method, url, headers=headers, body=body, timeout_s=self._timeout_s)` and returns `(int(resp.status), {k: v for k, v in resp.headers}, bytes(resp.content))`.
    - Add synchronous `close(self) -> None` on `_DefaultAsyncHttpORDSTransport` that calls `self._client.close()` only when the transport created the `AsyncHttpClient` internally (never closing a caller-injected `client`).
  - `DualityViewMCPHandler.__init__` accepts `transport: ORDSTransportProtocol | None = None, *, http_client: AsyncHttpRequester | None = None`; when `transport is None`, sets `self.transport = _DefaultAsyncHttpORDSTransport(client=http_client)`. Remove synthetic dict returns in `get_document` and `put_document` so all calls execute through `self.transport`.
  - `ORDSMCPSynthesizer.__init__` accepts `transport: ORDSTransportProtocol | None = None, *, http_client: AsyncHttpRequester | None = None`; when `transport is None`, sets `self.transport = _DefaultAsyncHttpORDSTransport(client=http_client)`. Remove synthetic dict return in `_endpoint_fn`.
- `src/py/vertebra/extensions/apex/gateway.py`:
  - `ApexGateway.__init__` accepts optional `ords_base_url: str | None = None` and `http_client: AsyncHttpRequester | None = None` alongside `ords_transport: ORDSRestTransport | None = None`.
  - When `ords_transport is None`, build a default transport backed by `http_client or AsyncHttpClient(follow_redirects=False)`:
    - Resolves target URL: if `service_alias` starts with `https://` or `http://`, use it directly; otherwise require `ords_base_url` (joining `f"{ords_base_url.rstrip('/')}/{service_alias.lstrip('/')}"`) and raise `UnsupportedBackendError` / `ValueError` only if `service_alias` is relative with `ords_base_url is None`.
    - Sends `POST` with `encode_json_bytes(payload)`, `Content-Type: application/json`, `Accept: application/json`, and merged policy/session `headers`; raises `RuntimeError` on `int(resp.status) >= 400` and returns `decode_json(resp.content)` (or `{}` on empty body).
  - Add `async def aclose(self) -> None` on `ApexGateway`, `DualityViewMCPHandler`, and `ORDSMCPSynthesizer` that closes any internally created `AsyncHttpClient` synchronously via `client.close()` (while leaving caller-injected `http_client` instances open).

## Edge Cases & Error Semantics

- `HttpResponse` in `src/py/vertebra/_vertebra.pyi:2524-2531` exposes `status: int` (not `status_code`), `headers: list[tuple[str, str]]`, and `content: bytes`; `AsyncHttpClient.close()` is synchronous (`src/py/vertebra/_vertebra.pyi:2697`).
- Non-dict JSON payloads returned by ORDS endpoints are wrapped cleanly (for example `{"data": decoded}` in `execute_ords_rest` or `{}` when empty).
- Custom `ords_transport` / `ORDSTransportProtocol` overrides continue to take precedence without constructing an `AsyncHttpClient`.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/apex/test_apex.py`:
  - Update the test around line 388 (`execute_ords_rest` without custom transport): verify relative `service_alias` without `ords_base_url` fails fast, while `ApexGateway(..., ords_base_url=..., http_client=stub)` executes real requests through the default `AsyncHttpRequester` transport, maps HTTP `>= 400` errors, and respects custom `ords_transport` overrides.
  - Test `DualityViewMCPHandler` and `ORDSMCPSynthesizer` with no explicit `transport` (injecting a stub `AsyncHttpRequester`) verifying real `GET`/`PUT` and endpoint HTTP calls rather than synthetic fallback dicts.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/apex/gateway.py src/py/vertebra/extensions/apex/openapi.py src/py/tests/unit/extensions/apex/test_apex.py && uv run --no-sync mypy src/py/vertebra/extensions/apex/gateway.py src/py/vertebra/extensions/apex/openapi.py src/py/tests/unit/extensions/apex/test_apex.py && uv run --no-sync pytest src/py/tests/unit/extensions/apex/test_apex.py -q --tb=short
```

## Acceptance Criteria

- [ ] `ApexGateway.execute_ords_rest`, `DualityViewMCPHandler`, and `ORDSMCPSynthesizer` use `AsyncHttpClient` by default when no custom transport is injected.
- [ ] Custom `ords_transport` and `ORDSTransportProtocol` overrides remain supported.
- [ ] `test_apex.py` passes with zero Ruff/Mypy errors.

## Notes & Discoveries

- Note `src/py/tests/unit/extensions/apex/test_apex.py:388` previously asserted `UnsupportedBackendError` for all `ords_transport=None` calls; updated to assert `UnsupportedBackendError` when `service_alias` is relative and `ords_base_url` is `None`.
- `_DefaultAsyncHttpORDSTransport` and `ApexGateway._default_ords_transport` lazily create `AsyncHttpClient(follow_redirects=False)` on first HTTP dispatch so constructing `ApexGateway`, `DualityViewMCPHandler`, `ORDSMCPSynthesizer`, or calling `ApexOpenAPIGenerator.to_mcp_tools()` does not allocate native connection pools until a request runs.
- `AsyncHttpClient(follow_redirects=False)` defaults to `trust_env=True`; loopback `WireServer` tests clear proxy environment variables (`HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`) via `monkeypatch` when testing the owned default client.
- `ApexOpenAPIGenerator.to_mcp_tools()` and `to_mcp_resources()` instantiate `ORDSMCPSynthesizer` internally and return `list[Tool]` / `list[ResourceEntry]` without exposing `aclose()` when no `transport` is passed (recorded in `codegen-grpc-apex-broker-limitations.md`).
