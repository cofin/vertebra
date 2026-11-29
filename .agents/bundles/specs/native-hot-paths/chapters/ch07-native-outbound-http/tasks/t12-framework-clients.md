---
type: Task
id: native-hot-paths:ch07:t12
chapter_id: ch07-native-outbound-http
title: JWKS and OAuth clients
description: Move JWKSVerifier and OAuthClient from httpx to the native client with requester-protocol injection.
status: draft
state: completed
priority: medium
verification_strategy: Python public-seam tests with in-process requesters and a loopback server
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/utils/http_client.py
  - src/py/tests/unit/_wire.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/agent/test_core_and_observability.py
files:
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/framework/auth/oauth.py
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.3, 2.7
tags: [python, auth, http-client]
---
# t12 — JWKS and OAuth clients

## Objective & Scope Boundary

Move `JWKSVerifier` and `OAuthClient` to the native client from `httpx`, or from `httpx2` where an earlier chapter already switched the import. [^chapter-spec] Both send plain requests, so their injected parameters take the requester protocols. ch09 changes OAuth discovery caching in the same file; this task changes only the HTTP calls and the constructor parameter.

## Bounded Read Manifest

- `framework/security.py`: `JWKSVerifier.__init__`, `_fetch_jwks_async`, `_fetch_jwks_sync`, `_update_jwk_set`, and any close method.
- `framework/auth/oauth.py`: `OAuthClient.__init__`, `__aexit__`/`aclose`, `_request_json`, and the `JWKSVerifier(... async_client=self._http)` call.
- Tests: `test_app.py` JWKS cases, `test_oauth_pkce.py`, `test_grpc_service.py` JWKS case, `test_core_and_observability.py` JWKS case.
- `src/py/tests/unit/_wire.py`: `StubRequester`, `WireServer`.

## Contracts & Edge Cases

`security.py`:

- `async_client: AsyncHttpRequester | None = None`, `sync_client: SyncHttpRequester | None = None`. Remove `_httpx_mod` and the `TYPE_CHECKING` `httpx` import.
- Owned clients: `AsyncHttpClient(timeout_s=config.request_timeout_seconds)` and `SyncHttpClient(timeout_s=...)`, created on first fetch. An owned client is closed by the verifier's existing close path; an injected one is not.
- Fetch: `response = await client.request("GET", url, headers={"Accept": "application/json"})`, then `response.raise_for_status()`. `HttpClientError` maps to the existing `RuntimeError(f"Failed to fetch JWKS from {url}: {exc}")`.
- The sync and async verifiers must not share one lock or client across event loops: the async path keeps no `asyncio` primitive bound at construction.

`oauth.py`:

- Replace `transport: httpx.AsyncBaseTransport | None` with `client: AsyncHttpRequester | None = None`. Remove `_httpx`.
- Owned client: `AsyncHttpClient(timeout_s=10.0, follow_redirects=False, trust_env=False)`.
- `_request_json`: form bodies are `urllib.parse.urlencode(data).encode()` with `Content-Type: application/x-www-form-urlencoded`; `auth` becomes `Authorization: Basic <base64(user:password)>` built from the raw values, which is what `httpx` sends today. `raise_for_status`, then `decode_json(response.content)`. `HttpClientError`, `msgspec.DecodeError`, and `UnicodeError` map to `OAuthError`.
- The close path closes only an owned client.
- JSON goes through `vertebra.utils.serializers`. No inline `#` comments.

## Test Matrix

| File | Change | Expect |
| --- | --- | --- |
| `test_app.py` | `httpx.MockTransport` handlers become `StubRequester` handlers returning `HttpResponse` | Key rotation, 503, and bad-JSON cases keep their assertions |
| `test_app.py` | Add `test_jwks_verifier_fetches_over_native_client` with `WireServer` and no injected client | One GET; keys loaded |
| `test_grpc_service.py`, `test_core_and_observability.py` | Same double swap | Unchanged assertions |
| `test_oauth_pkce.py` | `transport=` becomes `client=StubRequester(...)` | Token request body is form-encoded; Basic header value asserted; discovery, PKCE, and error cases unchanged |
| `test_oauth_pkce.py` | Add `test_oauth_client_owned_client_ignores_proxy_env` with `WireServer` and `HTTPS_PROXY` set | Request reaches the server directly |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security.py src/py/vertebra/framework/auth/oauth.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_oauth_pkce.py
uv run --no-sync mypy src/py/vertebra/framework/security.py src/py/vertebra/framework/auth/oauth.py
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_oauth_pkce.py src/py/tests/unit/extensions/test_grpc_service.py -k 'jwks or oauth or JWKS' -q
```

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q -k jwks
```

## Acceptance Criteria

- Neither module references `httpx` or `httpx2`.
- Public signatures name `AsyncHttpRequester` and `SyncHttpRequester`.
- The listed tests pass with no `httpx` import in the edited test functions.

## Notes & Discoveries

- `JWKSVerifier` (also the coordinator's named item) and `OAuthClient` use the native client. ch09's per-loop `_LoopState` keeps its discovery flights and verifiers; the HTTP client is one shared requester. `OAuthClient.aclose` drains loop state and closes only an owned client.
- `test_oauth_pkce.py` uses an in-process `_FixtureRequester`; the two per-loop pool tests became `test_one_client_serves_every_event_loop`; added `test_client_secret_basic_sends_form_body_and_basic_header`. `test_oauth_client_owned_client_ignores_proxy_env` is not added: `OAuthProvider` URLs must be HTTPS, which a loopback `WireServer` cannot serve.
- JWKS doubles in `test_app.py`, `test_grpc_service.py`, `test_core_and_observability.py`, and `test_mcp_auth_extensions.py` are `StubRequester`/`SyncStubRequester`; added `test_jwks_verifier_fetches_over_native_client`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3 and 2.7.
