---
type: Task
id: native-hot-paths:ch07:t15
chapter_id: ch07-native-outbound-http
title: SES email transport
description: Add a native HTTPTransport for SESEmailBackend and make it the default transport.
status: draft
state: completed
priority: low
verification_strategy: Python public-seam tests on a loopback server
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/extensions/litestar/email/backend.py
  - src/py/vertebra/utils/http_client.py
  - src/py/tests/unit/_wire.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
files:
  - src/py/vertebra/extensions/litestar/email/backend.py
tests:
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
estimated_loc: 160
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.3, 2.7
tags: [python, email, http-client]
---
# t15 — SES email transport

## Objective & Scope Boundary

Give `SESEmailBackend` a native HTTP transport and make it the default. [^chapter-spec] `litestar-email` selects transports by name or class through `get_transport`; its `"httpx"` and `"aiohttp"` names stay available as that library's own choices, and Vertebra no longer defaults to one.

## Bounded Read Manifest

- `extensions/litestar/email/backend.py`: `SESEmailConfig`, `_SESEmailBackendImpl.open`, `close`, `_send_message`, `_sign_request`.
- `litestar_email/transports/base.py` and `factory.py` in the environment: the `HTTPTransport` and `HTTPResponse` protocols and `get_transport(str | type)`.
- `test_litestar_ecosystem_email.py`.

## Contracts & Edge Cases

- `SESEmailConfig.http_transport: Literal["native", "httpx", "aiohttp"] = "native"`.
- Add module-private `_NativeResponse` with `status_code`, `async text()`, and `get_header(name, default=None)` over `HttpResponse`.
- Add module-private `_NativeTransport` implementing `HTTPTransport`: `open(headers=None, timeout=30.0, auth=None, base_url=None)` creates `AsyncHttpClient(timeout_s=timeout, default_headers=headers)`; `post(url, *, json=None, data=None, files=None, content=None, headers=None)` sends `content` verbatim, or `encode_json_bytes(json)` with a JSON content type; `data` or `files` raise `NotImplementedError("The native transport sends JSON or raw bytes")`; `close()`; `__aenter__`; `__aexit__`.
- `HttpConnectError` and `HttpTimeoutError` map to `litestar_email.exceptions.EmailConnectionError`, as the protocol requires.
- `open()`: `"native"` passes `_NativeTransport` to `get_transport`; other values pass the string.
- The SigV4 body bytes reach the wire unchanged. Signing still uses `vertebra._storage.py_sign_aws_sigv4_headers`; the signed `host` header is not sent twice.
- Update the class docstrings that describe the transport.

## Test Matrix

| Test | Expect |
| --- | --- |
| `test_ses_config_defaults` (existing, updated) | `http_transport == "native"` |
| `test_ses_backend_sends_signed_body_over_native_transport` | `WireServer` receives the exact signed bytes and an `authorization` header starting `AWS4-HMAC-SHA256`; endpoint overridden through the backend's URL builder under `monkeypatch` |
| `test_ses_backend_maps_429_403_and_500` | `EmailRateLimitError` with `retry_after`, `EmailAuthenticationError`, `EmailDeliveryError` |
| `test_ses_native_transport_connection_failure` | `EmailConnectionError` |
| `test_ses_backend_named_transport_passthrough` | `http_transport="aiohttp"` passes the string to `get_transport` (asserted with a patched factory) |
| Existing lazy-import subprocess test | Still passes; importing the module loads neither `httpx` nor `litestar_email` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/litestar/email/backend.py src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
uv run --no-sync mypy src/py/vertebra/extensions/litestar/email/backend.py
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_email.py -q
```

The module imports `vertebra._storage`; run `make dev` first when that extension is not built.

## Acceptance Criteria

- The default SES path imports no third-party HTTP client.
- The listed tests pass.
- The word `httpx` appears in the module only inside the `Literal` of upstream transport names.

## Notes & Discoveries

- Native `_NativeTransport`/`_NativeResponse` landed; `http_transport` defaults to `"native"`. A `_endpoint()` method is the URL builder tests patch. The signed `host` header is dropped before sending. 12 tests pass.
- `email` extra no longer lists `httpx2`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3 and 2.7.
