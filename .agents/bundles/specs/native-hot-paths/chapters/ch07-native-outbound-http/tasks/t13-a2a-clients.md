---
type: Task
id: native-hot-paths:ch07:t13
chapter_id: ch07-native-outbound-http
title: A2A webhook and bridge clients
description: Move A2A push-notification delivery and the A2A bridge transport to the native client with a connect-time public-address policy.
status: draft
state: completed
priority: medium
verification_strategy: Python public-seam tests with in-process requesters and a loopback server
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/bridges/mcp.py
  - src/py/vertebra/utils/http_client.py
  - src/py/tests/unit/_wire.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/unit/agent/test_a2a_bridge_wire.py
  - src/py/tests/integration/agent/a2a_conformance_app.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
files:
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/bridges/mcp.py
tests:
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/unit/agent/test_a2a_bridge_wire.py
  - src/py/tests/integration/agent/a2a_conformance_app.py
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: 862808b7
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.3, 2.7, 2.13
tags: [python, a2a, webhooks, http-client]
---
# t13 — A2A webhook and bridge clients

## Objective & Scope Boundary

Move A2A push-notification delivery and the A2A bridge transport from `httpx` to the native client. [^chapter-spec] ch04 section 2.9 leaves a delivery queue, a `_client(scheme, host, port)` accessor over per-host `httpx2` clients, and a DNS validation cache in `PushNotificationDispatcher`. ch03 section 2.10 leaves `MCPToolBridge._http_client()`. This task replaces the body of both accessors and moves connect-time address checks into the client.

## Bounded Read Manifest

- `agent/a2a/service.py`: `PushNotificationDispatcher` as ch04 leaves it: `__init__`, `validate_webhook_url`, `_deliver`, and its close path.
- `agent/bridges/mcp.py`: `_http_transport` as ch03 leaves it, and the callers that pass `client`.
- Tests: `test_a2a_lifecycle.py` and `test_a2a_protocol.py` push cases, `test_a2a_bridge_wire.py`, `integration/agent/a2a_conformance_app.py`.

## Contracts & Edge Cases

`a2a/service.py`:

- `http_client: AsyncHttpRequester | None = None`. Remove the `transport` parameter and every `httpx2` import. The queue parameters ch04 added are unchanged.
- `_client(scheme, host, port)` returns the injected requester or one owned `AsyncHttpClient(timeout_s=10.0, follow_redirects=False, address_policy="any" if allow_insecure_webhooks else "public")` for the dispatcher. Remove the 64-entry per-host LRU and the per-loop client map; one native client serves every host and loop, and TLS server names follow the URL hostname.
- The DNS validation cache stays as the registration and pre-send check. Delivery no longer connects to the cached address.
- `_deliver` sends to the original URL: `await client.request("POST", config.url, headers=headers, body=payload, timeout_s=10.0)`. Remove the resolved-IP URL rewrite, the `Host` header override, and the `sni_hostname` extension. TLS verifies against the hostname.
- `validate_webhook_url` keeps its scheme, hostname, metadata-host, and internal-name checks and its registration-time resolution check. The connect-time guard is the client's address policy, which also covers DNS answers that change after validation.
- An injected `AsyncHttpClient` whose `address_policy` is not `"public"` raises `ValueError("Webhook client must use the public address policy")` at construction unless `allow_insecure_webhooks` is true. Other requester objects are accepted as is.
- Delivery failures stay suppressed: catch `HttpClientError` where `httpx.HTTPError` was caught.
- Non-2xx responses are not errors, as today.

`bridges/mcp.py`:

- `MCPToolBridge(..., client: AsyncHttpRequester | None = None, ...)`, `MCPToolBridge.from_agent_card`, and `a2a_card_to_mcp_tools` take the same type.
- `MCPToolBridge._http_client()` returns the injected requester or one owned `AsyncHttpClient` for the instance, not one per loop. `aclose` closes only the owned client.
- `post`: `response = await client.request("POST", url, headers={"Content-Type": "application/json", "Accept": "application/json", **headers}, body=encode_json_bytes(payload))`, `response.raise_for_status()`, `decode_json(response.content)`.

## Test Matrix

| File | Change | Expect |
| --- | --- | --- |
| `test_a2a_lifecycle.py` | The `httpx2.MockTransport` webhook doubles ch04 left become `http_client=StubRequester(webhook)` | Authorization schemes, media type, body, and owner scoping assertions kept; URL asserted as the configured URL, not an IP rewrite |
| `test_a2a_lifecycle.py` | Add `test_push_delivery_over_native_client` with `WireServer` and `allow_insecure_webhooks=True` | One POST with the payload |
| `test_a2a_lifecycle.py` | Add `test_push_delivery_refuses_private_address_at_connect`: default dispatcher, `validate_webhook_url` patched to accept (a DNS answer that changed after validation), target `http://127.0.0.1:<port>/hook` on `WireServer` | No request reaches the server; delivery error is suppressed |
| `test_a2a_lifecycle.py` | Add `test_dispatcher_rejects_injected_client_without_public_policy` | `ValueError` |
| `test_a2a_protocol.py` | Double swap | Unchanged assertions |
| `test_a2a_bridge_wire.py` | `client=` takes `StubRequester` | Request headers, body, and error envelope assertions kept |
| `a2a_conformance_app.py` | `PushNotificationDispatcher(http_client=StubRequester(lambda *_: HttpResponse(204)))` | App imports without `httpx` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/bridges/mcp.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_bridge_wire.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/bridges/mcp.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_bridge_wire.py -q
```

## Acceptance Criteria

- Neither module references `httpx` or `httpx2`.
- No webhook request is sent to an IP-literal rewrite of the URL.
- Measurement: 1,000 sequential deliveries to `WireServer` through the owned client record microseconds per delivery before (ch04's pooled client) and after; both figures go in the worksheet.
- The listed tests pass.

## Notes & Discoveries

- `agent/bridges/mcp.py` moved to the native client (one owned `AsyncHttpClient` per bridge, `AsyncHttpRequester` parameters); `test_a2a_bridge_wire.py` runs on `WireServer`/`StubRequester`.
- `PushNotificationDispatcher` delivers through one owned `AsyncHttpClient(timeout_s=10.0, follow_redirects=False)` with `address_policy="public"` unless `allow_insecure_webhooks` is set, sends to the original URL, and catches `HttpClientError` (`862808b7`). `test_a2a_lifecycle.py`, `test_a2a_protocol.py`, and `a2a_conformance_app.py` run on the native client, and the `httpx2` extra is gone.
- Delivery measurement, `PushNotificationDispatcher.dispatch` awaited per event (one `TaskArtifactUpdateEvent`, 204 reply). Method: `WireServer` (the in-repo asyncio loopback server, same event loop as the client) answering every request; 20 warm-up calls, then 1,000 sequential awaited calls, five rounds with a fresh client each, best and median of the five. The current tree runs on a release `_vertebra`. The pooled `httpx2` before runs the Python package from its commit with the same release `_vertebra` (the HTTP path is pure Python `httpx2`); the `dd43135e` run uses that commit's worktree and its own release `_vertebra`. macOS arm64 (M1 Max), CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running.

  | Client | µs per delivery (best / median) | Connections for 5,100 deliveries |
  | --- | --- | --- |
  | `dd43135e`, new `httpx.AsyncClient` per delivery | 4,430.6 / 11,134.0 | 5,099 |
  | ch04 pooled `httpx2` client (`60b84ac5`) | 350.2 / 376.2 | 5 |
  | Owned native `AsyncHttpClient` (current) | 102.9 / 105.8 | 5 |

  The native client is 3.4 times faster than the pooled `httpx2` client and 43 times faster than the per-delivery client, whose cost is `httpx.AsyncClient` construction (about 5 ms each for its TLS context). The `dd43135e` path dropped one delivery to a suppressed connect error in 5,000.

- Remaining: none. The code and tests are in `862808b7`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3, 2.7, and 2.13.
