---
type: Task
id: native-hot-paths:ch07:t14
chapter_id: ch07-native-outbound-http
title: MCP client and stdio bridge
description: Move MCPStreamableHttpClient and the MCP stdio bridge to the native client and its SSE event reader, removing httpx, urllib, and Python SSE framing.
status: draft
state: completed
priority: medium
verification_strategy: Python public-seam tests on a loopback server
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/mcp/bridge.py
  - src/py/vertebra/utils/http_client.py
  - src/py/tests/unit/_wire.py
  - src/py/tests/unit/agent/test_mcp_client_wire.py
  - src/py/tests/unit/agent/test_mcp_auth_extensions.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
files:
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/mcp/bridge.py
tests:
  - src/py/tests/unit/agent/test_mcp_client_wire.py
  - src/py/tests/unit/agent/test_mcp_auth_extensions.py
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: 1c45da59
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.3, 2.7
tags: [python, mcp, sse, http-client]
---
# t14 — MCP client and stdio bridge

## Objective & Scope Boundary

Move `MCPStreamableHttpClient` and the MCP stdio bridge from `httpx`, `urllib`, and the Python SSE framing to the native client. [^chapter-spec] Both read responses that are either JSON or an SSE stream, so they use `AsyncHttpClient.stream` and `HttpResponseStream.next_events`. ch03 section 2.10 leaves `MCPStreamableHttpClient._http_client()` over per-loop `httpx2` clients, and ch03 t15 leaves a stdio bridge that picks an `httpx2` or `urllib` transport. This task replaces both with the native client; the stdio bridge moves too, which answers ch03's open question 9. Symbol names follow ch01.

## Bounded Read Manifest

- `agent/mcp/client.py` as ch03 leaves it: `__init__` (`client`, `transport`, `timeout_s`), `_exchange`, `_request_httpx`, `_read`, `_result`, `_BufferedStream`, `_default_http_request`, the session `DELETE` call, and the close path.
- `agent/mcp/bridge.py` as ch03 leaves it: the HTTP send path, `_BridgeStreamReader`, and the `iter_provider_lines` loop.
- Tests: `test_mcp_client_wire.py`, `test_mcp_auth_extensions.py`.

## Contracts & Edge Cases

`mcp/client.py`:

- `client: AsyncHttpClient | None = None`. `_http_client()` returns the injected client or one owned `AsyncHttpClient(timeout_s=self.timeout_s, follow_redirects=False)` for the instance. Remove the per-loop client map; `aclose` closes the one owned client.
- Rename `_request_httpx` to `_request_stream`: `async with await client.stream("POST", self.base_url, headers=headers, body=body) as response:`; pass `response`, `response.status`, and a header lookup to `_read`.
- `_result`: for `text/event-stream`, loop `events = await response.next_events()` until `None`; handle each `(event, data)` as today. Otherwise `body = await response.read()`.
- The `transport` callable seam stays. Its `bytes` SSE bodies are parsed by a module-private `_sse_events(body: bytes) -> list[tuple[str | None, str]]` that splits on blank lines with the same field rules; `_BufferedStream` is removed.
- Session delete: `await client.request("DELETE", self.base_url, headers=headers)`.
- Remove every `httpx2` import, `_default_http_request`, the `urllib` imports, and the `iter_sse` import.
- `HttpClientError` from the native client maps to the same `MCPClientError` the `httpx` errors map to today; where today's code lets transport errors propagate, they still propagate.
- Response headers reach `_header` through a small mapping built once per response from `response.headers`.

`mcp/bridge.py`:

- The HTTP path uses one `AsyncHttpClient` for the bridge process and `stream(...)`; SSE bodies are relayed from `next_chunk()` through a local line splitter, because the relay needs the SSE `id:` field that `next_events()` does not expose. Remove the `httpx2` and `urllib` transport selection.
- Remove the `iter_provider_lines` import.
- The stdio side is unchanged.

## Test Matrix

| File | Change | Expect |
| --- | --- | --- |
| `test_mcp_client_wire.py` | The `httpx2.MockTransport` doubles ch03 left become `WireServer(handler)` with `MCPStreamableHttpClient(server.url + "/rpc", client=AsyncHttpClient())` | Header, session, mode negotiation, notification, input-handler, and error assertions kept; URL assertions become path assertions |
| `test_mcp_client_wire.py` | Add `test_mcp_client_reads_sse_response_split_across_chunks` | Notification observed, then the result |
| `test_mcp_client_wire.py` | Add `test_mcp_client_reuses_one_connection` | `server.connections == 1` after three calls |
| `test_mcp_client_wire.py` | Add `test_mcp_client_default_transport_needs_no_optional_package` | Works with `httpx` and `httpx2` blocked through `sys.modules` |
| `test_mcp_auth_extensions.py` | Same swap to `WireServer` | Token provider, 401 challenge, and resource-indicator assertions kept |
| Bridge tests in the file ch03 uses for `mcp/bridge.py` | SSE response through `WireServer` | Lines forwarded in order with no worker thread per line |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/mcp/bridge.py src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_mcp_auth_extensions.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/mcp/bridge.py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_mcp_auth_extensions.py -q
```

## Acceptance Criteria

- `mcp/client.py` and `mcp/bridge.py` reference none of `httpx`, `httpx2`, `urllib.request`, `iter_sse`, or `iter_provider_lines`.
- The `client` parameter is typed `AsyncHttpClient | None`.
- Measurement: 1,000 sequential `tools/call` round trips against `WireServer` record microseconds per call before (ch03's pooled client) and after; both figures go in the worksheet.
- The listed tests pass.

## Notes & Discoveries

- `MCPStreamableHttpClient` uses one owned `AsyncHttpClient` (connect/read timeouts = `timeout_s`), `_request_stream`, `next_events()`, and a module-private `_sse_events` for the `transport` seam. `_default_http_request`, urllib, and the per-loop map are gone; `_close_owned_clients`/`_owned_client` were removed (only `bridges/mcp.py` used them).
- An injected client that follows redirects raises `ValueError` at construction: the native client has no per-request redirect override, and the bearer token must not follow a redirect.
- The stdio bridge's `PooledBridgeTransport` uses the native client; `UrllibBridgeTransport` is removed. The bridge keeps a small local line splitter (`_iter_lines`) because its relay needs the SSE `id:` field, which `next_events()` does not expose.
- `test_mcp_cli.py` bridge tests updated (urllib cases removed, thread-hop test kept against the pooled transport).
- `tools/call` measurement, stateless `MCPStreamableHttpClient.call("tools/call", ...)` against a JSON reply. Method: `WireServer` (the in-repo asyncio loopback server, same event loop as the client) answering every request; 20 warm-up calls, then 1,000 sequential awaited calls, five rounds with a fresh client each, best and median of the five. The current tree runs on a release `_vertebra`. The pooled `httpx2` before runs the Python package from its commit with the same release `_vertebra` (the HTTP path is pure Python `httpx2`); the `dd43135e` run uses that commit's worktree and its own release `_vertebra`. macOS arm64 (M1 Max), CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running.

  | Client | µs per call (best / median) | Connections for 5,100 calls |
  | --- | --- | --- |
  | `dd43135e`, new `httpx.AsyncClient` per call | 4,439.1 / 4,453.9 | 5,099 |
  | ch03 pooled `httpx2` client (`11dfa042`) | 524.9 / 526.1 | 5 |
  | Owned native `AsyncHttpClient` (current) | 174.6 / 176.6 | 5 |

  The native client is 3.0 times faster than the pooled `httpx2` client and 25 times faster than the per-call client. The `dd43135e` per-call client hits an intermittent `httpx.ConnectError` (one in 5,000 calls); the run that produced its row counts and skips failures. The `WireServer` handler runs on the same loop and is part of every figure.

- Remaining: none. The client code and tests are in `ff7215b3` and `1c45da59`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3 and 2.7.
