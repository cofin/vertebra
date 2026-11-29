---
type: Task
id: native-hot-paths:ch03:t15
chapter_id: ch03-mcp-request-path
title: Decode once and keep one connection in the stdio bridge
description: Decode each stdio line once, forward over one pooled httpx2 connection, and read SSE responses without a thread hop per line.
status: draft
state: pending
priority: medium
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t13"]
read_set:
  - src/py/vertebra/agent/mcp/bridge.py
  - src/py/vertebra/agent/mcp/client.py
  - src/py/tests/unit/cli/test_mcp_cli.py
files:
  - src/py/vertebra/agent/mcp/bridge.py
tests:
  - src/py/tests/unit/cli/test_mcp_cli.py
estimated_loc: 230
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 12
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Requirement M12
tags: [mcp, stdio, bridge, http-client]
---
# t15 — Decode once and keep one connection in the stdio bridge

## Objective & Scope Boundary

The stdio bridge decodes each input line three times, opens a new connection for each message, and hops to a worker thread for each SSE line. [^research] After this task it decodes once, reuses one pooled connection, and reads SSE bytes on the event loop.

The dependency on t13 exists because t13 adds the `httpx2` extra.

Out of scope: `stdio.py` (the in-process stdio server) and token sources.

## Bounded Read Manifest

- `bridge.py` — `BridgeResponse`, `BridgeTransport`, `UrllibBridgeTransport`, `run_stdio_http_bridge`, `_iter_urllib_stream`, `_decode_frame_metadata`, `_consume_sse_stream`, `_BridgeStreamReader`, `_run_bridge_async` with `_send_http`, `_send_with_auth_retry`, `_handle_input_line`, `_sse_relay_loop`.
- `client.py` — `mcp_request_headers`, which accepts `bytes | Mapping[str, Any]`.

## Contracts & Edge Cases

Single decode:

- `_handle_input_line` decodes the line once with `decode_json`. A line that is not a JSON object is forwarded as bytes with `method_name = None`, as now.
- Method and id come from the decoded mapping. Remove `_decode_frame_metadata`.
- `_send_with_auth_retry` gains `frame: Mapping[str, Any] | None` and passes it to `mcp_request_headers` in place of the bytes, so headers are derived without a decode.
- The payload is re-encoded only when stateless-mode metadata is merged, as now. Otherwise the original bytes are sent.

Pooled transport:

```python
class PooledBridgeTransport:
    def __init__(self, *, client: Any | None = None) -> None: ...
    async def request(self, method: str, url: str, headers: Mapping[str, str], body: bytes,
                      timeout_s: float) -> BridgeResponse: ...
    async def aclose(self) -> None: ...
```

- It owns one `httpx2.AsyncClient` created on first use. SSE responses are returned with `stream=response.aiter_bytes()` and the response is closed when the iterator ends or is closed. Other responses are read fully.
- The SSE rule matches `UrllibBridgeTransport`: stream when the method is `GET` or the `Mcp-Method` header is not `initialize`, the request accepts `text/event-stream`, and the response content type is `text/event-stream`.
- `run_stdio_http_bridge` and `_run_bridge_async` select `PooledBridgeTransport()` when no transport is passed and `import_optional("httpx2")` succeeds, and `UrllibBridgeTransport()` otherwise. The bridge closes a transport it created.
- `UrllibBridgeTransport` stays as the dependency-free transport. `_iter_urllib_stream` reads with `resp.read1(65536)` per thread hop and yields the chunk; `_consume_sse_stream` already splits lines from arbitrary chunks. Confirm that by reading it, and fix the splitter there if it assumes one line per chunk.
- Rules: no inline `#` comments, JSON through `vertebra.utils.serializers`, the name `PooledBridgeTransport` states the role.

Edge cases:

| Case | Behavior |
| --- | --- |
| Line is invalid JSON | Forwarded unchanged; server error is relayed |
| Line exceeds `max_message_bytes` | Local `-32600` error, no request |
| `401` response | Token invalidated, one retry on the same connection |
| SSE event split across two chunks | Emitted once, complete |
| Server closes the stream mid-event | Partial event dropped; relay loop reconnects as now |
| `notifications/cancelled` for an active POST | The POST scope is cancelled and its response closed |
| Custom callable transport | Called as now |

## Test Matrix

Tests live in `src/py/tests/unit/cli/test_mcp_cli.py`, the existing home of bridge tests, and drive `_run_bridge_async` with in-memory stdin and stdout.

| Test | Assertion |
| --- | --- |
| Three requests through a recording `BridgeTransport` | A patch on `decode_json` in `bridge.py` counts one decode per input line |
| Three requests through `PooledBridgeTransport` against a local server | The server sees one TCP connection |
| SSE response with five events | Five lines on stdout in order |
| SSE bytes delivered in 3-byte chunks | Same five lines |
| `UrllibBridgeTransport` SSE with 200 events | `anyio.to_thread.run_sync` is called fewer than 20 times |
| `401` then `200` | One retry; output is the `200` body |
| Bridge exit | The owned transport's client is closed |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/cli/test_mcp_cli.py -q
```

## Acceptance Criteria

- One JSON decode per input line on the request path.
- One connection for a bridge session with `PooledBridgeTransport`.
- Record the per-message round-trip time for 100 `ping` messages against a local server before and after.
- Record the thread-hop count for a 200-event SSE response before and after.
- `bridge.py` imports no `httpx`.

## Notes & Discoveries

- Measurements drive `_run_bridge_async` against a local `ThreadingHTTPServer` with HTTP/1.1 keep-alive, debug extension, CPython 3.12, host load average 9–25. Each figure is the minimum over interleaved before/after rounds of 100 `ping` messages.
- Plain HTTP on loopback, 8 rounds: 707 µs per message before (urllib, one connection per message), 715 µs after (`PooledBridgeTransport`). Pooling gives no per-message gain here: a bare `httpx2` `build_request` + `send` loop against the same server costs 646 µs per request, so the bridge adds about 70 µs over the library floor.
- HTTPS on loopback (self-signed RSA-2048 certificate), 6 rounds: 2636 µs per message before, 1393 µs after. The gain is the TLS handshake that no longer runs per message.
- Thread hops for one 200-event SSE response through `UrllibBridgeTransport`, counted as `anyio.to_thread.run_sync` calls: 402 before, 3–4 after (one for the request, the rest `read1` chunks). `PooledBridgeTransport` uses no thread hop.
- `_consume_sse_stream` splits lines with `iter_provider_lines`, which buffers across arbitrary chunks and handles a `\r\n` split between chunks. It needed no change.
- `_run_bridge_async` selects and closes the transport and delegates the session to `_relay_stdio_session`, which holds `_send_http`, `_send_with_auth_retry`, `_handle_input_line`, and `_sse_relay_loop`.
- `_streams_sse` holds the SSE rule for both transports. `PooledBridgeTransport` also requires a status below 400, which matches urllib, where an error status is read fully through `HTTPError`.
- `PooledBridgeTransport` does not follow redirects; `UrllibBridgeTransport` follows them through `urllib`.
- `PooledBridgeTransport.aclose` leaves an injected client open, as the t13 clients do.
- A non-object line (invalid JSON or a batch array) reaches `mcp_request_headers` as an empty mapping, so it is not decoded a second time.
- A read timeout or socket error inside a POST SSE relay (`_relay_post`) is not caught by either transport and ends the bridge task group. This behavior predates the task.
- `agent/mcp/__init__.py` exports only `run_stdio_http_bridge` from this module, so `PooledBridgeTransport` is importable from `vertebra.agent.mcp.bridge` only. `docs/` and `knowledge/` do not name the bridge transports.
- A before/after loop that opens more than a few thousand loopback connections with the urllib transport fails with `URLError: Operation timed out` on macOS once sockets pile up in `TIME_WAIT`.
- `make lint-py` was not run; `ruff check`, `ruff format --check`, `mypy`, and `pyright` pass on `bridge.py`, and `ruff` and `mypy` pass on `test_mcp_cli.py`.

- `_relay_post` answers its request with JSON-RPC error `-32603` ("MCP SSE response failed: <type>") when the POST SSE stream raises a transport error (read timeout, socket error, or an `httpx2` error), and the bridge keeps running. Test: `test_bridge_reports_a_post_stream_transport_failure_and_keeps_running`.
- `PooledBridgeTransport` is in `vertebra.agent.mcp.bridge.__all__` with the other bridge types; `vertebra.agent.mcp` exports only `run_stdio_http_bridge` from this module and no other bridge type, so it is not added there.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 12.
[^chapter-spec]: [Chapter spec](../spec.md), requirement M12.
