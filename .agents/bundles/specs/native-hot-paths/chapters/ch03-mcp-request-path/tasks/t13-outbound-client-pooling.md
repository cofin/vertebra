---
type: Task
id: native-hot-paths:ch03:t13
chapter_id: ch03-mcp-request-path
title: Pool outbound clients on httpx2
description: Give MCPStreamableHttpClient and MCPToolBridge one pooled httpx2 client per instance behind a private accessor, closed in aclose, and remove httpx imports from both modules.
status: draft
state: pending
priority: high
verification_strategy: tdd
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/bridges/mcp.py
  - src/py/vertebra/utils/module_loader.py
  - pyproject.toml
  - tools/scripts/check_extras.py
  - src/py/tests/unit/agent/test_mcp_client_wire.py
  - src/py/tests/unit/agent/test_a2a_bridge_wire.py
files:
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/bridges/mcp.py
  - pyproject.toml
tests:
  - src/py/tests/unit/agent/test_mcp_client_wire.py
  - src/py/tests/unit/agent/test_a2a_bridge_wire.py
estimated_loc: 220
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 2 and section 8
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Section 2.10
tags: [mcp, http-client, pooling]
---
# t13 — Pool outbound clients on httpx2

## Objective & Scope Boundary

`MCPStreamableHttpClient._exchange` and the A2A tool bridge build an HTTP client for each outbound call, which costs 4.7 ms before the handshake. [^research] Each instance now owns one pooled client. New code imports `httpx2`. ch07 later swaps the library behind the same accessor.

Out of scope: the `urllib` path in `client.py` used when no HTTP library is installed, and the native client (ch07).

## Bounded Read Manifest

- `client.py` — `MCPStreamableHttpClient.__init__`, `_exchange`, `_request_httpx`, `aclose`, `_default_http_request`.
- `bridges/mcp.py` — `_http_transport`, `MCPToolBridge`, `a2a_card_to_mcp_tools`.
- `module_loader.py` — `import_optional`, `ensure_module`.
- `pyproject.toml` — `[project.optional-dependencies]`, the `httpx` entry.
- `tools/scripts/check_extras.py` — how an optional import maps to an extra.

## Symbol & Signature Contracts

Follow chapter spec section 2.10. [^chapter-spec]

`client.py`:

```python
def _http_client(self) -> Any | None: ...
async def aclose(self) -> None: ...
```

- `_http_client` returns the injected `client` when one was passed. Otherwise, when `import_optional("httpx2")` succeeds, it returns the client stored for `asyncio.get_running_loop()` in `self._owned_clients: dict[asyncio.AbstractEventLoop, Any]`, creating `httpx2.AsyncClient(timeout=self.timeout_s, follow_redirects=False)` on first use. It returns `None` when `httpx2` is absent.
- `_exchange` calls `_http_client()` once and uses `_request_httpx` when a client is returned. Rename `_request_httpx` to `_request_pooled`.
- `aclose` ends the session as now, then closes owned clients. It awaits `aclose()` for the client of the running loop. For a client on another loop that is still running it uses `asyncio.run_coroutine_threadsafe(client.aclose(), loop)`. It never closes an injected client. The docstring states this.
- `MCPStreamableHttpClient` gains `__aenter__` and `__aexit__` that call `aclose`.

`bridges/mcp.py`:

```python
class MCPToolBridge:
    def __init__(self, card: AgentCard, *, transport: _Transport | None = None, prefix: str | None = None,
                 endpoint: str | None = None, client: Any | None = None, dialect: _Dialect = "1.0",
                 tenant: str = "") -> None: ...
    tools: list[Tool]
    def _http_client(self) -> Any: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> Self: ...
    async def __aexit__(self, *exc_info: object) -> None: ...
```

- `_dialect` values are `"1.0"` and `"0.3"` after ch01.
- `_http_transport(url, get_client)` takes a callable that returns the client, so the bridge accessor is the only place a client is created. The owned client is `httpx2.AsyncClient()` obtained with `ensure_module("httpx2", package="httpx2", extra="httpx2")`, one per running loop, as in `client.py`.
- `from_agent_card` and `a2a_card_to_mcp_tools` build tools with a caller-supplied `transport` or `client`. With neither they raise `ValueError("Pass transport= or client=, or use MCPToolBridge(card) to own a pooled client")`.
- `from_a2a_service` is unchanged.

`pyproject.toml`: add the optional dependency `httpx2 = ["httpx2>=2.16"]`. Leave the `httpx` entry for ch07 to remove. Run `uv lock` only if `check_extras` or `check_package_metadata` requires it.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| 100 sequential `call_tool` calls | One client constructed |
| Injected client | Never closed by `aclose` |
| `aclose` called twice | Second call is a no-op |
| Call after `aclose` | A new owned client is created on demand |
| Same instance used on two loops | Each loop gets its own client; both are closed |
| `httpx2` not installed, MCP client | `urllib` path as now |
| `httpx2` not installed, `MCPToolBridge(card)` without transport or client | `MissingDependencyError` naming the `httpx2` extra on first call |
| Custom `transport` callable | No client is created |

## Public-Seam Test Blueprint

`test_mcp_client_wire.py`, against a local in-process HTTP server or an `httpx2.MockTransport`-backed injected factory:

- Ten calls on one `MCPStreamableHttpClient` construct one `httpx2.AsyncClient`; count with a patch on the constructor.
- `aclose` closes the owned client and leaves an injected client open.
- `async with MCPStreamableHttpClient(...)` closes on exit.
- A session-mode client sends `DELETE` on `aclose` and then closes its pool.

`test_a2a_bridge_wire.py`:

- `MCPToolBridge(card)` tools share one client across five invocations; `aclose` closes it.
- `MCPToolBridge.from_agent_card(card)` without transport or client raises `ValueError`.
- `from_agent_card(card, client=injected)` and `from_agent_card(card, transport=fn)` behave as before.

## Verification

```bash
make lint-py
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_a2a_bridge_wire.py -q
```

## Acceptance Criteria

- Per-call client construction is gone: the second and later calls on one instance are at least 4 ms faster than the first. Record the mean per-call time over 50 calls against a local server, before and after.
- `grep -n "httpx\b" src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/bridges/mcp.py` shows only `httpx2`.
- Each class creates clients in exactly one method, `_http_client`.
- `docs/reference/agent.md` shows `MCPToolBridge(card)` with `aclose` or `async with`.
- No inline `#` comments; Google-style docstrings; PEP 604 types.

## Notes & Discoveries

- `httpx2` 2.16.2 is installed in the project environment and present in `uv.lock`.
- `pyproject.toml` and `test_a2a_bridge_wire.py` are also in reach of ch07 and ch04; see planner notes.
- Measurement: mean per-call time over 50 `call_tool` calls against a local `ThreadingHTTPServer`, best of three rounds, debug extension, host load average above 50. Per-call `httpx` client: 9.5–16.9 ms across five runs. Pooled `httpx2` client: 1.0–4.3 ms across five runs. In the two quietest pooled runs the first call takes 2.2 ms and 5.4 ms and later calls average 1.0 ms and 1.8 ms. The gap between the first and later calls ranges from 0.4 ms to 4.9 ms under this load, so the 4 ms first-call criterion needs a quiet host to confirm.
- `agent/mcp/client.py` holds the per-loop helpers `_owned_client` and `_close_owned_clients`; `agent/bridges/mcp.py` imports them. `_owned_client` drops entries for closed loops when it creates a client.
- `aclose` waits for the close it schedules on another running loop, so both clients are closed when it returns.
- Session termination sends `DELETE` through the pooled client when `httpx2` is installed and through `urllib` otherwise.
- Both test files import `httpx2`; neither imports `httpx`.
- `uv lock --check` reports a stale lockfile after the `httpx2` extra is added. `check_extras` and `check_package_metadata` pass without relocking, so `uv.lock` is unchanged.
- `make lint-py` stops at its first Ruff step on `src/py/vertebra/agent/core/sse.py` (I001), a file owned by another task.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 2 and section 8.
[^chapter-spec]: [Chapter spec](../spec.md), section 2.10.
