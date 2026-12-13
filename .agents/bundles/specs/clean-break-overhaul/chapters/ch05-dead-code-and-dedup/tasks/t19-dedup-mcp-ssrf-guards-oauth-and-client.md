---
type: Task
id: "ch05:t19"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate SSRF IP guards into agent/core/_validation.py across oauth_proxy.py and client.py"
description: "Add unified is_disallowed_ip, parse_literal_ip, and resolve_os_host_ips helpers to src/py/vertebra/agent/core/_validation.py and delete duplicated SSRF IP guard implementations from agent/mcp/oauth_proxy.py and agent/mcp/client.py."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/core/_validation.py:1-158"
  - "src/py/vertebra/agent/mcp/oauth_proxy.py:2224-2312"
  - "src/py/vertebra/agent/mcp/client.py:286-336"
  - "src/py/vertebra/agent/mcp/client.py:1465-1482"
  - "src/py/tests/unit/agent/mcp/test_oauth_proxy.py:1-80"
  - "src/py/tests/unit/agent/mcp/test_client.py:1-80"
files:
  - src/py/vertebra/agent/core/_validation.py
  - src/py/vertebra/agent/mcp/oauth_proxy.py
  - src/py/vertebra/agent/mcp/client.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
  - src/py/tests/unit/agent/mcp/test_client.py
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: agent-validation
    resource: "repo:src/py/vertebra/agent/core/_validation.py::validate_allowed_host_patterns"
    title: "Shared agent validation helpers"
  - id: mcp-oauth-proxy
    resource: "repo:src/py/vertebra/agent/mcp/oauth_proxy.py::_is_disallowed_ip"
    title: "Duplicated SSRF IP guard in oauth_proxy.py"
  - id: mcp-client
    resource: "repo:src/py/vertebra/agent/mcp/client.py::_is_blocked_ip"
    title: "Duplicated SSRF IP guard in client.py"
tags:
  - security
  - ssrf
  - mcp
  - deduplication
---

# ch05:t19 — Deduplicate SSRF IP Guards into `agent/core/_validation.py` Across `oauth_proxy.py` and `client.py`

## Objective & Scope Boundary

Consolidate the duplicated SSRF IP address guards in `src/py/vertebra/agent/mcp/oauth_proxy.py` (`_is_disallowed_ip`, `_resolve_os_host_ips`) and `src/py/vertebra/agent/mcp/client.py` (`_is_blocked_ip`) into one strict, shared implementation in `src/py/vertebra/agent/core/_validation.py`[^agent-validation][^mcp-oauth-proxy][^mcp-client].

Do not modify `agent/mcp/openapi.py` here (`ch05:t20` migrates `openapi.py` in Step 2).

## Bounded Read Manifest

- `src/py/vertebra/agent/core/_validation.py:1-158` — Shared agent host/numeric validation helpers.
- `src/py/vertebra/agent/mcp/oauth_proxy.py:2224-2312` — `_is_disallowed_ip`, `_resolve_os_host_ips`, and `_assert_safe_remote_url`.
- `src/py/vertebra/agent/mcp/client.py:286-336` and `1465-1482` — `validate_mcp_server_url` and `_is_blocked_ip`.
- `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` and `test_client.py` — Canonical MCP SSRF test suites.

## Contracts & Edge Cases

- **`src/py/vertebra/agent/core/_validation.py`**:
  - Define `_CGNAT_NETWORK: Final[ipaddress.IPv4Network] = ipaddress.IPv4Network("100.64.0.0/10")`.
  - Export `is_disallowed_ip(addr: ipaddress.IPv4Address | ipaddress.IPv6Address, *, allow_loopback: bool = False) -> bool`:
    - Unwraps IPv6 `ipv4_mapped` delegating recursively with `allow_loopback=allow_loopback`, rejects `sixtofour` if `is_disallowed_ip(addr.sixtofour, allow_loopback=False)` is true, and rejects `teredo` if either `server_ip` or `client_ip` fails `is_disallowed_ip(..., allow_loopback=False)`. Passing `allow_loopback=False` unconditionally for `sixtofour` and `teredo` guarantees tunneled IPv6 addresses embedding `127.0.0.1` (such as `2002:7f00:0001::`) cannot bypass SSRF checks when `allow_loopback=True`; only direct loopback (`127.0.0.0/8`, `::1`) and `ipv4_mapped` loopback (`::ffff:127.0.0.1`) are exempted under `allow_loopback=True`.
    - When `allow_loopback=True` and `resolved.is_loopback` is true, returns `False`.
    - Rejects IPv4 addresses inside `_CGNAT_NETWORK` (`100.64.0.0/10`).
    - Returns `True` if `is_private`, `is_loopback`, `is_link_local`, `is_multicast`, `is_reserved`, `is_unspecified`, or `not is_global`.
  - Export `parse_literal_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None` (strips IPv6 `%zone`, supports standard literals plus decimal and `0x` hex 32-bit IPv4 forms).
  - Export `resolve_os_host_ips(host: str, port: int | None = None) -> tuple[str, ...]` returning deduplicated IP strings from `socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)`.
- **`src/py/vertebra/agent/mcp/oauth_proxy.py`**:
  - Delete local `_CGNAT_NETWORK`, `_is_disallowed_ip`, and `_resolve_os_host_ips`; import `is_disallowed_ip` and `resolve_os_host_ips` from `vertebra.agent.core._validation`.
- **`src/py/vertebra/agent/mcp/client.py`**:
  - Delete local `_is_blocked_ip`; use `parse_literal_ip` and `is_disallowed_ip(literal_addr, allow_loopback=False)` inside `validate_mcp_server_url`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| OAuth proxy SSRF guards | `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` | Direct and `ipv4_mapped` loopback allowed only with `allow_insecure_localhost=True`; private, link-local, CGNAT, 6to4 (including `2002:7f00:0001::` even when `allow_insecure_localhost=True`), Teredo (including embedded loopback even when `allow_insecure_localhost=True`), and IPv4-mapped private IPv6 addresses are rejected. |
| MCP client URL SSRF guards | `src/py/tests/unit/agent/mcp/test_client.py` | `validate_mcp_server_url` rejects private, loopback, CGNAT (`100.64.0.1`), 6to4 (`2002:0a00:0001::`), and Teredo addresses when `allow_private_addresses=False`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/_validation.py src/py/vertebra/agent/mcp/oauth_proxy.py src/py/vertebra/agent/mcp/client.py
uv run --no-sync mypy src/py/vertebra/agent/core/_validation.py src/py/vertebra/agent/mcp/oauth_proxy.py src/py/vertebra/agent/mcp/client.py
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py src/py/tests/unit/agent/mcp/test_client.py -q --tb=short
```

## Acceptance Criteria

- [ ] `is_disallowed_ip`, `parse_literal_ip`, and `resolve_os_host_ips` live once in `agent/core/_validation.py`.
- [ ] `oauth_proxy.py` and `client.py` remove their duplicate IP guard functions and both enforce CGNAT, 6to4, Teredo, and IPv4-mapped IPv6 checks.
- [ ] `ruff`, `mypy`, `test_oauth_proxy.py`, and `test_client.py` pass cleanly.
