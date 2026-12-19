---
type: Task
id: "ch08:t02"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "Agent sessions, ACP, Gemini Live, 3.14t locks, and non-MCP dedup"
description: "Collapse SQL session load_state to one SELECT, harden ACP sessions/proxy/connection/routes/service and bridges, add lazy Gemini Live PCM parsing, lock 3.14t OrderedDicts and lazy clients, and deduplicate non-MCP agent modules."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t08"
read_set:
  - src/py/vertebra/agent/sessions/sql.py
  - src/py/vertebra/agent/acp/sessions.py
  - src/py/vertebra/agent/acp/proxy.py
  - src/py/vertebra/agent/acp/connection.py
  - src/py/vertebra/agent/acp/routes.py
  - src/py/vertebra/agent/acp/service.py
  - src/py/vertebra/agent/bridges/acp.py
  - src/py/vertebra/agent/live/gemini.py
  - src/py/vertebra/agent/hooks.py
  - src/py/vertebra/agent/a2a/service/streaming.py
  - src/py/vertebra/agent/bots/slack.py
  - src/py/vertebra/agent/providers/_http.py
  - src/py/vertebra/agent/classifiers/_transport.py
files:
  - src/py/vertebra/agent/sessions/sql.py
  - src/py/vertebra/agent/acp/sessions.py
  - src/py/vertebra/agent/acp/proxy.py
  - src/py/vertebra/agent/acp/connection.py
  - src/py/vertebra/agent/acp/routes.py
  - src/py/vertebra/agent/acp/service.py
  - src/py/vertebra/agent/bridges/acp.py
  - src/py/vertebra/agent/live/gemini.py
  - src/py/vertebra/agent/hooks.py
  - src/py/vertebra/agent/a2a/service/shared.py
  - src/py/vertebra/agent/a2a/service/core.py
  - src/py/vertebra/agent/a2a/service/execution.py
  - src/py/vertebra/agent/a2a/service/streaming.py
  - src/py/vertebra/agent/a2a/service/v03.py
  - src/py/vertebra/agent/bots/_http.py
  - src/py/vertebra/agent/bots/slack.py
  - src/py/vertebra/agent/bots/discord.py
  - src/py/vertebra/agent/bots/gchat.py
  - src/py/vertebra/agent/providers/_http.py
  - src/py/vertebra/agent/providers/_history.py
  - src/py/vertebra/agent/providers/_stream.py
  - src/py/vertebra/agent/providers/anthropic.py
  - src/py/vertebra/agent/providers/bedrock.py
  - src/py/vertebra/agent/providers/chat.py
  - src/py/vertebra/agent/providers/google.py
  - src/py/vertebra/agent/providers/ollama.py
  - src/py/vertebra/agent/providers/responses.py
  - src/py/vertebra/agent/classifiers/_transport.py
  - src/py/vertebra/agent/classifiers/_parsing.py
  - src/py/vertebra/agent/classifiers/gemini.py
  - src/py/vertebra/agent/classifiers/openai.py
  - src/py/vertebra/agent/classifiers/llm.py
tests:
  - src/py/tests/unit/agent/test_sessions.py
  - src/py/tests/unit/agent/test_gemini_live_bridge.py
  - src/py/tests/unit/agent/test_hooks.py
  - src/py/tests/unit/agent/test_agent_bridges.py
  - src/py/tests/unit/agent/acp/test_client_and_proxy.py
  - src/py/tests/unit/agent/acp/test_connection.py
  - src/py/tests/unit/agent/acp/test_mount_ws.py
  - src/py/tests/unit/agent/acp/test_service.py
  - src/py/tests/unit/agent/a2a/test_service.py
  - src/py/tests/unit/agent/bots/test_slack.py
  - src/py/tests/unit/agent/bots/test_discord.py
  - src/py/tests/unit/agent/bots/test_gchat.py
  - src/py/tests/unit/agent/providers/test_http.py
  - src/py/tests/unit/agent/classifiers/test_classifiers.py
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: sessions-sql
    resource: repo:src/py/vertebra/agent/sessions/sql.py
    title: "SQLSpec and Alchemy agent session stores"
  - id: acp-sessions
    resource: repo:src/py/vertebra/agent/acp/sessions.py
    title: "SQLSpecACPSessionIndex and KVACPSessionIndex"
  - id: acp-proxy
    resource: repo:src/py/vertebra/agent/acp/proxy.py
    title: "ACPProxyMount per-frame rewrite"
  - id: acp-conn
    resource: repo:src/py/vertebra/agent/acp/connection.py
    title: "ACP connection unbounded notification channel"
  - id: acp-routes
    resource: repo:src/py/vertebra/agent/acp/routes.py
    title: "ACP HTTP session registry without TTL eviction"
  - id: acp-service
    resource: repo:src/py/vertebra/agent/acp/service.py
    title: "ACP service terminal release and connection cleanup"
  - id: bridges-acp
    resource: repo:src/py/vertebra/agent/bridges/acp.py
    title: "ACP bridge session close cleanup"
  - id: live-gemini
    resource: repo:src/py/vertebra/agent/live/gemini.py
    title: "GeminiLiveBridge per-frame JSON decode"
  - id: a2a-stream
    resource: repo:src/py/vertebra/agent/a2a/service/streaming.py
    title: "A2A streaming unlocked OrderedDict mutation"
  - id: agent-hooks
    resource: repo:src/py/vertebra/agent/hooks.py
    title: "ModelConsultTool unlocked OrderedDict counter"
  - id: bots-slack
    resource: repo:src/py/vertebra/agent/bots/slack.py
    title: "Slack adapter unlocked OrderedDict and lazy client init"
tags:
  - agent
  - acp
  - sessions
  - concurrency
  - debloat
---

# ch08:t02: Agent sessions, ACP, Gemini Live, 3.14t locks, and non-MCP dedup

## Objective & Scope Boundary

Implement R8.2 across non-MCP agent storage, ACP, Gemini Live, `3.14t` locking, and non-breaking code consolidation (`-1,650` to `-2,050` LOC)[^ch08-spec]. Depends on `ch01:t08` because both touch `acp/service.py`; explicitly exclude `ch01:t08`'s SSRF `address_policy="public"` enforcement in `acp/service.py`, `bridges/a2a.py`, and `aistudio/exporter.py`.

## Bounded Read Manifest

- `src/py/vertebra/agent/sessions/sql.py` — `SQLSpecSessionStore.load_state`, `AlchemySessionStore.load_state`, CAS updates[^sessions-sql].
- `src/py/vertebra/agent/acp/sessions.py` — `SQLSpecACPSessionIndex`, `KVACPSessionIndex`[^acp-sessions].
- `src/py/vertebra/agent/acp/{proxy,connection,routes,service}.py` and `src/py/vertebra/agent/bridges/acp.py` — frame rewriting, channel bounds, HTTP session TTL, `finally:` cleanup[^acp-proxy][^acp-conn][^acp-routes][^acp-service][^bridges-acp].
- `src/py/vertebra/agent/live/gemini.py` — `_is_client_setup_frame`, `_decode_upstream_frame`[^live-gemini].
- `src/py/vertebra/agent/a2a/service/streaming.py`, `src/py/vertebra/agent/hooks.py`, `src/py/vertebra/agent/bots/slack.py` — `3.14t` `OrderedDict` and lazy HTTP client locks[^a2a-stream][^agent-hooks][^bots-slack].

## Contracts & Edge Cases

- **Single-query SQL sessions (`sessions/sql.py`)**: Merge three sequential `SELECT`s in `SQLSpecSessionStore.load_state` and `AlchemySessionStore.load_state` into one `SELECT`, pre-format static SQL in `__init__`, replace full-blob `WHERE messages = :expected_messages` with version/hash CAS, and factor shared SQL/Alchemy session helpers[^sessions-sql].
- **ACP session indexes (`acp/sessions.py`)**:
  - Lock `SQLSpecACPSessionIndex.ensure_table` and add `CREATE INDEX IF NOT EXISTS ... (owner, updated_at DESC, session_id DESC)`[^acp-sessions].
  - Replace `DELETE` plus `INSERT` in `SQLSpecACPSessionIndex.put` with dialect-safe atomic upsert (`ON CONFLICT ... DO UPDATE`)[^acp-sessions].
  - Remove O(N) `await self._store.get()` liveness checks under `self._lock` in `KVACPSessionIndex.put`; update the index in O(1) and prune expired entries lazily in `list_sessions()`[^acp-sessions].
- **ACP proxy, connection, routes & shielded cleanup**:
  - Fast byte/substring pre-check (`b"session/new"`, `b"session/load"`, `b"session/request_permission"`) and lazy `_resolve_injected_mcp_servers` before JSON decoding in `ACPProxyMount`[^acp-proxy].
  - Replace `create_memory_channel(math.inf)` in `acp/connection.py` with a bounded channel (`max_queued_notifications`, default 4096) preserving barrier flush semantics[^acp-conn].
  - Track monotonic `last_accessed` on local `_http_sessions` in `acp/routes.py` and evict expired entries using `http_session_ttl_seconds` before rejecting with 503[^acp-routes].
  - Wrap `terminal/release` and `_cleanup_connection_sessions` in `acp/service.py` and `client.close_session` in `bridges/acp.py` with `shield_cleanup(...)` inside `finally:` blocks[^acp-service][^bridges-acp].
- **Gemini Live lazy PCM parsing (`live/gemini.py`)**: Pre-screen audio frames via fast bytes/str substring checks before invoking `decode_json` in `_is_client_setup_frame` and `_decode_upstream_frame`[^live-gemini].
- **3.14t locking & non-MCP consolidation**:
  - Guard `a2a/service/streaming.py` `_recent_events` with `service._events_lock`, guard `ModelConsultTool._scoped_counts` in `hooks.py`, and guard `_seen_events` plus lazy client init (`_ensure_client`) across `bots/{slack,discord,gchat}.py` and `providers/_http.py` with `threading.Lock`[^a2a-stream][^agent-hooks][^bots-slack].
  - Consolidate shared HTTP client/header/retry helpers across `bots/`, `providers/`, `classifiers/`, and `a2a/service/` (`-1,650` to `-2,050` LOC) with zero signature or export removals.

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| Single `SELECT` & version CAS | `test_sessions.py` | `load_state` executes 1 SQL statement; concurrent stale writes fail CAS without full-blob comparison. |
| Atomic upsert & O(1) KV `put` | `test_client_and_proxy.py`, `test_service.py` | Concurrent `SQLSpecACPSessionIndex.put` never loses rows; `KVACPSessionIndex.put` issues zero `store.get` scans. |
| Lazy proxy & PCM fast paths | `test_client_and_proxy.py`, `test_gemini_live_bridge.py` | Non-session ACP frames and PCM audio frames bypass `decode_json` and `_resolve_injected_mcp_servers`. |
| TTL eviction, bounded channel & shielded `finally` | `test_connection.py`, `test_mount_ws.py`, `test_service.py`, `test_agent_bridges.py` | Expired local HTTP sessions evict instead of wedging at 10,000; cancelled tasks still run `terminal/release` and `close_session`. |
| Multi-threaded `OrderedDict` & client init | `test_service.py` (a2a), `test_hooks.py`, `test_slack.py`, `test_http.py` | Barrier-synchronized threads mutate caches and lazy clients without `RuntimeError` or double initialization. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/sessions/sql.py src/py/vertebra/agent/acp src/py/vertebra/agent/bridges/acp.py src/py/vertebra/agent/live/gemini.py src/py/vertebra/agent/hooks.py src/py/vertebra/agent/a2a/service src/py/vertebra/agent/bots src/py/vertebra/agent/providers src/py/vertebra/agent/classifiers
uv run --no-sync mypy src/py/vertebra/agent/sessions/sql.py src/py/vertebra/agent/acp src/py/vertebra/agent/bridges/acp.py src/py/vertebra/agent/live/gemini.py src/py/vertebra/agent/hooks.py src/py/vertebra/agent/a2a/service src/py/vertebra/agent/bots src/py/vertebra/agent/providers src/py/vertebra/agent/classifiers
uv run --no-sync pytest src/py/tests/unit/agent/test_sessions.py src/py/tests/unit/agent/test_gemini_live_bridge.py src/py/tests/unit/agent/test_hooks.py src/py/tests/unit/agent/test_agent_bridges.py src/py/tests/unit/agent/acp src/py/tests/unit/agent/a2a/test_service.py src/py/tests/unit/agent/bots src/py/tests/unit/agent/providers/test_http.py src/py/tests/unit/agent/classifiers/test_classifiers.py -q --tb=short
```

## Acceptance Criteria

- `load_state` executes one `SELECT`; `SQLSpecACPSessionIndex.put` executes an atomic upsert; `KVACPSessionIndex.put` runs in O(1) without store reads under lock.
- Cancelled ACP service and bridge tasks reliably execute shielded cleanup RPCs; local `_http_sessions` evicts expired entries.
- Non-MCP consolidation trims `-1,650` to `-2,050` LOC while preserving all public classes, signatures, and test suites.

[^ch08-spec]: `../spec.md`
[^sessions-sql]: `src/py/vertebra/agent/sessions/sql.py`
[^acp-sessions]: `src/py/vertebra/agent/acp/sessions.py`
[^acp-proxy]: `src/py/vertebra/agent/acp/proxy.py`
[^acp-conn]: `src/py/vertebra/agent/acp/connection.py`
[^acp-routes]: `src/py/vertebra/agent/acp/routes.py`
[^acp-service]: `src/py/vertebra/agent/acp/service.py`
[^bridges-acp]: `src/py/vertebra/agent/bridges/acp.py`
[^live-gemini]: `src/py/vertebra/agent/live/gemini.py`
[^a2a-stream]: `src/py/vertebra/agent/a2a/service/streaming.py`
[^agent-hooks]: `src/py/vertebra/agent/hooks.py`
[^bots-slack]: `src/py/vertebra/agent/bots/slack.py`
