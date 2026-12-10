---
type: Task
id: "ch04-gemini-live-bridge-and-docs:t01"
chapter_id: ch04-gemini-live-bridge-and-docs
title: "Add GeminiLiveBridge ASGI WebSocket mount with server-side tool dispatch"
description: "Create vertebra.agent.live.GeminiLiveBridge ASGI WebSocket mount forwarding real-time audio/video/text frames to Gemini Live API while keeping GEMINI_API_KEY or Vertex ADC server-side and dispatching toolCall frames through ToolRegistry and ConfirmationGate."
worksheet_format: full
status: stable
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/providers/google.py:1-140"
  - "src/py/vertebra/agent/acp/routes.py:1-160"
  - "src/py/vertebra/agent/plugin.py:140-235"
files:
  - src/py/vertebra/agent/live/__init__.py
  - src/py/vertebra/agent/live/gemini.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/__init__.py
tests:
  - src/py/tests/unit/agent/test_gemini_live_bridge.py
estimated_loc: 280
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-google-provider
    resource: src/py/vertebra/agent/providers/google.py
    title: "GoogleGenAIProvider"
tags:
  - gemini-live
  - websocket
  - agent
---

# Task t01: Add GeminiLiveBridge ASGI WebSocket mount with server-side tool dispatch

## Objective & Scope Boundary

Add a server-side `GeminiLiveBridge` ASGI WebSocket mount (`/agent/live`) that relays real-time browser audio/video frames to Gemini Live API while keeping credentials server-side and executing `toolCall` requests via `ToolRegistry` and `ConfirmationGate`.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/google.py:1-140`: Gemini Developer and Vertex AI auth resolution.
- `src/py/vertebra/agent/acp/routes.py:1-160`: `WebSocketSecurityConfig` handshake enforcement pattern.
- `src/py/vertebra/agent/plugin.py:140-235`: Mounting ASGI WebSocket endpoints in `AgentPlugin`.

## Symbol & Signature Contracts

- Add `GeminiLiveConfig` and `GeminiLiveBridge` in `src/py/vertebra/agent/live/gemini.py`, lazily exported from `vertebra.agent` and optionally mounted by `AgentPluginConfig.live`.
- Reuse the optional `[acp]` `websockets` client lazily via `ensure_module("websockets", extra="acp")` (or injected upstream transport in tests).

## Edge Cases & Error Semantics

- Enforce `WebSocketSecurityConfig` (`4401`/`4403`/`1013`), `allowed_hosts`, and `allowed_origins` before accepting inbound browser sockets.
- Tear down upstream Gemini Live sockets cleanly on client disconnect or cancellation.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/test_gemini_live_bridge.py` using `AsyncTestClient.websocket_connect` and an in-memory fake upstream WebSocket double verifying audio/text relay, `toolCall` -> `toolResponse` execution, and origin/auth rejection.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_gemini_live_bridge.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/live src/py/vertebra/agent/plugin.py
```

## Acceptance Criteria

- [ ] `GeminiLiveBridge` passes security, relay, and tool-dispatch tests without network access.

## Notes & Discoveries

- Keeps `GEMINI_API_KEY` and Vertex ADC strictly server-side while exposing low-latency voice/video sessions to browser and AI Studio frontends.
